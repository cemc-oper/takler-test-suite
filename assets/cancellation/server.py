"""Observe real scheduling and place explicit barriers at submission boundaries."""

import asyncio
import json
import os
from pathlib import Path
import shlex
import sys
import time

from takler.server.cli import main
from takler.server.scheduler import Scheduler
from takler.server.recovery.execution import Cancellations
from takler.server.recovery.ledger import Ledger
from takler.server.recovery.local import LocalBackend
from takler.tasks.shell import shell_runner as runner

root = Path(os.environ["SCENARIO_CONTROL_DIR"])
case = root.name
boundary = os.environ.get("SCENARIO_CANCEL_BOUNDARY")
launch = asyncio.create_subprocess_exec
start = Scheduler.start
loop = Scheduler.main_loop
end = Scheduler._end_write
done = runner.ShellRunner._on_job_done
post = LocalBackend._post
persist = Ledger.persist
cancel = Cancellations.cancel
lookup = Cancellations.lookup


def record(kind, **fields):
    row = dict(
        kind=kind,
        boot_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
        pid=os.getpid(),
        **fields,
    )
    with (root / "server.jsonl").open("a") as f:
        f.write(json.dumps(row) + "\n")
    return row


def signal(name, **fields):
    file = root / (name + ".tmp")
    file.write_text(json.dumps(record(name, **fields)))
    file.replace(root / name)


async def wait(name):
    async with asyncio.timeout(45):
        while not (root / name).exists():
            await asyncio.sleep(0.01)


def state(scheduler):
    owner = scheduler.bunch.find_node("/source")
    task = scheduler.bunch.find_node("/source/a")
    other = scheduler.bunch.find_node("/other/competitor")
    if owner is None or task is None or other is None:
        return {}
    limit = owner.find_limit("work")
    return dict(
        attempt=task.attempt_id,
        status=task.state.node_status.name,
        generation=task.definition_generation,
        job=task.task_id,
        unknown=bool(task.submission_unknown_reason),
        value=limit.value,
        holders=sorted(limit.node_paths),
        competitor=other.attempt_id,
        rival=other.state.node_status.name,
        revision=scheduler.query_changes.revision,
    )


def committed(scheduler):
    end(scheduler)
    if not scheduler._writing and (row := state(scheduler)):
        record("commit", **row)


async def initialize(scheduler):
    await start(scheduler)
    if case == "C02":
        blockers = []
        for index in range(runner.MAX_RUNNING_COMMANDS):
            cmd = shlex.join(
                [
                    sys.executable,
                    "-IB",
                    str(Path(__file__).with_name("block.py")),
                    str(root),
                    str(index),
                ]
            )
            blockers.append(runner.ShellRunner().spawn(cmd, node_path="/blocker"))
        async with asyncio.timeout(12):
            while len(list(root.glob("full-*"))) != len(blockers):
                await asyncio.sleep(0.01)
        budget = runner.command_budget()
        assert budget.processes.locked() and budget.running == len(blockers)
        signal("full", size=len(blockers))

        async def drain():
            await asyncio.gather(*blockers)
            signal("drained", count=len(blockers))

        scheduler._blockers = asyncio.create_task(drain())


async def observe(scheduler):
    budget = runner.command_budget()
    while not scheduler.should_stop:
        if boundary:
            for stage in ("queued", "active", "retry"):
                if (root / ("save_" + stage)).exists() and not (
                    root / ("saved_" + stage)
                ).exists():
                    success = (
                        await scheduler.checkpoint_manager.write_checkpoint_async()
                    )
                    signal("saved_" + stage, success=success, **state(scheduler))
        if case == "C02" and not (root / "waiting").exists():
            for slot in budget.waiting.values():
                if (
                    slot.source
                    and slot.source.node_path == "/source/a"
                    and not slot.started
                ):
                    signal(
                        "waiting",
                        running=budget.running,
                        pending=budget.pending,
                        **state(scheduler),
                    )
                    break
        if (
            case == "C04"
            and (root / "lost").exists()
            and not (root / "marked").exists()
        ):
            async with scheduler.query_state_lock:
                scheduler._begin_write()
                try:
                    scheduler.bunch.find_node("/source/a").mark_submission_unknown(
                        "executor reply lost"
                    )
                finally:
                    scheduler._end_write()
                signal("marked", **state(scheduler))
        await asyncio.sleep(0.01)


async def drive(scheduler):
    observer = asyncio.create_task(observe(scheduler))
    try:
        await loop(scheduler)
    finally:
        observer.cancel()
        await asyncio.gather(observer, return_exceptions=True)
        if hasattr(scheduler, "_blockers"):
            await scheduler._blockers


async def create(*args, **kwargs):
    ours = len(args) >= 3 and args[0] == "/bin/sh" and "/source/a.job" in args[2]
    if ours:
        record("creation")
        if case in ("C03-before", "C03-failed"):
            signal("creating")
            await wait("release")
            if case == "C03-failed":
                signal("no_process")
                raise OSError("creation refused at the controlled boundary")
    process = await launch(*args, **kwargs)
    if ours:
        record("created", job=process.pid)
        if case == "C03-after":
            signal("created_wait", job=process.pid)
            await wait("release")
    return process


def finished(shell, task, *args, **kwargs):
    slot = shell._slots.get(task)
    done(shell, task, *args, **kwargs)
    if slot and slot.source:
        record(
            "command_exit",
            path=slot.source.node_path,
            attempt=slot.identity[0],
            started=slot.started,
            released=slot.released,
            cancelled=task.cancelled(),
            successful=not task.cancelled() and not task.exception(),
            running=slot.budget.running,
            pending=slot.budget.pending,
        )


def interrupt_at(phase, operation):
    if phase != boundary or (root / "interrupted").exists():
        return False
    signal("interrupted", phase=phase, operation=operation)
    return True


async def stored(ledger, op, **kw):
    if (
        op.kind == "cancel"
        and op.phase == "settled"
        and interrupt_at("published", op.id)
    ):
        await wait("release")
    await persist(ledger, op, **kw)
    if op.kind == "cancel":
        record(
            "persisted",
            operation=op.id,
            phase=op.phase,
            revision=op.revision,
            child=op.child,
            action=op.action,
            proof=op.proof,
            snapshot=op.snapshot,
            attempt=op.attempt,
        )
        if interrupt_at(op.phase, op.id):
            await wait("release")


def delivered(backend, op):
    record("call", operation=op.id, binding=op.item, attempt=op.attempt)
    post(backend, op)
    record("sent", operation=op.id)
    if interrupt_at("sent", op.id):
        # This function runs on the product's executor thread. Stop before
        # the event loop can observe the delivery or an executor reply.
        deadline = time.monotonic() + 45
        while not (root / "release").exists() and time.monotonic() < deadline:
            time.sleep(0.01)


async def reading(actor, auth, operation):
    if (root / "disconnect").exists() and not (root / "reading").exists():
        signal("reading", operation=operation)
        await wait("disconnected")
        signal("read_finished", operation=operation)
    return await lookup(actor, auth, operation)


async def requested(actor, auth, cmd):
    op = await cancel(actor, auth, cmd)
    if boundary and not (root / "deferred").exists():
        signal("deferred", operation=op.id)
        await wait("release")
    if case == "C08-timeout" and not (root / "deferred").exists():
        signal("deferred", operation=op.id)
        await wait("release")
    return op


if __name__ == "__main__":
    os.umask(0o077)
    Scheduler.start = initialize
    Scheduler.main_loop = drive
    Scheduler._end_write = committed
    runner.ShellRunner._on_job_done = finished
    asyncio.create_subprocess_exec = create
    LocalBackend._post = delivered
    Ledger.persist = stored
    Cancellations.cancel = requested
    Cancellations.lookup = reading
    main()
