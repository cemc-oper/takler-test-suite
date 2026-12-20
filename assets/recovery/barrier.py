"""Serve real RPCs on a parked scheduler. The controller owns the kill barrier."""

import asyncio
import json
import os
import time

from takler.server.checkpoint import CheckpointManager
from takler.server.cli import main
from takler.server.scheduler import Scheduler

prepare = CheckpointManager._write_fixed_background
run_node = Scheduler._run_node
end_write = Scheduler._end_write


def signal(directory, name, data):
    temporary = directory / (name + ".tmp")
    temporary.write_text(json.dumps(data))
    temporary.chmod(0o600)
    temporary.replace(directory / name)


def record(scheduler, kind):
    root = scheduler.checkpoint_manager.checkpoint_file.parent
    nodes = {}
    for path in ("/source/a", "/source/b", "/other/competitor"):
        node = scheduler.bunch.find_node(path)
        if node is not None:
            nodes[path] = dict(
                attempt=node.attempt_id,
                status=node.state.node_status.name,
                job=node.task_id,
                unknown=bool(node.submission_unknown_reason),
            )
    row = dict(event=kind, revision=scheduler.query_changes.revision, nodes=nodes)
    with (root / "order.jsonl").open("a") as f:
        f.write(json.dumps(row) + "\n")
    return row


def committed(scheduler):
    end_write(scheduler)
    if not scheduler._writing:
        record(scheduler, "commit")


def partial(scheduler, path, force=False):
    result = run_node(scheduler, path, force)
    root = scheduler.checkpoint_manager.checkpoint_file.parent
    if (root / "interrupt-batch").exists():
        row = record(scheduler, "first_target")
        row["generation"] = scheduler.bunch.find_node(path).definition_generation
        signal(root, "partial", row)
        # Keep the first mutation visible to the witness without returning a
        # successful batch reply or entering the next target.
        time.sleep(20)
        raise TimeoutError("partial batch was not interrupted")
    return result


async def gate(manager, sequence, version, *rest):
    root = manager.checkpoint_file.parent
    signal(root, "pinned", record(manager.query_scheduler, "pinned"))
    async with asyncio.timeout(30):
        while not (root / "publish").exists():
            await asyncio.sleep(0.01)
    return await prepare(manager, sequence, version, *rest)


async def parked(scheduler):
    manager = scheduler.checkpoint_manager
    root = manager.checkpoint_file.parent
    worker = None
    while not scheduler.should_stop:
        task = scheduler.bunch.find_node("/source/a")
        if task is not None and task.job_password and not (root / "binding").exists():
            signal(
                root,
                "binding",
                dict(
                    secrets=dict(
                        job_passwords={
                            "/source/a": dict(
                                password=task.job_password, attempt_id=task.attempt_id
                            )
                        }
                    )
                ),
            )
        if (root / "lost").exists() and not (root / "marked").exists():
            async with scheduler.query_state_lock:
                scheduler._begin_write()
                try:
                    task.mark_submission_unknown(
                        "response lost after external acceptance"
                    )
                finally:
                    scheduler._end_write()
                signal(root, "marked", record(scheduler, "reply_lost"))
        if worker is None and (root / "pin").exists():
            worker = asyncio.create_task(manager.write_checkpoint_async())
        if worker is not None and worker.done() and not (root / "published").exists():
            if not worker.result():
                raise RuntimeError("publication failed")
            signal(root, "published", record(scheduler, "published"))
        if (root / "accepted").exists() and not (root / "received").exists():
            signal(root, "received", record(scheduler, "external_accepted"))
        await asyncio.sleep(0.01)


if __name__ == "__main__":
    os.umask(0o077)
    Scheduler.main_loop = parked
    Scheduler._run_node = partial
    Scheduler._end_write = committed
    CheckpointManager._write_fixed_background = gate
    main()
