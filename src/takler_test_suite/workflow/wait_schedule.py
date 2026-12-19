"""Contrast native short circuits, business limits and actual shell capacity."""

import asyncio
from datetime import datetime
import shlex

from takler.core import Bunch
from takler.server.schedule_work import Reason, Requests
from takler.server.shell_queue import ShellQueue, MAX_WAITING_KEYS
from takler.tasks.shell import shell_runner, ShellScriptTask

from ..harness.runtime import require
from .wait_peer import endpoint, until
from .wait_records import facts


async def rules(records, kind):
    bunch = Bunch()
    fresh = bunch.add_flow("cold")
    cold = fresh.add_task("task").node_path
    flow = bunch.add_flow("rules")
    source = flow.add_task("source")
    source.suspend()
    task = flow.add_task("consumer")
    task.add_time("10:00")
    task.add_complete_trigger("/rules/source == complete")
    task.add_trigger("/rules/source == active")
    independent = flow.add_task("independent")
    independent.add_complete_trigger("/rules/source == complete")
    pool = flow.add_limit("slots", 1)
    owner = flow.add_task("owner")
    other = flow.add_task("other")
    for t in (owner, other):
        t.add_in_limit("slots", "/rules")
    flow.begin()
    flow.calendar.begin(datetime(2026, 12, 19, 9))
    path = task.node_path
    async with endpoint(records, kind, "rules", bunch) as peer:
        initial = await peer.view()
        await peer.observe("before-begin", initial, cold, reason="not_begun")
        peer.visit(flow)
        first = await peer.view()
        time_fact = records.see("time", first, path, "queued", "time")
        require(
            time_fact["check"]["completion"] is None,
            "Completion test was short-circuited",
        )
        records.see("limit", first, other.node_path, "queued", "limit")
        require(
            pool.value == 1
            and list(pool.node_paths) == [owner.node_path]
            and first.get(flow.node_path).groups["runtime"]["limit_usage"]["slots"]
            == dict(value=1, node_paths=[owner.node_path]),
            "Missing native or public business reservation",
        )
        await peer.observe("wait-limit", first, other.node_path, task="limit")
        await peer.observe("wait-time", first, path, task="time")
        require(
            first.get(independent.node_path).attempt_id,
            "False completion blocked a ready task",
        )
        records.see("false-completion", first, independent.node_path, "submitted", None)
        task.free_dependencies("time")
        peer.visit(flow)
        second = await peer.view()
        dep = records.see("dependency", second, path, "queued", "dependency")
        require(
            dep["check"]["completion"] is False
            and dep["check"]["tree"] > time_fact["check"]["tree"],
            "Dependency was not rechecked",
        )
        await peer.observe("wait-dependency", second, path, task="dependency")
        flow.suspend()
        await peer.observe(
            "suspended-parent", await peer.view(), path, reason="ancestor_suspended"
        )
        flow.resume()
        other.suspend()
        records.see("withdrawn", await peer.view(), other.node_path, "queued", None)
        other.resume()
        records.see("not-rechecked", await peer.view(), other.node_path, "queued", None)
        source.resume()
        source.run()
        source.init("controlled")
        source.complete()
        peer.visit(flow)
        final = await peer.view()
        value = records.see("completion", final, path, "complete", "completion")
        require(
            value["check"]["completion"] is True and not task.attempt_id,
            "Completion expression became a job receipt",
        )
        await peer.observe("no-child", final, path, task="unverified_completion")
        for item in (independent, owner):
            item.init("controlled")
            item.complete()
        require(pool.value == 0, "Business token not returned")


async def overflow(records, kind):
    bunch = Bunch()
    flow = bunch.add_flow("capacity")
    nodes = [
        flow.add_task(ShellScriptTask(f"t{i}")) for i in range(MAX_WAITING_KEYS + 4)
    ]
    ignored = nodes[-2]
    ignored.suspend()
    flow.begin()
    async with endpoint(records, kind, "capacity", bunch) as peer:
        server = peer.server
        requests = Requests(asyncio.Event())
        queue = ShellQueue(server.core_backend.tree, requests)
        budget = queue.budget
        held = [budget.try_reserve() for _ in range(shell_runner.MAX_PENDING_COMMANDS)]
        try:
            require(
                all(held) and not budget.available,
                "Capacity control did not fill every slot",
            )
            before = await peer.view()
            peer.visit(flow, queue)
            blocked = await peer.view()
            require(
                queue.overflow
                and queue.cached == MAX_WAITING_KEYS
                and blocked.position.tree == before.position.tree
                and blocked.position.observation > before.position.observation,
                "No isolated capacity observation across overflow",
            )
            for node in nodes:
                fact = facts(
                    blocked,
                    node.node_path,
                    "queued",
                    None if node is ignored else "local_capacity",
                )
                require(
                    fact["try_no"] == 0 and fact["suspended"] == (node is ignored),
                    "Capacity inferred from the overflow range",
                )
            records.see(
                "overflow",
                blocked,
                nodes[-1].node_path,
                "queued",
                "local_capacity",
                baseline=before.position.model_dump(),
                cached=queue.cached,
                eligible=len(nodes) - 1,
                pending=budget.pending,
            )
            records.see(
                "overflow-exclusion", blocked, ignored.node_path, "queued", None
            )
            await peer.observe(
                "wait-capacity", blocked, nodes[-1].node_path, task="local_capacity"
            )
            # Withdraw every candidate before returning capacity, including
            # the last overflow index. Even a stale cursor must revalidate.
            for node in nodes:
                if node is not ignored:
                    node.suspend()
            held.pop().release()
            require(
                requests.reasons & Reason.CAPACITY and queue.ready,
                "Missed capacity wake",
            )
            server._begin_write()
            try:
                while queue.ready:
                    list(queue.turn().steps)
            finally:
                server._end_write()
            final = await peer.view()
            require(
                not queue.flows
                and not queue.cached
                and not queue.overflow
                and requests.reasons & Reason.INTERNAL
                and all(
                    not n.try_no and not final.get(n.node_path).last_check
                    for n in nodes
                ),
                "Withdrawal left a runnable command or a stale wait",
            )
            records.see("capacity-returned", final, nodes[-1].node_path, "queued", None)
        finally:
            queue.close()
            for slot in held:
                if slot:
                    slot.release()
        require(not budget.pending, "Reservation leak")


async def boundary(records, kind):
    bunch = Bunch()
    flow = bunch.add_flow("launch")
    flow.add_parameter("TAKLER_HOME", str(records.root))
    script = records.root / "test.takler"
    script.write_text("#!/bin/sh\nexit 0\n")
    pool = flow.add_limit("workers", 1)
    node = flow.add_task(ShellScriptTask("test", script_path=script))
    node.add_in_limit("workers", "/launch")
    gate = records.root / "continue"
    marker = records.root / "started"
    command = 'echo $$ > "$1"; until test -f "$2"; do sleep 0.02; done'
    node.add_parameter(
        "TAKLER_SHELL_JOB_CMD",
        shlex.join(["/bin/sh", "-c", command, "_", str(marker), str(gate)]),
    )
    flow.begin()
    path = node.node_path
    async with endpoint(records, kind, "launch-peer", bunch) as peer:
        budget = shell_runner.command_budget()
        for _ in range(shell_runner.MAX_RUNNING_COMMANDS):
            await budget.processes.acquire()
        try:
            peer.visit(flow, budget)
            await until(lambda: len(budget.waiting) == 1)
            registered = await peer.view()
            records.see("registered", registered, path, "submitted", "registered")
            require(
                pool.value == 1 and not marker.exists() and not budget.running,
                "Command already running",
            )
            await peer.observe("wait-registered", registered, path, task="registered")
            first = node.attempt_id
            shell_runner.skip_pending_commands()
            await until(lambda: not budget.pending)
            cancelled = await peer.view()
            records.see("cancelled", cancelled, path, "aborted", "not_started")
            require(
                not marker.exists() and not pool.value, "Cancelled command was spawned"
            )
            await peer.observe("definite-nonstart", cancelled, path, "failed")
            node.requeue()
            peer.visit(flow, budget)
            await until(lambda: len(budget.waiting) == 1)
            second = await peer.view()
            records.see("reregistered", second, path, "submitted", "registered")
            require(
                node.attempt_id and node.attempt_id != first,
                "New authorization reused identity",
            )
        except BaseException:
            shell_runner.skip_pending_commands()
            gate.touch()
            raise
        finally:
            for _ in range(shell_runner.MAX_RUNNING_COMMANDS):
                budget.processes.release()
        try:
            await until(lambda: marker.exists() and marker.stat().st_size)
            spawned = await peer.view()
            records.see("spawned", spawned, path, "submitted", "spawned")
            require(
                spawned.position.tree == second.position.tree
                and spawned.position.observation > second.position.observation
                and pool.value == 1
                and budget.running == 1,
                "Spawn was confused with acceptance",
            )
            await peer.observe("wait-spawned", spawned, path, task="spawned")
        finally:
            gate.touch()
            await until(lambda: not budget.pending)
        returned = await peer.view()
        records.see("returned", returned, path, "submitted", "command_succeeded")
        await peer.observe("no-init", returned, path, task="command_succeeded")
        require(
            pool.value == 1 and not node.task_id, "Successful command inferred a job ID"
        )
        node.abort("controlled submit command only")
        require(not pool.value and not budget.running, "Local capacity leak")
