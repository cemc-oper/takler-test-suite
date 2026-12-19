"""A new attempt, definition or credential cannot inherit a trusted result."""

import asyncio
from pathlib import Path
import secrets
import subprocess
import sys

from takler.core import Bunch, NodeStatus
from takler.protocol.commands import ReplaceCommand
from takler.serialization import export_definition

from ..harness.runtime import require
from .wait_peer import endpoint


async def obsolete(peer, path, command, attempt, password):
    argv = [
        str(Path(sys.executable).parent / "takler-client-py"),
        command,
        "--node-path",
        path,
        "--host",
        "127.0.0.1",
        "--port",
        str(peer.client.port),
    ]
    if command == "init":
        argv.extend(["--task-id", "obsolete"])
    result = await asyncio.to_thread(
        subprocess.run,
        argv,
        cwd=peer.root,
        env=dict(
            TAKLER_PASS=password,
            TAKLER_ATTEMPT_ID=attempt,
            TAKLER_TRANSPORT=peer.kind,
            TAKLER_TIMEOUT="0",
            HOME=str(peer.root),
            PATH="/usr/bin:/bin",
        ),
        capture_output=True,
        text=True,
        timeout=8,
    )
    require(
        result.returncode == 1
        and "attempt_mismatch" in result.stderr
        and password not in result.stdout + result.stderr,
        "Late command missing explicit refusal",
    )


async def attempts(records, kind):
    bunch = Bunch()
    flow = bunch.add_flow("proof")
    node = flow.add_task("retry")
    node.add_parameter("TAKLER_TRIES", 3)
    forced = flow.add_task("forced")
    missing = flow.add_task("noinit")
    flow.begin()
    path = node.node_path
    async with endpoint(records, kind, "attempts", bunch) as peer:
        node.run()
        node.init("first")
        old, old_key = node.attempt_id, node.job_password
        node.abort("initial failure")
        failure = await peer.view()
        await peer.observe(
            "no-planned-retry", failure, path, "failed", task="reported_abort"
        )
        node.run()
        second = await peer.view()
        require(
            node.attempt_id != old and node.try_no == 2, "Retry has no new identity"
        )
        await peer.observe(
            "real-retry", second, path, reason="retry_observed", progress="retrying"
        )
        pending = await peer.start_wait(second, path)
        seen, seen_key = node.attempt_id, node.job_password
        node.run()
        node.init("third")
        peer.server.version_store.flush()
        changed = await pending
        records.result("attempt-change", changed, "attempt_changed")
        require(
            changed.last.tasks[0].attempt_id == seen
            and node.attempt_id not in (old, seen),
            "Observer crossed attempts",
        )
        third = await peer.view()
        await obsolete(peer, path, "complete", old, old_key)
        await obsolete(peer, path, "init", seen, seen_key)
        require(
            (await peer.view()).position == third.position and node.task_id == "third",
            "Late callback superseded a later attempt",
        )
        records.see(
            "obsolete",
            third,
            path,
            "active",
            "init",
            rejected=["complete", "init"],
            previous=[old, seen],
        )
        node.complete()
        await peer.observe(
            "current-attempt",
            await peer.view(),
            path,
            "success",
            task="reported_complete",
        )
        forced.run()
        forced.init("controlled")
        forced.abort("real failure")
        peer.server._force_path(forced.node_path, state="complete", recursive=False)
        missing.run()
        missing.complete()
        held = await peer.view()
        for label, task in (("forced", forced), ("missing-init", missing)):
            require(
                held.get(task.node_path).status == "complete",
                "Missing negative control",
            )
            await peer.observe(
                label, held, task.node_path, task="unverified_completion"
            )


async def replacement(records, kind):
    bunch = Bunch()
    flow = bunch.add_flow("versioned")
    source = flow.add_task("upstream")
    source.suspend()
    node = flow.add_task("waiting")
    node.add_trigger("/versioned/upstream == complete")
    path = node.node_path
    flow.begin()
    async with endpoint(records, kind, "replacement", bunch) as peer:
        peer.visit(flow)
        before = await peer.view()
        old = records.see("old-definition", before, path, "queued", "dependency")
        pending = await peer.start_wait(before, path)
        peer.server.run_command_replace(
            ReplaceCommand(
                target_path="/versioned",
                flow_bytes=export_definition(flow).model_dump_json().encode(),
            )
        )
        peer.server.version_store.flush()
        stopped = await pending
        records.result("definition-change", stopped, "definition_changed")
        after = await peer.view()
        new = records.see("new-definition", after, path, "queued", None)
        require(
            stopped.last.position == before.position
            and old["generation"] != new["generation"]
            and not new["attempt"]
            and not new["task_id"],
            "Replaced path inherited a prior fact",
        )


async def interruption(records, kind, fault):
    bunch = Bunch()
    flow = bunch.add_flow("gate")
    pool = flow.add_limit("work", 1)
    node = flow.add_task("running")
    node.add_in_limit("work", "/gate")
    flow.begin()
    path = node.node_path
    async with endpoint(records, kind, fault + "-peer", bunch) as peer:
        node.run()
        node.init("controlled")
        attempt = node.attempt_id
        before = await peer.view()
        pending = await peer.start_wait(before, path)
        if fault == "denied":
            peer.store.write_text(secrets.token_hex(24) + "\n")
        elif fault == "disconnected":
            await peer.disconnect()
        elif fault == "stopped":
            peer.server.query_service.close()
        else:
            raise ValueError("Unknown interruption")
        outcome = await pending
        records.result(fault, outcome, fault)
        if fault in ("disconnected", "stopped"):
            require(
                outcome.last.position == before.position,
                "Disconnection lost the last trusted point",
            )
        require(
            node.attempt_id == attempt
            and node.task_id == "controlled"
            and node.state.node_status is NodeStatus.active
            and pool.value == 1
            and not peer.server.should_stop,
            "Observer released or interrupted work",
        )
        node.complete()
        require(pool.value == 0, "Task completion failed to release its token")


async def identity(records, kind):
    await attempts(records, kind)
    await replacement(records, kind)
    await interruption(records, kind, "denied")
    await interruption(records, kind, "disconnected")
    await interruption(records, kind, "stopped")
