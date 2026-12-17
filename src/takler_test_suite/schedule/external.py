"""The only substituted boundary is the external submit process in this peer."""

import asyncio
import json
from pathlib import Path

from takler.core import NodeStatus
from takler.exceptions import JobSubmissionError
from takler.server import shell_queue
from takler.tasks.shell import ShellScriptTask, shell_runner

from ..replay.clock import monotonic_ns


def configure_shells(plan, leaves):
    template = Path.cwd() / "synthetic.sh"
    template.write_text("# {{ TAKLER_NAME }} {{ TAKLER_ATTEMPT_ID }}\n")
    configured = set()
    for row in plan["rows"]:
        if not row["shell"]:
            continue
        rank = row["target"]
        old = leaves[rank]
        flow = old.get_flow()
        if flow.name not in configured:
            configured.add(flow.name)
            flow.add_parameter("TAKLER_HOME", str(Path.cwd()))
            flow.add_parameter(
                "TAKLER_SHELL_JOB_CMD",
                ("orvix submit" if "fault" in plan else "accept")
                + " {{ TAKLER_NAME }} {{ TAKLER_ATTEMPT_ID }}",
            )
        leaves[rank] = ShellScriptTask(old.name, template)
        old.parent.update_child(old, leaves[rank])
        flow.ensure_definition_generation(leaves[rank])


class External:
    """Forward rendered submissions. Only the remote executor can accept them."""

    def __init__(self, scheduler, plan, writer, targets):
        self.scheduler = scheduler
        self.writer = writer
        self.command = "orvix submit" if "fault" in plan else "accept"
        self.pending = {}
        self.shells = {
            t.node_path: t for t in targets if isinstance(t, ShellScriptTask)
        }
        self.tails = {task.get_flow().name: task for task in self.shells.values()}
        if plan["window"] == "burst-16-overflow":
            # This process handles exactly one window. Never adjust a formal run.
            shell_runner.MAX_PENDING_COMMANDS = 4
            shell_runner.MAX_RUNNING_COMMANDS = 2
            shell_queue.MAX_WAITING_KEYS = 2
        shell_runner.run_process = self.process

    async def process(self, command, **_):
        if command[:2] != ["/bin/sh", "-c"]:
            raise ValueError("unexpected submit path")
        verb, path, attempt = command[2].rsplit(" ", 2)
        task = self.shells[path]
        if (
            verb != self.command
            or attempt != task.attempt_id
            or attempt in self.pending
            or Path(task.job_path).read_text() != f"# {path} {attempt}"
        ):
            raise ValueError("rendered job mismatch")
        reply = self.pending[attempt] = asyncio.get_running_loop().create_future()
        try:
            record = dict(
                path=path,
                attempt=attempt,
                generation=task.definition_generation,
                tries=task.try_no,
                rendered=monotonic_ns(),
            )
            self.writer.write(json.dumps(["submission", record]).encode() + b"\n")
            await self.writer.drain()
            await reply
        finally:
            del self.pending[attempt]

    def handle(self, request):
        if request["kind"] == "accept":
            future = self.pending[request["attempt"]]
            outcome = request.get("outcome", "ok")
            if outcome == "reject":
                future.set_exception(JobSubmissionError("synthetic definite rejection"))
            elif outcome in ("lost", "late"):
                future.set_exception(TimeoutError("synthetic missing acknowledgement"))
            elif outcome == "ok":
                future.set_result(True)
            else:
                raise ValueError("unexpected external response")
            return monotonic_ns()
        if request["kind"] != "capacity":
            raise ValueError("unexpected executor action")
        budget = shell_runner.command_budget()
        queue = self.scheduler._shell_queue
        tails = []
        if queue:
            for name, flow in queue.flows.items():
                i = self.tails[name]._native_ref.index
                if i in flow.keys or (
                    flow.cursor is not None and flow.cursor <= i <= flow.end
                ):
                    tails.append(name)
        status = dict(
            tails=tails,
            pending=budget.pending,
            running=budget.running,
            permits=budget.processes._value,
            queued=len(budget.waiting),
            open_commands=len(self.pending),
            listeners=len(budget.listeners),
            flows=list(queue.flows) if queue else [],
            cached=queue.cached if queue else 0,
            overflow=queue.overflow if queue else False,
            pending_limit=shell_runner.MAX_PENDING_COMMANDS,
            running_limit=shell_runner.MAX_RUNNING_COMMANDS,
            cache_limit=shell_queue.MAX_WAITING_KEYS,
        )
        if request.get("snapshot"):
            status["untouched"] = [
                i
                for i, task in enumerate(self.shells.values())
                if not task.try_no
                and task.attempt_id is None
                and not task.job_path
                and task.state.node_status is NodeStatus.queued
            ]
        return dict(**status, ns=monotonic_ns())
