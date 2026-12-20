"""Run the CAP-007 peer with a separately armed production checkpoint writer."""

import asyncio
from hashlib import file_digest
import json
import os
from pathlib import Path
import socket
import stat
import sys

from takler.server.checkpoint import CheckpointTrace
from takler.tasks.shell.shell_runner import command_budget

from ..full_monitor.matrix_peer import Trace
from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns, sleep_until
from ..schedule.peer import serve
from .ledger import RecordedWriter


def identify(path):
    with path.open("rb") as stream:
        meta = os.fstat(stream.fileno())
        require(
            stat.S_ISREG(meta.st_mode)
            and meta.st_uid == os.geteuid()
            and stat.S_IMODE(meta.st_mode) == 0o600
            and os.path.samestat(meta, path.lstat()),
            "unsafe checkpoint",
        )
        return dict(
            size=meta.st_size,
            inode=meta.st_ino,
            sha256=file_digest(stream, "sha256").hexdigest(),
        )


class Saves:
    def __init__(self, scheduler, root, offset, paths=(), *, monitor=None):
        self.root = root
        self.offset = offset
        selection = root / "validation.json"
        options = {}
        if selection.is_file():
            policy = json.loads(selection.read_bytes())["policy"]
            require(policy in ("python", "reuse"), "unknown checkpoint policy")
            options["validation"] = policy
        self.manager = RecordedWriter(
            scheduler.bunch,
            root / "state.check",
            trace=CheckpointTrace(root.name),
            **options,
        )
        scheduler.checkpoint_manager = self.manager
        self.manager.observe(scheduler, paths)
        if monitor is None:
            scheduler.version_store.on_publish = self.manager.record
        else:
            publish = monitor.publish

            def observed(version, hints):
                self.manager.record(version, hints)
                publish(version, hints)

            monitor.publish = observed
        self.task = None
        self.zero = None
        self.row = None

    def arm(self, zero):
        require(
            self.zero is None and type(zero) is int and 0 < zero <= monotonic_ns(),
            "wrong activation clock",
        )
        self.zero = zero
        if self.offset is not None:
            self.task = asyncio.create_task(self.write(zero + round(self.offset * 1e9)))

    async def write(self, due):
        await sleep_until(due / 1e9)
        begin = monotonic_ns()
        ok = await self.manager.write_checkpoint_async()
        return dict(due=due, begin=begin, end=monotonic_ns(), ok=ok)

    async def final(self):
        m = self.manager
        require(
            self.zero is not None and self.row is None, "missing or repeated window"
        )
        data = dict(zero=self.zero, offset=self.offset, window=None)
        try:
            if self.task:
                data["window"] = await self.task
                if m.checkpoint_file.exists():
                    data["window"]["file"] = await asyncio.to_thread(
                        identify, m.checkpoint_file
                    )
            else:
                require(not m.checkpoint_file.exists(), "unexpected window save")
        finally:
            start = monotonic_ns()
            ok = await m.stop()
            data["stop"] = dict(begin=start, end=monotonic_ns(), ok=ok)
            if m.checkpoint_file.exists():
                data["stop"]["file"] = await asyncio.to_thread(
                    identify, m.checkpoint_file
                )
            if m.backup_file.exists():
                data["backup"] = await asyncio.to_thread(identify, m.backup_file)
            data["trace"] = m.trace.snapshot()
            self.row = data
            (self.root / "checkpoint.json").write_text(json.dumps(data))
        require(ok and (not self.task or data["window"]["ok"]), "checkpoint failed")
        await asyncio.to_thread(m.seal, self.root)
        return dict(success=True, saves=m._next_sequence, stop=start)


class Peer(Trace):
    def install(self, scheduler, ready):
        super().install(scheduler, ready)
        self.saves = Saves(
            scheduler,
            Path.cwd(),
            self.cell["offset"],
            [*ready["paths"], ready["marker"]],
            monitor=self.service,
        )
        self.capacity = []

    def resource_sample(self):
        super().resource_sample()
        budget = command_budget()
        shell = self.scheduler._shell_queue
        self.capacity.append(
            [
                monotonic_ns(),
                budget.pending,
                budget.running,
                shell.cached if shell else 0,
            ]
        )

    async def handle(self, request):
        if request["kind"] == "monitor-arm":
            self.saves.arm(request["zero"])
            return dict(armed=self.saves.offset)
        if request["kind"] == "monitor-final":
            return await self.saves.final()
        return await super().handle(request)

    def save(self, directory=Path(".")):
        (directory / "command-budget.json").write_text(json.dumps(self.capacity))
        super().save(directory)


if __name__ == "__main__":
    cell = json.loads(Path("matrix.json").read_bytes())
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:], monitor=Peer(cell)))
