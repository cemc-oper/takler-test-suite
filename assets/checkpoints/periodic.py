"""Private server fixture for the default-period recovery exercise.

All waits are in the production loop. Only the second worker file sync is
changed in the write-error and slow-storage groups.
"""

import asyncio
import errno
from hashlib import sha256
import json
import os
from pathlib import Path
import time

from takler.server import checkpoint
from takler.server.cli import main
from takler.server.scheduler import Scheduler


ROOT = Path(os.environ["SCENARIO_PERIOD_DIR"])
MODE = os.environ["SCENARIO_PERIOD_MODE"]
BOOT = int(os.environ["SCENARIO_PERIOD_BOOT"])


def stamp():
    return dict(
        raw=time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW),
        mono=time.monotonic_ns(),
        pid=os.getpid(),
    )


def save(name, **values):
    path = ROOT / f"{BOOT}-{name}.json"
    tmp = path.with_suffix(".tmp")
    with tmp.open("x") as stream:
        json.dump(values, stream)
    tmp.replace(path)


def fingerprint(path):
    return sha256(path.read_bytes()).hexdigest() if path.exists() else None


def worker():
    original = checkpoint._prepare_fixed_version

    def prepare(version, saved_at, destination, *args, **kwargs):
        arm = ROOT / "inject"
        if not arm.is_file():
            return original(version, saved_at, destination, *args, **kwargs)
        sync = os.fsync

        def fsync(fd):
            if not os.path.samestat(os.fstat(fd), destination.identity):
                return sync(fd)
            arm.unlink()
            start = stamp()
            try:
                if MODE == "error":
                    raise OSError(errno.EIO, "controlled checkpoint file sync failure")
                time.sleep(2.0)
                return sync(fd)
            finally:
                save("injection", mode=MODE, start=start, finish=stamp())

        os.fsync = fsync
        try:
            return original(version, saved_at, destination, *args, **kwargs)
        finally:
            os.fsync = sync

    checkpoint._prepare_fixed_version = prepare


def instrument():
    manager = checkpoint.CheckpointManager
    initialize = manager.__init__
    start_loop = manager._snapshot_loop
    write_async = manager.write_checkpoint_async
    stop = manager.stop
    committed = Scheduler._end_write
    attempts = set()

    def init(self, *args, **kwargs):
        initialize(self, *args, **kwargs)
        self.trace = checkpoint.CheckpointTrace(ROOT.name)
        self.period_number = 0

    async def loop(self):
        save("loop", start=stamp(), interval=self.interval, trace=self.trace.snapshot())
        return await start_loop(self)

    async def write(self):
        if asyncio.current_task() is not self._write_task:
            return await write_async(self)
        self.period_number += 1
        number = self.period_number
        if BOOT == 1 and number == 2 and MODE in {"error", "slow"}:
            (ROOT / "inject").touch(exist_ok=False)
        begin = stamp()
        ok = await write_async(self)
        end = stamp()
        save(
            f"period-{number}",
            number=number,
            start=begin,
            finish=end,
            ok=ok,
            trace=self.trace.snapshot(),
            primary=fingerprint(self.checkpoint_file),
            backup=fingerprint(self.backup_file),
        )
        return ok

    async def shutdown(self):
        start = stamp()
        ok = await stop(self)
        save(
            "stop",
            start=start,
            finish=stamp(),
            ok=ok,
            trace=self.trace.snapshot(),
            primary=fingerprint(self.checkpoint_file),
            backup=fingerprint(self.backup_file),
        )
        return ok

    def complete(self):
        committed(self)
        if self._writing:
            return
        owner = self.bunch.find_node("/source")
        active = self.bunch.find_node("/source/a")
        waiting = self.bunch.find_node("/source/b")
        if owner and active and waiting:
            limit = owner.find_limit("work")
            row = dict(
                at=stamp(),
                revision=self.query_changes.revision,
                a=active.state.node_status.name,
                b=waiting.state.node_status.name,
                meter=active.find_meter("step").value,
                count=limit.value,
                holders=sorted(limit.node_paths),
            )
            with (ROOT / f"{BOOT}-commits.jsonl").open("a") as stream:
                stream.write(json.dumps(row) + "\n")
        for name in ("a", "b"):
            task = self.bunch.find_node("/source/" + name)
            if task is None or not task.attempt_id or task.attempt_id in attempts:
                continue
            attempts.add(task.attempt_id)
            at = stamp()
            item = dict(
                task=name,
                attempt=task.attempt_id,
                at=at,
                status=task.state.node_status.name,
                generation=task.definition_generation,
                revision=self.query_changes.revision,
            )
            with (ROOT / f"{BOOT}-attempts.jsonl").open("a") as stream:
                stream.write(json.dumps(item) + "\n")
            if task.state.node_status.name == "submitted":
                save(
                    "binding-" + name,
                    **item,
                    secrets=dict(
                        job_passwords={
                            "/source/" + name: dict(
                                password=task.job_password, attempt_id=task.attempt_id
                            )
                        }
                    ),
                )

    manager.__init__ = init
    manager._snapshot_loop = loop
    manager.write_checkpoint_async = write
    manager.stop = shutdown
    Scheduler._end_write = complete


if __name__ == "__mp_main__":
    worker()
elif __name__ == "__main__":
    os.umask(0o077)
    instrument()
    main()
