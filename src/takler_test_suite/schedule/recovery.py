"""Restore the private fault checkpoint after the original peer has exited."""

import asyncio
import json
import os
from pathlib import Path
import subprocess
import sys

from takler._native.timing import ScheduleTiming
from takler.core import Bunch
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler
from takler.tasks.shell import shell_runner

from ..paths import SOURCE_DIR
from ..replay.clock import monotonic_ns
from .peer import final_state


def restart(directory, timeout, *, monitor=False):
    with (directory / "recovery.log").open("w") as log:
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-m",
                "takler_test_suite.schedule.recovery",
                *(["--monitor"] if monitor else []),
            ],
            check=True,
            cwd=directory,
            timeout=timeout,
            stdout=log,
            stderr=log,
            env={
                "HOME": str(directory),
                "PYTHONPATH": str(SOURCE_DIR),
                "PATH": "/usr/bin:/bin",
                "TZ": "Asia/Shanghai",
            },
        )


async def recover(*, monitor=False):
    start = monotonic_ns()
    checkpoint = Path("fault.check")
    ready = json.loads(Path("ready.json").read_text())
    scheduler = Scheduler(
        Bunch(port=str(ready["port"])), interval_main_loop=ready["interval"]
    )
    manager = CheckpointManager(scheduler.bunch, checkpoint_file=checkpoint)
    manager.query_scheduler = scheduler
    unexpected = 0

    async def deny(*args, **kwargs):
        nonlocal unexpected
        unexpected += 1
        raise RuntimeError("unexpected process in recovery")

    shell_runner.run_process = deny
    try:
        if not manager.restore():
            raise ValueError("missing checkpoint")
        status = scheduler.server_status_response()
        nodes = [scheduler.bunch.find_node(p) for p in ready["paths"]]
        saved = json.loads(checkpoint.read_bytes())["secrets"]["job_passwords"]
        public = scheduler.version_store.pin()
        log = Path("replay-server.log").read_text()
        for path, fields in saved.items():
            task = scheduler.bunch.find_node(path)
            if (
                not task.job_password
                or fields["password"] != task.job_password
                or fields["attempt_id"] != task.attempt_id
                or task.job_password in log
                or task.job_password in json.dumps(public.public_node(path))
            ):
                raise ValueError("credential mismatch or disclosure")

        timing = scheduler.core_backend.tree.timing = ScheduleTiming()
        loop = asyncio.create_task(scheduler.run())
        try:
            await asyncio.sleep(0.25)
            if monitor:
                from ..full_monitor.matrix_recovery import inspect_paused

                await inspect_paused(scheduler, ready)
            final = final_state(scheduler, nodes)
        finally:
            await scheduler.stop()
            await loop
        result = dict(
            start=start,
            end=monotonic_ns(),
            pid=os.getpid(),
            summary=manager.restore_summary,
            status=status.status,
            causes=status.halt_causes,
            counts=timing.counts,
            credentials=sorted(saved),
            private=not (checkpoint.stat().st_mode & 0o077),
            unexpected=unexpected,
            final=final,
        )
        Path("recovered.json").write_text(json.dumps(result))
    finally:
        scheduler.query_service.close()


if __name__ == "__main__":
    asyncio.run(recover(monitor="--monitor" in sys.argv))
