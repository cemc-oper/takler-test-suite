"""Observe the paused replacement service without resuming the scheduler."""

import asyncio
import json
import os
import subprocess
from pathlib import Path

from ..harness.monitoring.evidence import require
from ..harness.monitoring.process import reader_environment
from ..replay.clock import monotonic_ns
from .matrix import read
from .matrix_peer import Trace
from .product import Reader


async def inspect_paused(scheduler, previous):
    directory = Path("recovered-monitor").resolve()
    directory.mkdir(mode=0o700)
    cell = read(Path("matrix.json"))
    trace = Trace(cell)
    trace.prepare(scheduler.bunch)
    listeners = trace.transport(scheduler)
    await listeners.start()
    log = dict(pid=os.getpid(), start=monotonic_ns(), processes={})
    try:
        ready = dict(paths=previous["paths"], port=listeners.port)
        trace.install(scheduler, ready)
        require(
            ready["session_id"] != previous["session_id"], "reused recovery session"
        )
        log["ready"] = ready
        log["begin"] = await trace.handle(dict(kind="monitor-begin"))
        if cell["python"]:
            name = "python-1"
            reader = Reader(
                directory / name,
                listeners.port,
                "grpc",
                reader_environment(Path("operator-A")),
                capture="1",
            )
            process = log["processes"][name] = dict(
                pid=reader.process.pid, launch=reader.launched, owner=0
            )
            try:
                event = await asyncio.to_thread(reader.state, "current", 1, timeout=60)
                require(
                    event["session_id"] == ready["session_id"] and not event["stale"],
                    "incorrect recovery baseline",
                )
                log["current"] = event
            finally:
                process["close"] = await asyncio.to_thread(reader.close)
        log["closed"] = await trace.handle(dict(kind="monitor-close"))
    finally:
        await listeners.stop()
        log["end"] = monotonic_ns()
        log["ports_free"] = all(
            not subprocess.check_output(
                ["ss", "-H", "-ltn", f"sport = :{port}"], timeout=3
            ).strip()
            for port in (listeners.port, listeners.web_port)
        )
        (directory / "monitor-driver.json").write_text(json.dumps(log))
        await asyncio.to_thread(trace.save, directory)
    require(log["ports_free"], "recovery listener still active")
