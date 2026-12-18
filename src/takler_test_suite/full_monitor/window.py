"""Drive a minimal reader and a real server on independent processes."""

import asyncio
from contextlib import asynccontextmanager
import json
import os
import sys

from takler.server.protocol import takler_pb2 as pb

from ..harness.monitoring.evidence import require
from ..paths import SOURCE_DIR
from ..replay.clock import monotonic_ns
from ..replay.driver import session
from .reference import verify


class Connection:
    def __init__(self, process):
        self.process = process
        self.log = []

    async def send(self, op, **fields):
        self.process.stdin.write((json.dumps(dict(op=op, **fields)) + "\n").encode())
        await self.process.stdin.drain()

    async def close(self):
        if not self.log or self.log[-1]["kind"] != "closed":
            await self.send("close")
            await self.expect("closed")

    async def expect(self, *kinds):
        line = await asyncio.wait_for(self.process.stdout.readline(), 135)
        require(line, "reader exited, inspect reader.log")
        event = json.loads(line)
        require(event["kind"] in kinds, "unexpected reader event")
        self.log.append(event)
        return event


@asynccontextmanager
async def independent(evidence, driver):
    directory = evidence.directory
    with (directory / "reader.log").open("w") as log:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            "takler_test_suite.full_monitor.reader",
            str(driver.ready["port"]),
            cwd=directory,
            env={
                "HOME": str(directory),
                "PATH": "/usr/bin:/bin",
                "PYTHONPATH": str(SOURCE_DIR),
            },
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=log,
            start_new_session=True,
        )
        channel = Connection(process)
        try:
            ready = await channel.expect("ready")
            require(
                ready["pid"] == process.pid
                and process.pid not in (driver.ready["pid"], os.getpid()),
                "reader isolation",
            )
            yield channel
            await channel.close()
            require(await asyncio.wait_for(process.wait(), 60) == 0, "reader cleanup")
        finally:
            process.stdin.close()
            if process.returncode is None:
                process.kill()
                await process.wait()
            evidence.write_json("reader.json", channel.log)


async def change(driver, value):
    meter = driver.ready["background"]
    child = pb.ChildCommandOptions(
        node_path=meter["path"],
        source_task_path=meter["path"],
        attempt_id=meter["attempt"],
    )
    sent = monotonic_ns()
    reply = await driver.stub.RunCommandMeter(
        pb.MeterCommand(
            child_options=child, meter_name="progress", meter_value=str(value)
        ),
        timeout=15,
    )
    require(reply.flag == 0, "rejected background meter")
    return dict(sent=sent, ack=monotonic_ns(), value=value, flag=reply.flag)


async def run(evidence, size):
    if size in ("burst", "held"):
        from .burst import run_burst

        return await run_burst(evidence, size)
    window = {"small": "smoke", "large": "idle"}[size]
    async with session(
        evidence.directory,
        window,
        startup=240,
        shutdown=120,
        peer="takler_test_suite.full_monitor.peer",
    ) as driver:
        evidence.write_json("ready.json", driver.ready)
        async with independent(evidence, driver) as channel:
            await channel.send("read", phase="V")
            first = await channel.expect("first")
            require(first["more"] == (size == "large"), "unexpected baseline size")
            baseline = await channel.expect("installed")
            evidence.write_json("meters.json", [await change(driver, 1)])
            await channel.send("read", phase="W")
            delta = await channel.expect("installed")
            await channel.send("read", phase="idle")
            await channel.expect("unchanged")
            require(
                delta["target"][0] == baseline["target"][0] + 1, "meter did not commit"
            )
    pins = verify(evidence.directory, [baseline, delta])
    require(driver.ready["nodes"] + 1 == pins[0]["nodes"], "incomplete tree")
    return dict(
        size=size,
        compared=len(pins),
        nodes=pins[0]["nodes"],
        pages=baseline["pages"],
        changed=delta["proof"]["count"] - 1,
    )
