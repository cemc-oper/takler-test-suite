"""Run an absolute schedule in the client process, one serial lane per task."""

import asyncio
import json
import os
import socket
import sys
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from time import monotonic

import grpc
from takler.server.protocol import takler_pb2 as pb
from takler.server.protocol.takler_pb2_grpc import TaklerServerStub

from takler_test_suite.paths import SOURCE_DIR


@dataclass(frozen=True)
class Operation:
    id: str
    offset: float
    actor: int | None
    kind: str
    index: int = 0


def operations(plan):
    indices = Counter()
    steps = []
    for i, (offset, actor, kind) in enumerate(plan["steps"]):
        steps.append(Operation(f"step-{i}", offset, actor, kind, indices[actor, kind]))
        indices[actor, kind] += 1
    return steps


async def schedule(steps, zero, send):
    lanes = defaultdict(list)
    for op in steps:
        lanes[op.actor if op.actor is not None else op.id].append(
            (op, zero + op.offset)
        )

    async def play(lane):
        for op, due in lane:
            await asyncio.sleep(max(0, due - monotonic()))
            await send(op, due)

    async with asyncio.TaskGroup() as group:
        for lane in lanes.values():
            group.create_task(play(lane))


class Driver:
    def __init__(self, channel, ready):
        self.ready = ready
        self.stub = TaklerServerStub(channel)

    async def ping(self):
        await self.stub.RunRequestPing(pb.PingRequest(), timeout=5)


@asynccontextmanager
async def session(directory, window="smoke", level="INFO"):
    parent, child = socket.socketpair()
    with parent, child, (directory / "replay-server.log").open("w") as log:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            "takler_test_suite.replay.peer",
            str(child.fileno()),
            window,
            level,
            pass_fds=(child.fileno(),),
            cwd=directory,
            env={
                "HOME": str(directory),
                "PATH": "/usr/bin:/bin",
                "PYTHONPATH": str(SOURCE_DIR),
                "TZ": "Asia/Shanghai",
            },
            stdout=log,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
        child.close()
        try:
            reader, writer = await asyncio.open_connection(
                sock=parent, limit=1024 * 1024
            )
            try:
                raw = await asyncio.wait_for(reader.readline(), 90)
                if not raw:
                    raise RuntimeError(
                        "Replay service failed to start, see replay-server.log"
                    )
                ready = json.loads(raw)
                if ready["pid"] != process.pid or process.pid == os.getpid():
                    raise RuntimeError("Unexpected replay process")
                async with grpc.aio.insecure_channel(
                    f"127.0.0.1:{ready['port']}",
                    options=(("grpc.enable_retries", 0), ("grpc.enable_http_proxy", 0)),
                ) as channel:
                    driver = Driver(channel, ready)
                    await driver.ping()
                    yield driver
            finally:
                writer.close()
                await writer.wait_closed()
        finally:
            try:
                await asyncio.wait_for(process.wait(), 10)
            except TimeoutError:
                process.kill()
                await asyncio.wait_for(process.wait(), 5)
                raise
        if process.returncode:
            raise RuntimeError(f"Replay service exited with {process.returncode}")
