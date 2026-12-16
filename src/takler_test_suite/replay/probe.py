"""Independent, preheated Ping client for the paired flash experiments."""

import asyncio
import json
import math
import os
import sys
from contextlib import asynccontextmanager
from pathlib import Path

import grpc
from takler.server.protocol import takler_pb2 as pb
from takler.server.protocol.takler_pb2_grpc import TaklerServerStub

from takler_test_suite.paths import SOURCE_DIR

from .driver import Operation, schedule
from .ledger import Ledger, latency


def ping_plan(seconds):
    return [
        Operation(f"ping-{i}", i / 10, None, "ping")
        for i in range(math.ceil(seconds * 10))
    ]


async def probe(port):
    async with grpc.aio.insecure_channel(
        f"127.0.0.1:{port}",
        options=(("grpc.enable_retries", 0), ("grpc.enable_http_proxy", 0)),
    ) as channel:
        stub = TaklerServerStub(channel)

        async def ping(op):
            reply = await stub.RunRequestPing(pb.PingRequest(), timeout=10)
            return dict(flag=0, bytes=reply.ByteSize())

        await ping(None)
        print("ready", flush=True)
        reader = asyncio.StreamReader()
        transport, _ = await asyncio.get_running_loop().connect_read_pipe(
            lambda: asyncio.StreamReaderProtocol(reader), sys.stdin
        )
        try:
            zero, seconds = json.loads(await asyncio.wait_for(reader.readline(), 10))
            steps = ping_plan(seconds)
            ledger = Ledger(steps, zero)

            async def dispatch(op, due):
                await ledger.issue(op, ping)

            async def watch_parent():
                await reader.read()
                raise ConnectionError("Ping driver disconnected")

            async with asyncio.TaskGroup() as group:
                watch = group.create_task(watch_parent())
                await schedule(steps, zero, dispatch)
                watch.cancel()
            Path("ping.json").write_text(
                json.dumps(dict(pid=os.getpid(), **ledger.export())) + "\n"
            )
        finally:
            transport.close()


@asynccontextmanager
async def monitor(directory, port, enabled):
    if not enabled:
        yield None
        return
    with (directory / "ping.log").open("w") as log:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            "takler_test_suite.replay.probe",
            str(port),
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
        try:
            if await asyncio.wait_for(process.stdout.readline(), 10) != b"ready\n":
                raise RuntimeError("Ping startup failed")
            yield process
        finally:
            process.stdin.close()
            try:
                await asyncio.wait_for(process.wait(), 3)
            except TimeoutError:
                process.kill()
                await asyncio.wait_for(process.wait(), 3)
                raise
            finally:
                (directory / "ping-cleanup.json").write_text(
                    json.dumps(dict(pid=process.pid, returncode=process.returncode))
                    + "\n"
                )


def check_probe(evidence, zero, seconds):
    """Rebuild timings from the independent client's original rows."""
    rows = evidence["operations"]
    plan = ping_plan(seconds)
    if evidence["zero"] != zero or evidence["retries"] or len(rows) != len(plan):
        raise ValueError("Unexpected Ping schedule")
    for row, op in zip(rows, plan, strict=True):
        if (
            row["id"] != op.id
            or row["kind"] != "ping"
            or row["offset"] != op.offset
            or row["due"] != zero + op.offset
            or (
                row["outcome"] == "ok"
                and not (
                    row["sent"] is not None
                    and row["finished"] is not None
                    and row["due"] <= row["sent"] <= row["finished"]
                )
            )
        ):
            raise ValueError(f"Unexpected Ping evidence at {op.id}")
    stats = latency(rows)
    if stats != evidence["summary"]["channels"]["ping"]:
        raise ValueError("Inconsistent Ping timings")
    if seconds == 60:
        stats["peak"] = latency([row for row in rows if 15 <= row["offset"] < 16])
    return stats


async def finish_probe(process, directory, zero, seconds):
    if process is None:
        return None
    if await asyncio.wait_for(process.wait(), 15):
        raise RuntimeError("Independent Ping failed")
    evidence = json.loads((directory / "ping.json").read_bytes())
    if evidence["pid"] != process.pid:
        raise RuntimeError("Unexpected probe identity")
    return check_probe(evidence, zero, seconds)


if __name__ == "__main__":
    asyncio.run(probe(int(sys.argv[1])))
