"""Run an absolute schedule in the client process, one serial lane per task."""

import asyncio
import json
import os
import socket
import sys
from collections import Counter, defaultdict
from contextlib import asynccontextmanager
from dataclasses import dataclass
from itertools import count

import grpc
from takler.server.protocol import takler_pb2 as pb
from takler.server.protocol.takler_pb2_grpc import TaklerServerStub

from takler_test_suite.paths import SOURCE_DIR
from takler_test_suite.harness.lifecycle import Lifecycle, check_ports, interrupted

from .clock import sleep_until
from .environment import logging_backend
from .query import Workload
from .samples import READS, WRITE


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


def read_operations(plan):
    concurrent = Counter()
    steps = []
    for i, (offset, kind) in enumerate(plan["reads"]):
        steps.append(
            Operation(f"read-{i}", offset, None, kind, concurrent[offset, kind])
        )
        concurrent[offset, kind] += 1
    return steps


async def schedule(steps, zero, send):
    lanes = defaultdict(list)
    for op in steps:
        lane = op.actor if op.actor is not None else op.id
        if op.kind == "query":
            lane = ("query", op.index % 8)
        if op.kind == "sync":
            lane = ("cursor", op.index)
        lanes[lane].append((op, zero + op.offset))

    async def play(lane):
        for op, due in lane:
            await sleep_until(due)
            await send(op, due)

    async with asyncio.TaskGroup() as group:
        for lane in lanes.values():
            group.create_task(play(lane))


class Fixtures:
    """Correlate fixture replies without serializing unrelated sends."""

    def __init__(self, writer):
        self.writer = writer
        self.sequence = count()
        self.pending = {}
        self.closed = False
        self.submissions = asyncio.Queue()

    async def request(self, kind, actor, **fields):
        if self.closed:
            raise ConnectionError("Fixture channel closed")
        seq = next(self.sequence)
        reply = asyncio.get_running_loop().create_future()
        self.pending[seq] = reply
        try:
            self.writer.write(
                json.dumps(dict(seq=seq, kind=kind, actor=actor, **fields)).encode()
                + b"\n"
            )
            async with asyncio.timeout(
                135 if kind in ("checkpoint", "monitor-final") else 20
            ):
                await self.writer.drain()
                return await reply
        finally:
            self.pending.pop(seq, None)

    async def listen(self, reader):
        try:
            while raw := await reader.readline():
                seq, value = json.loads(raw)
                if seq == "submission":
                    self.submissions.put_nowait(value)
                    continue
                reply = self.pending.get(seq)
                if reply is not None and not reply.done():
                    reply.set_result(value)
            raise ConnectionError("Replay service disconnected")
        finally:
            self.closed = True
            for reply in self.pending.values():
                if not reply.done():
                    reply.set_exception(ConnectionError("Fixture channel lost"))


class Driver:
    def __init__(self, channel, ready, fixtures):
        self.fixtures = fixtures
        self.attempts = {}
        self.ready = ready
        self.readers = Workload(ready)
        self.stub = TaklerServerStub(channel)

    async def prepare(self, plan):
        receipts = []
        for actor, phase in enumerate(plan["phases"]):
            if phase == "new":
                continue
            for kind in ("submit", "init") if phase == "active" else ("submit",):
                op = Operation(f"prepare-{actor}-{kind}", 0, actor, kind)
                receipt = await self.call(op)
                receipts.append(dict(id=op.id, kind=kind, actor=actor, **receipt))
                if receipt["flag"]:
                    raise RuntimeError(f"Failed to prepare actor {actor}")
        return receipts

    async def call(self, op, *, value=None, attempt_override=None):
        if op.kind == "checkpoint":
            return await self.fixtures.request("checkpoint", None)
        if op.kind == "requeue":
            path = self.ready["idle"]
            reply = await self.stub.RunCommandRequeue(
                pb.RequeueCommand(node_path=[path]), timeout=20
            )
            item = reply.results[0] if len(reply.results) == 1 else None
            valid = item and not item.flag and item.target == path
            return dict(
                flag=reply.flag or int(not valid),
                target=item.target if item else None,
                effect=item.effect if item else None,
                bytes=reply.ByteSize(),
            )
        if op.kind in READS or op.kind == "query":
            return await asyncio.to_thread(self.readers.read, op)
        actor = op.actor
        path = self.ready["paths"][actor]
        if op.kind == "force":
            target = path + ":ready"
            reply = await self.stub.RunCommandForce(
                pb.ForceCommand(path=[target], state=pb.ForceCommand.set), timeout=20
            )
            item = reply.results[0] if len(reply.results) == 1 else None
            return dict(
                flag=reply.flag or (item.flag if item else 1),
                path=path,
                target=item.target if item else None,
                effect=item.effect if item else None,
                bytes=reply.ByteSize(),
            )
        if op.kind == WRITE:
            marker = value if value is not None else f"value-{actor}-{op.index}"
            result = await self.fixtures.request(WRITE, actor, value=marker)
            return dict(flag=int("error" in result), **result)
        if op.kind == "submit":
            result = await self.fixtures.request("submit", actor)
            if "error" in result:
                return dict(flag=1, **result)
            if result["path"] != path or actor in self.attempts:
                raise RuntimeError(f"Unexpected submission for {actor}")
            self.attempts[actor] = result["attempt"]
            return dict(flag=0, **result)
        attempt = attempt_override or self.attempts[actor]
        child = pb.ChildCommandOptions(
            node_path=path, source_task_path=path, attempt_id=attempt
        )
        fields = {}
        if op.kind == "init":
            fields["task_id"] = f"local{actor}"
            rpc = self.stub.RunCommandInit(
                pb.InitCommand(child_options=child, task_id=fields["task_id"]),
                timeout=20,
            )
        elif op.kind == "event":
            fields["event"] = f"e{op.index}"
            rpc = self.stub.RunCommandEvent(
                pb.EventCommand(child_options=child, event_name=fields["event"]),
                timeout=20,
            )
        elif op.kind == "meter":
            fields["progress"] = op.index + 1
            rpc = self.stub.RunCommandMeter(
                pb.MeterCommand(
                    child_options=child,
                    meter_name="progress",
                    meter_value=str(fields["progress"]),
                ),
                timeout=20,
            )
        elif op.kind == "done":
            rpc = self.stub.RunCommandComplete(
                pb.CompleteCommand(child_options=child), timeout=20
            )
        else:
            raise ValueError(op.kind)
        reply = await rpc
        return dict(
            flag=reply.flag,
            attempt=attempt,
            path=path,
            bytes=reply.ByteSize(),
            **fields,
        )

    async def ping(self):
        await self.stub.RunRequestPing(pb.PingRequest(), timeout=5)


@asynccontextmanager
async def session(
    directory,
    window="smoke",
    level="INFO",
    *,
    startup=90,
    shutdown=10,
    peer="takler_test_suite.replay.peer",
):
    ready = {}
    writer = None
    parent, child = socket.socketpair()
    with parent, child, (directory / "replay-server.log").open("w") as log:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-B",
            "-m",
            peer,
            str(child.fileno()),
            window,
            level,
            pass_fds=(child.fileno(),),
            cwd=directory,
            env={
                "HOME": str(directory),
                "PYTHONFAULTHANDLER": "1",
                "PATH": "/usr/bin:/bin",
                "PYTHONPATH": str(SOURCE_DIR),
                "TZ": "Asia/Shanghai",
            },
            stdout=log,
            stderr=asyncio.subprocess.STDOUT,
            start_new_session=True,
        )
        child.close()
        life = None
        try:
            life = Lifecycle(
                directory / "replay-lifecycle.json", process.pid, "replay", peer
            )
            reader, writer = await asyncio.open_connection(
                sock=parent,
                limit=4 * 1024 * 1024 if window == "burst-14040-slow" else 1024 * 1024,
            )
            try:
                raw = await life.read_ready(reader, startup)
                if not raw:
                    raise RuntimeError(
                        "Replay service failed to start, see replay-server.log"
                    )
                ready = json.loads(raw)
                if ready["pid"] != process.pid or process.pid == os.getpid():
                    raise RuntimeError("Unexpected replay process")
                if ready["logging_backend"] != logging_backend():
                    raise RuntimeError(
                        "Driver and replay service use different logging backends"
                    )
                async with grpc.aio.insecure_channel(
                    f"127.0.0.1:{ready['port']}",
                    options=(("grpc.enable_retries", 0), ("grpc.enable_http_proxy", 0)),
                ) as channel:
                    fixtures = Fixtures(writer)
                    driver = Driver(channel, ready, fixtures)
                    await driver.ping()
                    life.ready(
                        [ready[key] for key in ("port", "http_port") if ready.get(key)]
                    )
                    async with asyncio.TaskGroup() as group:
                        listener = group.create_task(fixtures.listen(reader))
                        try:
                            yield driver
                        finally:
                            listener.cancel()
                            driver.readers.close()
            finally:
                writer.close()
                await asyncio.wait_for(writer.wait_closed(), 2)
        finally:
            failure = sys.exception()
            parent.close()
            forced = False
            try:
                await asyncio.wait_for(process.wait(), shutdown)
            except TimeoutError:
                forced = True
                if process.returncode is None:
                    process.kill()
                await asyncio.wait_for(process.wait(), 5)
            free = None
            verified = False
            if life:
                if failure is not None:
                    interrupted(life)
                free = check_ports(life)
                verified = life.finish(process.returncode, free=free, forced=forced)
            cleanup = dict(
                pid=process.pid,
                returncode=process.returncode,
                forced=forced,
                port=ready.get("port"),
                port_free=free,
                cleanup_verified=verified,
                fixture_closed=writer is None or writer.is_closing(),
            )
            (directory / "replay-cleanup.json").write_text(json.dumps(cleanup) + "\n")
            if (forced or not verified) and failure is None:
                raise RuntimeError("Replay service did not shut down cleanly")
        if process.returncode:
            raise RuntimeError(f"Replay service exited with {process.returncode}")
