"""Owned loopback service. The inherited socket carries fixture operations only."""

import asyncio
import json
import os
import socket
import sys

from takler.core import NodeStatus
from takler.logging import configure
from takler.server.grpc_transport import GrpcTransport
from takler.server.scheduler import Scheduler

from .checkpoint import TimedSave
from .clock import monotonic
from .environment import logging_backend
from .eps import SMALL_EPS
from .samples import WRITE, load
from .tree import MARKER, SMALL, SMOKE, build


async def fixture(scheduler, tree, request):
    task = tree.actors[request["actor"]]
    started = monotonic()
    async with scheduler.query_state_lock:
        writing = request["kind"] == WRITE
        before = scheduler.version_store.pin()
        old_attempt = task.attempt_id
        scheduler.query_changes.begin()
        try:
            if writing:
                marker = task.find_user_parameter(MARKER)
                if marker is None:
                    raise ValueError("missing declared marker")
                marker.value = request["value"]
            elif (
                request["kind"] == "submit"
                and task.state.node_status == NodeStatus.queued
            ):
                task.run()
            else:
                raise ValueError("unexpected fixture command")
        finally:
            scheduler.query_changes.end()
            scheduler.version_store.flush()
        version = scheduler.version_store.pin()
        fields = {}
        if writing:
            public = version.public_node(task.node_path)
            values = {p["name"]: p["value"] for p in public["user_parameters"]}
            if (
                version.state_version <= before.state_version
                or values.get(MARKER) != request["value"]
                or task.attempt_id != old_attempt
            ):
                raise ValueError("marker publication mismatch")
            fields = dict(value=values[MARKER], previous_version=before.state_version)
        elif (
            not task.attempt_id
            or task.try_no != 1
            or task.state.node_status != NodeStatus.submitted
        ):
            raise ValueError("missing submission receipt")
        return dict(
            path=task.node_path,
            attempt=task.attempt_id,
            version=version.state_version,
            service_started=started,
            service_finished=monotonic(),
            **fields,
        )


async def save(scheduler, writer, seq):

    manager = TimedSave(scheduler.bunch, checkpoint_file="replay.check")
    result = await manager.once(scheduler)
    writer.write(json.dumps([seq, result]).encode() + b"\n")
    await writer.drain()


async def serve(sock, window, level, *, monitor=None):
    configure(level=level)
    reader, writer = await asyncio.open_connection(sock=sock)
    _, shape, plans = load()
    if window == "smoke":
        shape, plan = SMALL, SMOKE
    elif window in SMALL_EPS:
        shape, plan = SMALL, SMALL_EPS[window]
    else:
        plan = plans[window]
    tree = build(shape, plan)
    if monitor is not None:
        monitor.prepare(tree.bunch, tree.idle)
    scheduler = Scheduler(tree.bunch)
    transport = (
        monitor.transport(scheduler)
        if monitor is not None
        else GrpcTransport(scheduler, host="127.0.0.1", port=0)
    )
    try:
        await transport.start()
        ready = dict(
            pid=os.getpid(),
            logging_backend=logging_backend(),
            nodes=shape["nodes"],
            port=transport.port,
            paths=[a.node_path for a in tree.actors],
            idle=tree.idle.node_path,
        )
        if monitor is not None:
            monitor.install(scheduler, ready)
        writer.write(json.dumps(ready).encode() + b"\n")
        await writer.drain()
        # EOF also stops the peer if the driver disappears.
        async with asyncio.TaskGroup() as tasks:
            while raw := await reader.readline():
                request = json.loads(raw)
                if request["kind"] == "checkpoint":
                    tasks.create_task(save(scheduler, writer, request["seq"]))
                    continue
                try:
                    if monitor is not None and request["kind"].startswith("monitor-"):
                        result = await monitor.handle(request)
                    else:
                        result = await fixture(scheduler, tree, request)
                except ValueError as error:
                    result = {"error": str(error)}
                writer.write(json.dumps([request["seq"], result]).encode() + b"\n")
                await writer.drain()
                # Buffered fixture bursts must not monopolize the gRPC event loop.
                await asyncio.sleep(0)
    finally:
        await transport.stop()
        scheduler.query_service.close()
        writer.close()
        await writer.wait_closed()
        if monitor is not None:
            await asyncio.to_thread(monitor.save)


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:]))
