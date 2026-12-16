"""Owned loopback service. The inherited socket carries fixture operations only."""

import asyncio
import json
import os
import socket
import sys
from time import monotonic

from takler.core import NodeStatus

from takler.logging import configure
from takler.server.grpc_transport import GrpcTransport
from takler.server.scheduler import Scheduler

from .samples import load
from .tree import SMALL, SMOKE, build


async def fixture(scheduler, tree, request):
    task = tree.actors[request["actor"]]
    started = monotonic()
    async with scheduler.query_state_lock:
        scheduler.query_changes.begin()
        try:
            if (
                request["kind"] != "submit"
                or task.state.node_status != NodeStatus.queued
            ):
                raise ValueError("unexpected fixture command")
            task.run()
        finally:
            scheduler.query_changes.end()
            scheduler.version_store.flush()
        version = scheduler.version_store.pin()
        if (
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
        )


async def serve(sock, window, level):
    configure(level=level)
    reader, writer = await asyncio.open_connection(sock=sock)
    _, shape, plans = load()
    if window == "smoke":
        shape, plan = SMALL, SMOKE
    else:
        plan = plans[window]
    tree = build(shape, plan)
    scheduler = Scheduler(tree.bunch)
    transport = GrpcTransport(scheduler, host="127.0.0.1", port=0)
    try:
        await transport.start()
        ready = dict(
            pid=os.getpid(),
            port=transport.port,
            paths=[a.node_path for a in tree.actors],
            idle=tree.idle.node_path,
        )
        writer.write(json.dumps(ready).encode() + b"\n")
        await writer.drain()
        # EOF also stops the peer if the driver disappears.
        while raw := await reader.readline():
            request = json.loads(raw)
            try:
                result = await fixture(scheduler, tree, request)
            except ValueError as error:
                result = {"error": str(error)}
            writer.write(json.dumps([request["seq"], result]).encode() + b"\n")
            await writer.drain()
    finally:
        await transport.stop()
        scheduler.query_service.close()
        writer.close()
        await writer.wait_closed()


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:]))
