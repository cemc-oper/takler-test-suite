"""Owned loopback service. The inherited socket carries fixture operations only."""

import asyncio
import json
import os
import socket
import sys

from takler.logging import configure
from takler.server.grpc_transport import GrpcTransport
from takler.server.scheduler import Scheduler

from .samples import load
from .tree import SMALL, SMOKE, build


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
        await reader.read()
    finally:
        await transport.stop()
        scheduler.query_service.close()
        writer.close()
        await writer.wait_closed()


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:]))
