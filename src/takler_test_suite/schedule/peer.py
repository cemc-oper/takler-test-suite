"""One isolated scheduler. The side channel never issues a downstream run."""

import asyncio
import json
import os
from pathlib import Path
import resource
import socket
import sys
import time

from takler._native.timing import ScheduleTiming
from takler.core import NodeStatus
from takler.logging import configure
from takler.server.grpc_transport import GrpcTransport
from takler.server.scheduler import Scheduler

from ..replay.clock import monotonic_ns
from ..replay.environment import logging_backend
from .plan import graph, inputs, fingerprint


def sample():
    loop = asyncio.get_running_loop()
    return dict(
        ns=monotonic_ns(),
        utc_ns=time.time_ns(),
        loop=loop.time(),
        cpu_ns=time.process_time_ns(),
        rss_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
        timers=len(loop._scheduled),
        local=time.strftime("%FT%T%z"),
    )


async def observe(scheduler, writer, targets, progress):
    """Forward actual submitted identities independently of diagnostic samples."""
    changes = scheduler.query_changes
    revision = changes.revision
    selected = {node.node_path: node for node in targets}
    sent = set()
    while True:
        started = monotonic_ns()
        await asyncio.sleep(0.005 if targets else 0.1)
        progress.append(monotonic_ns() - started)
        if not targets or changes.revision == revision:
            continue
        batches = changes.since(revision)
        revision = changes.revision
        dirty = {c.path for b in batches or () for c in b.changes}
        paths = (
            selected
            if batches is None or "/" in dirty
            else dirty.intersection(selected)
        )
        for path in paths:
            node = selected[path]
            if (
                node.state.node_status is NodeStatus.submitted
                and node.attempt_id not in sent
            ):
                sent.add(node.attempt_id)
                data = dict(
                    path=path,
                    attempt=node.attempt_id,
                    generation=node.definition_generation,
                    tries=node.try_no,
                )
                writer.write(json.dumps(["submission", data]).encode() + b"\n")
        await writer.drain()


def final_state(scheduler, nodes):
    version = scheduler.version_store.pin()
    result = {}
    for task in nodes:
        node = version.public_node(task.node_path)
        result[task.node_path] = dict(
            status=NodeStatus(node["state"]["status"]).name,
            tries=node["try_no"],
            attempt=node["attempt_id"],
            generation=node["definition_generation"],
            events=node["events"],
            meters=node["meters"],
        )
    return dict(version=version.state_version, count=len(version.index), tasks=result)


async def serve(sock, window, level):
    configure(level=level)
    reader, writer = await asyncio.open_connection(sock=sock)
    plan = inputs(window)
    bunch, actors, targets = graph(plan)
    scheduler = Scheduler(bunch, interval_main_loop=plan["interval"])
    for task in actors:
        if not task.run():
            raise RuntimeError("source preparation")
        task.init("fixture")
    scheduler.version_store.pin()
    transport = GrpcTransport(scheduler, host="127.0.0.1", port=0)
    loop = observer = None
    try:
        await transport.start()
        ready = dict(
            pid=os.getpid(),
            port=transport.port,
            logging_backend=logging_backend(),
            mode="candidate"
            if getattr(scheduler, "_event_driven", False)
            else "periodic",
            plan=fingerprint(plan),
            nodes=len(scheduler.core_backend.tree.nodes),
            paths=[n.node_path for n in actors + targets],
            attempts=[n.attempt_id for n in actors],
            generations=[n.get_flow().definition_generation for n in actors + targets],
            flows=list(bunch.flows),
            clock=sample(),
        )
        writer.write(json.dumps(ready).encode() + b"\n")
        await writer.drain()
        progress = []
        while raw := await reader.readline():
            request = json.loads(raw)
            if request["kind"] == "start" and loop is None:
                timing = ScheduleTiming(200000) if request["measure"] else None
                scheduler.core_backend.tree.timing = timing
                start = sample()
                observer = asyncio.create_task(
                    observe(scheduler, writer, targets, progress)
                )
                loop = asyncio.create_task(scheduler.run())
                result = start
            elif request["kind"] == "finish" and loop is not None:
                end = sample()
                await scheduler.stop()
                await loop
                observer.cancel()
                await asyncio.gather(observer, return_exceptions=True)
                if not observer.cancelled():
                    observer.result()
                data = dict(
                    start=start,
                    end=end,
                    progress=progress,
                    samples=timing.samples if timing else [],
                    counts=timing.counts if timing else {},
                    dropped=timing.dropped if timing else 0,
                    calls=scheduler.core_backend.calls,
                    final=final_state(scheduler, actors + targets),
                    calendars={k: v.calendar.to_dict() for k, v in bunch.flows.items()},
                )
                Path("service.json").write_text(json.dumps(data, default=str))
                result = end
            else:
                raise ValueError("invalid fixture request")
            writer.write(json.dumps([request["seq"], result]).encode() + b"\n")
            await writer.drain()
    finally:
        if observer is not None:
            observer.cancel()
        if loop is not None:
            await scheduler.stop()
            await loop
        await transport.stop()
        scheduler.query_service.close()
        writer.close()
        await writer.wait_closed()


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:]))
