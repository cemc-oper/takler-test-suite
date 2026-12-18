"""One isolated scheduler. The side channel never issues a downstream run."""

import asyncio
import json
import os
from pathlib import Path
import resource
import socket
import sys
import time
from types import SimpleNamespace

from takler._native.timing import ScheduleTiming
from takler.core import NodeStatus
from takler.logging import configure
from takler.server.grpc_transport import GrpcTransport
from takler.server.scheduler import Scheduler

from ..replay.clock import monotonic_ns
from ..replay.environment import logging_backend
from ..replay.peer import fixture
from ..replay.samples import WRITE
from ..replay.tree import MARKER
from .plan import prepare_graph, inputs, fingerprint
from .provenance import identity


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


async def observe(scheduler, writer, targets, progress, clocks):
    """Forward actual submitted identities independently of diagnostic samples."""
    changes = scheduler.query_changes
    revision = changes.revision
    selected = {node.node_path: node for node in targets}
    sent = set()
    while True:
        started = monotonic_ns()
        await asyncio.sleep(0.005 if targets else 0.1)
        now = monotonic_ns()
        progress.append(now - started)
        if clocks is not None:
            clocks.append((now, time.time_ns(), asyncio.get_running_loop().time()))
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
            suspended=node["state"]["suspended"],
            unknown=bool(node.get("submission_unknown_reason")),
            aborted=bool(node.get("aborted_reason")),
            marker=next(
                (p["value"] for p in node["user_parameters"] if p["name"] == MARKER),
                None,
            ),
        )
    limits = {
        name: version.public_node("/" + name)["limits"]
        for name in scheduler.bunch.flows
    }
    return dict(
        version=version.state_version,
        count=len(version.index),
        tasks=result,
        limits=limits,
    )


async def serve(sock, window, level, *, monitor=None):
    configure(level=level)
    reader, writer = await asyncio.open_connection(sock=sock)
    plan = inputs(window)
    due_wall_ns = None
    if window == "clock":
        due_wall_ns = (
            ((time.time_ns() // 10**9 + plan["lead_seconds"]) // 60 + 1) * 60 * 10**9
        )
    bunch, actors, targets, extras = prepare_graph(plan, due_wall_ns)
    if monitor is not None:
        monitor.prepare(bunch)
    nodes = actors + targets + extras
    channels = SimpleNamespace(actors=nodes)
    scheduler = Scheduler(bunch, interval_main_loop=plan["interval"])
    external = None
    observed = targets
    if "gates" in plan:
        from .external import External

        external = External(scheduler, plan, writer, targets)
        observed = [n for n in targets if n.node_path not in external.shells]
    meter_count = plan.get("load", {}).get("meters", 0)
    for task in actors + extras[:meter_count]:
        if not task.run():
            raise RuntimeError("source preparation")
        task.init("fixture")
    scheduler.version_store.pin()
    transport = (
        monitor.transport(scheduler)
        if hasattr(monitor, "transport")
        else GrpcTransport(scheduler, host="127.0.0.1", port=0)
    )
    loop = observer = None
    try:
        await transport.start()
        ready = dict(
            pid=os.getpid(),
            identity=identity(level),
            port=transport.port,
            logging_backend=logging_backend(),
            mode="candidate"
            if getattr(scheduler, "_event_driven", False)
            else "periodic",
            plan=fingerprint(plan),
            nodes=len(scheduler.core_backend.tree.nodes),
            paths=[n.node_path for n in nodes],
            due_wall_ns=due_wall_ns,
            interval=scheduler.interval_main_loop,
            extra_attempts=[n.attempt_id for n in extras[:meter_count]],
            references=sum(task.trigger_expression is not None for task in targets),
            attempts=[n.attempt_id for n in actors],
            generations=[n.get_flow().definition_generation for n in nodes],
            flows=list(bunch.flows),
            clock=sample(),
        )
        if monitor is not None:
            monitor.install(scheduler, ready)
        writer.write(json.dumps(ready).encode() + b"\n")
        await writer.drain()
        progress = []
        clocks = [] if window in ("clock", "idle") else None
        while raw := await reader.readline():
            request = json.loads(raw)
            if request["kind"] == "start" and loop is None:
                capacity = 2_000_000 if window == "burst-14040-slow" else 200_000
                timing = ScheduleTiming(capacity) if request["measure"] else None
                scheduler.core_backend.tree.timing = timing
                start = sample()
                observer = asyncio.create_task(
                    observe(scheduler, writer, observed, progress, clocks)
                )
                loop = asyncio.create_task(scheduler.run())
                result = start
            elif request["kind"] == WRITE and window == "mixed" and loop is not None:
                if (
                    not 2 * len(actors) + meter_count
                    <= request["actor"]
                    < len(nodes) - 1
                ):
                    raise ValueError("undeclared variable target")
                result = await fixture(scheduler, channels, request)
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
                    clocks=clocks,
                    samples=timing.samples if timing else [],
                    counts=timing.counts if timing else {},
                    dropped=timing.dropped if timing else 0,
                    calls=scheduler.core_backend.calls,
                    final=final_state(scheduler, nodes),
                    calendars={k: v.calendar.to_dict() for k, v in bunch.flows.items()},
                )
                Path("service.json").write_text(json.dumps(data, default=str))
                result = end
            elif (
                "fault" in plan
                and loop is not None
                and request["kind"] in ("state", "shutdown", "checkpoint")
            ):
                if request["kind"] == "checkpoint":
                    from ..replay.checkpoint import TimedSave

                    result = await TimedSave(bunch, checkpoint_file="fault.check").once(
                        scheduler
                    )
                elif request["kind"] == "shutdown":
                    await scheduler.stop()
                    await loop
                    result = sample()
                else:
                    async with scheduler.query_state_lock:
                        result = dict(
                            ns=monotonic_ns(), **final_state(scheduler, nodes)
                        )
            elif monitor is not None and request["kind"].startswith("monitor-"):
                result = await monitor.handle(request)
            elif external is not None and loop is not None:
                result = external.handle(request)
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
        if monitor is not None:
            await asyncio.to_thread(monitor.save)


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:]))
