"""Serve the original CAP-005/006 fixture and retain bounded full-monitor evidence."""

import asyncio
from collections import defaultdict, deque
import json
from pathlib import Path
import socket
import sys
from time import thread_time_ns

from takler.core import Task
from takler.protocol import monitor_v1 as wire
from takler.serialization.builder import walk
from takler.server import monitor, monitor_codec
from takler.server.auth import (
    AuthGate,
    AuthInterceptor,
    CredentialStore,
    QUERY_METHOD_PREFIX,
)
from takler.server.connect_config import AuthMode
from takler.server.grpc_transport import GrpcTransport
from takler.server.http_transport import HttpTransport

from ..harness.monitoring.evidence import require
from ..paths import SOURCE_DIR
from ..replay.clock import monotonic_ns
from ..replay.environment import source_digest
from ..replay.samples import load
from ..schedule.plan import fingerprint
from ..schedule.provenance import identity
from ..schedule.peer import sample
from .reference import save


class MonitorAuth(AuthInterceptor):
    """Keep the existing loopback workload unchanged. Authenticate all monitor RPCs."""

    async def intercept_service(self, continuation, handler_call_details):
        if handler_call_details.method == QUERY_METHOD_PREFIX + "Monitor":
            return await super().intercept_service(continuation, handler_call_details)
        return await continuation(handler_call_details)


class Listeners:
    def __init__(self, scheduler):
        gate = AuthGate(
            auth_mode=AuthMode.ENABLED,
            credential_store=CredentialStore(secret_file=Path("monitor-keys")),
        )
        options = dict(scheduler=scheduler, host="127.0.0.1", port=0)
        self.grpc = GrpcTransport(**options, interceptors=[MonitorAuth(gate=gate)])
        self.http = HttpTransport(**options, gate=gate)

    async def start(self):
        await self.grpc.start()
        self.port = self.grpc.port
        await self.http.start()
        self.listener = asyncio.create_task(self.http.run())
        self.web_port = self.http._server.servers[0].sockets[0].getsockname()[1]

    async def stop(self):
        await self.http.stop()
        await self.listener
        await self.grpc.stop()


def point(position):
    return [position.tree, position.observation]


class Trace:
    """The same publication clock and samples run with and without readers."""

    def __init__(self, cell):
        self.cell = cell
        self.pins = []
        self.recent = defaultdict(lambda: deque(maxlen=5))
        self.batches = []
        self.by_batch = {}
        self.publications = []
        self.requests = []
        self.resources = []
        self.samples = []
        self.active = False
        self.watching = None
        self.serials = {}
        self.owners = {}
        self.controls = {}
        self.slow = {}

    def prepare(self, bunch, idle=None):
        self.marker = idle or next(
            t
            for t in walk(bunch)
            if isinstance(t, Task)
            and t.state.suspended
            and not t.meters
            and not t.events
        )
        self.initial = self.marker.state.suspended

    def transport(self, scheduler):
        self.listeners = Listeners(scheduler)
        return self.listeners

    def latest(self):
        m = self.service
        version = m.store.pin_query()
        return (
            [version.state_version, m.observations.sequence],
            version,
            m.observations.current,
        )

    def retain(self, source, label, identity=None):
        target, version, facts = source
        # Identical targets across readers share a single reference traversal.
        if tuple(target) not in self.serials:
            self.serials[tuple(target)] = len(self.pins)
            self.pins.append(
                (
                    dict(
                        target=target,
                        ns=monotonic_ns(),
                        session_id=self.service.query.session_id,
                    ),
                    version,
                    facts,
                )
            )
        self.samples.append(
            dict(
                label=label,
                monitor_id=identity,
                target=target,
                ref=self.serials[tuple(target)],
                ns=monotonic_ns(),
            )
        )

    def publication(self, version, started, keys):
        require(version is not None, "publication failed")
        m = self.service
        target = [version.state_version, m.observations.sequence]
        if self.publications and self.publications[-1]["target"] == target:
            return
        self.publications.append(
            dict(
                ns=monotonic_ns(),
                start=started,
                target=target,
                keys=keys,
                pending=m.budget.pending,
                largest=max((len(r.pending) for r in m.readers.values()), default=0),
            )
        )
        if (
            self.cell["start"] == "off"
            and "burst" in self.cell["workload"]
            and len(self.publications) == 2
        ):
            self.retain((target, version, m.observations.current), "W")

    def capture(self, result):
        if not isinstance(result, wire.Batch) or result.batch_id in self.by_batch:
            return result
        pinned = monotonic_ns()
        identity = result.monitor_id
        reader = self.service.readers[identity]
        transfer = reader.current
        target = point(result.target)
        source = (target, transfer.version, transfer.evidence)
        row = dict(
            ns=pinned,
            monitor_id=identity,
            batch_id=result.batch_id,
            session_id=result.session_id,
            selection_hash=result.selection_hash,
            source=point(result.source) if result.source else None,
            target=target,
            owner=self.owners.setdefault(reader.owner, len(self.owners)),
            pin_bytes=transfer.version.retained_bytes,
            fact_bytes=transfer.evidence.size,
            shared_pin=any(
                other is not reader
                and other.current is not None
                and other.current.version is transfer.version
                and other.current.evidence is transfer.evidence
                for other in self.service.readers.values()
            ),
            page_rows=[],
            as_of=result.as_of,
        )
        self.batches.append(row)
        self.by_batch[result.batch_id] = row
        history = self.recent[identity]
        if not history:
            self.retain(source, "V", identity)
        elif len(history) == 1 and "burst" in self.cell["workload"]:
            self.retain(source, "W", identity)
        history.append(source)
        return result

    def install(self, scheduler, ready):
        self.scheduler = scheduler
        self.service = m = scheduler.query_service.monitors
        # The EPS fixture has no schedule manifest. Capture the same backend
        # and the exact EPS plan before launching any reader or traffic.
        if "idle" in ready and self.cell["workload"] == "eps-reads":
            ready.update(
                identity=identity(sys.argv[3]),
                mode="candidate" if scheduler._event_driven else "periodic",
                interval=scheduler.interval_main_loop,
                plan=fingerprint(load()[2]["eps-reads"]),
            )
        ready.update(monitor_source=source_digest(SOURCE_DIR), monitor_protocol=1)
        ready.update(
            http_port=self.listeners.web_port,
            session_id=m.query.session_id,
            marker=self.marker.node_path,
        )
        require(
            ready["marker"] not in ready["paths"],
            "supplementary marker collides with workload",
        )
        publish, finish = m.publish, m.finish
        real_open, real_poll, real_page = m.open, m.poll, m.page
        self.dispatch = monitor.dispatch
        self.build = monitor_codec.build

        def build(transfer, selection, **opts):
            # Timestamp the worker, not just the coroutine that submitted it.
            # Shared immutable pins may still require separate encodings.
            row = self.by_batch[transfer.header.batch_id]
            row["build_start"] = monotonic_ns()
            start_cpu = thread_time_ns()
            try:
                return self.build(transfer, selection, **opts)
            finally:
                row.update(
                    build_end=monotonic_ns(), worker_cpu=thread_time_ns() - start_cpu
                )

        def observe(version, hints):
            started = monotonic_ns()
            publish(version, hints)
            if self.active:
                self.publication(version, started, len(hints))

        def commit_facts():
            before = m.observations.sequence
            started = monotonic_ns()
            finish()
            if self.active and before != m.observations.sequence:
                self.publication(m.store.current, started, 0)

        async def page(request):
            reply = await real_page(request)
            if isinstance(reply, wire.Data):
                row = self.by_batch[request.batch_id]
                row["page_rows"].append([reply.index, reply.count, bool(reply.proof)])
                if reply.index == 0:
                    transfer = m.readers[request.monitor_id].current
                    row.update(
                        first_ready=monotonic_ns(),
                        pages=len(transfer.data.pages),
                        proof=transfer.data.proof.model_dump(),
                        reserved=transfer.reserved,
                        reused_from=getattr(transfer, "reused_from", None),
                    )
                if reply.index == 1 and self.cell["id"] == "M22":
                    token = Path("python-2/hold")
                    if token.exists() and token.read_text() == request.monitor_id:
                        require(not self.slow, "repeated cancellation page")
                        self.slow.update(
                            monitor_id=request.monitor_id,
                            batch_id=request.batch_id,
                            page=reply.index,
                            begin=monotonic_ns(),
                            active=True,
                        )
                        try:
                            await asyncio.Event().wait()
                        except asyncio.CancelledError:
                            self.slow["cancelled"] = monotonic_ns()
                            raise
                        finally:
                            self.slow["active"] = False
                if reply.proof:
                    row["last_ready"] = monotonic_ns()
            return reply

        async def observed(scheduler, raw, **opts):
            started = monotonic_ns()
            request = json.loads(raw)
            row = dict(
                begin=started,
                op=request["op"],
                request=len(raw),
                reply=0,
                batch_id=request.get("batch_id"),
                monitor_id=request.get("monitor_id"),
            )
            try:
                response = await self.dispatch(scheduler, raw, **opts)
                row.update(end=monotonic_ns(), reply=len(response))
                if len(response) < 4096:
                    doc = json.loads(response)
                    row["result"] = doc["op"]
                    row["version"] = doc["version"]
                    if doc["op"] == "batch":
                        row.update(
                            monitor_id=doc["monitor_id"], batch_id=doc["batch_id"]
                        )
                    if doc["op"] == "acked":
                        row.update(
                            proof=request["proof"],
                            position=point_from_json(doc["position"]),
                        )
                    if doc["op"] == "closed":
                        identity = request["monitor_id"]
                        row["released"] = (
                            identity not in m.readers
                            and identity not in m.requests.values()
                        )
                    if doc["op"] == "error":
                        row["code"] = doc["code"]
                return response
            except asyncio.CancelledError:
                row["result"] = "cancelled"
                raise
            finally:
                row.setdefault("end", monotonic_ns())
                self.requests.append(row)

        m.publish = observe
        m.finish = commit_facts
        m.open = lambda request: self.capture(real_open(request))
        m.poll = lambda request: self.capture(real_poll(request))
        m.page = page
        monitor.dispatch = observed
        monitor_codec.build = build

    def resource_sample(self):
        m = self.service
        readers = []
        for key, r in m.readers.items():
            transfer = r.current
            readers.append(
                [
                    key,
                    len(r.pending),
                    r.pending.size,
                    transfer.reserved if transfer else 0,
                    transfer.delivered if transfer else 0,
                ]
            )
        self.resources.append(
            [monotonic_ns(), m.budget.retained, len(m.builders.jobs), readers]
        )

    async def watch(self):
        while self.active:
            await asyncio.sleep(0.05)
            self.resource_sample()

    async def handle(self, request):
        kind = request["kind"]
        m = self.service
        if kind == "monitor-begin":
            # The workload may have staged observations before the reader opens.
            # Resolve them on both sides of the comparison at the same boundary.
            m.store.pin_query()
            m.finish()
            self.active = True
            current = self.latest()
            m.published = current[1]
            m.store.on_publish = m.publish
            self.publication(current[1], monotonic_ns(), 0)
            if self.cell["start"] == "off":
                self.retain(current, "V")
            # The paused, no-reader restart can finish within a single tick.
            self.resource_sample()
            self.watching = asyncio.create_task(self.watch())
        elif kind == "monitor-slow":
            identity = self.slow.get("monitor_id")
            return dict(
                **self.slow,
                ns=monotonic_ns(),
                readers=len(m.readers),
                retained=m.budget.retained,
                released=identity not in m.readers
                and identity not in m.requests.values(),
            )
        elif kind == "monitor-ref":
            label = request["label"]
            if self.cell["start"] == "off":
                self.retain(self.latest(), label)
            else:
                for identity, target in request["installed"].items():
                    matching = [
                        item for item in self.recent[identity] if item[0] == target
                    ]
                    require(len(matching) == 1, "lost reference before capture")
                    self.retain(matching[0], label, identity)
        elif kind == "monitor-next":
            self.scheduler._begin_write()
            try:
                self.marker.resume() if self.initial else self.marker.suspend()
            finally:
                self.scheduler._end_write()
            require(
                self.marker.state.suspended != self.initial and not self.marker.try_no,
                "marker did not change independently",
            )
        elif kind == "monitor-close":
            async with asyncio.timeout(5):
                while (
                    m.readers
                    or m.requests
                    or m.builders.jobs
                    or m.builders.pool
                    or m.budget.retained
                    or m._timer
                ):
                    await asyncio.sleep(0.01)
            self.resource_sample()
            self.active = False
            self.watching.cancel()
            await asyncio.gather(self.watching, return_exceptions=True)
            m.store.on_publish = None
        elif kind in ("monitor-end", "monitor-boundary"):
            m.store.pin_query()
            m.finish()
        else:
            raise ValueError("unexpected observation")
        state = dict(
            **sample(),
            target=self.latest()[0],
            readers=len(m.readers),
            retained=m.budget.retained,
        )
        self.controls[request.get("label", kind)] = state
        return state

    def save(self, directory=Path(".")):
        monitor.dispatch = self.dispatch
        monitor_codec.build = self.build
        trace = dict(
            controls=self.controls,
            slow=self.slow,
            batches=self.batches,
            samples=self.samples,
            requests=self.requests,
            published=self.publications,
            resources=self.resources,
        )
        (directory / "monitor-service.json").write_text(
            json.dumps(trace, separators=(",", ":"))
        )
        save(self.pins, directory)


def point_from_json(value):
    return [value["tree"], value["observation"]]


if __name__ == "__main__":
    cell = json.loads(Path("matrix.json").read_text())
    if cell["workload"] == "eps-reads":
        from ..replay.peer import serve
    else:
        from ..schedule.peer import serve
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:], monitor=Trace(cell)))
