"""Isolated gRPC server with a write-only capture of reference roots."""

import asyncio
import json
from pathlib import Path
import socket
import sys

from takler.core import Task
from takler.protocol.monitor_v1 import Batch
from takler.protocol.query_v1 import PageRequest, SinceRequest
from takler.serialization.builder import walk

from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns
from ..schedule.peer import serve
from .reference import save


class Capture:
    def __init__(self):
        self.pins = []
        self.batches = set()
        self.published = []

    def prepare(self, bunch):
        self.meter = next(
            node
            for node in walk(bunch)
            if isinstance(node, Task) and node.state.suspended
        )
        self.meter.add_meter("progress", 0, 1000)
        self.meter.resume()
        require(self.meter.run(), "meter preparation")
        self.meter.init("fixture")

    def install(self, scheduler, ready):
        self.scheduler = scheduler
        service = scheduler.query_service.monitors
        collect = service._collect

        def observe(reader, old, version, hints):
            ns = monotonic_ns()
            collect(reader, old, version, hints)
            if reader.failure:
                return
            point = [reader.latest.tree, reader.latest.observation]
            if self.published and self.published[-1]["target"] == point:
                return
            meter = None
            if self.meter.node_path in hints:
                values = json.loads(version.node(self.meter.node_path).public)["meters"]
                meter = next(x["value"] for x in values if x["name"] == "progress")
            self.published.append(
                dict(
                    ns=ns,
                    target=point,
                    meter=meter,
                    tree=old is not version,
                    keys=len(hints),
                )
            )

        service._collect = observe
        ready["background"] = dict(
            path=self.meter.node_path,
            attempt=self.meter.attempt_id,
            generation=self.meter.definition_generation,
        )
        ready["session_id"] = scheduler.query_service.session_id

        def capture(method):
            def invoke(request):
                reply = method(request)
                if isinstance(reply, Batch) and reply.batch_id not in self.batches:
                    self.batches.add(reply.batch_id)
                    transfer = service.readers[reply.monitor_id].current
                    source = reply.source
                    info = dict(
                        ns=monotonic_ns(),
                        session_id=reply.session_id,
                        monitor_id=reply.monitor_id,
                        selection_hash=reply.selection_hash,
                        source=[source.tree, source.observation] if source else None,
                        target=[reply.target.tree, reply.target.observation],
                    )
                    require(
                        reply.target.observation == service.observations.sequence,
                        "wrong check sequence",
                    )
                    self.pins.append((info, transfer.version, transfer.evidence))
                return reply

            return invoke

        service.open = capture(service.open)
        service.poll = capture(service.poll)

    async def handle(self, request):
        service = self.scheduler.query_service
        journal = self.scheduler.query_changes
        if request["kind"] == "monitor-base":
            page = await service.page(
                PageRequest(
                    kind="page_request",
                    schema_version=1,
                    scope_path="/",
                    field_groups=["summary"],
                )
            )
            self.legacy = SinceRequest(
                kind="since_request",
                schema_version=1,
                session_id=page.session_id,
                query_id=page.query_id,
                scope_path="/",
                field_groups=["summary"],
                since_revision=page.base_revision,
            )
            reply = await service.since(self.legacy)
            require(
                reply.kind == "since" and reply.unchanged, "legacy cursor unavailable"
            )
            return dict(ns=monotonic_ns(), revision=page.base_revision)
        if request["kind"] == "monitor-history":
            reply = await service.since(self.legacy)
            return dict(
                ns=monotonic_ns(),
                revision=journal.revision,
                reason=getattr(reply, "reason", None),
                kind=reply.kind,
                lost=journal.since(self.legacy.since_revision) is None,
            )
        if request["kind"] == "monitor-clock":
            return dict(ns=monotonic_ns(), revision=journal.revision)
        raise ValueError("unsupported monitor control")

    def save(self):
        Path("published.json").write_text(json.dumps(self.published))
        save(self.pins)


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:], monitor=Capture()))
