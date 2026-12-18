"""Isolated gRPC server with a write-only capture of reference roots."""

import asyncio
import socket
import sys

from takler.core import Task
from takler.protocol.monitor_v1 import Batch
from takler.serialization.builder import walk

from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns
from ..schedule.peer import serve
from .reference import save


class Capture:
    def __init__(self):
        self.pins = []
        self.batches = set()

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
        service = scheduler.query_service.monitors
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

    def save(self):
        save(self.pins)


if __name__ == "__main__":
    with socket.socket(fileno=int(sys.argv[1])) as endpoint:
        asyncio.run(serve(endpoint, *sys.argv[2:], monitor=Capture()))
