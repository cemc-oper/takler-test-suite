"""Run the installed TaklerServer with its bounded scheduler timing recorder."""

import argparse
import json
import os
from pathlib import Path
import resource
import time

from takler._native.timing import ScheduleTiming, token
from takler.server import TaklerServer
from takler.server.cli import resolve_connect_config, serve_forever


def _record_dispatch(transport, kind, journal):
    original = transport.handlers.dispatch

    async def observe(command, parse_request, *args, **kwargs):
        row = dict(
            command=command.value,
            transport=kind,
            arrived_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
        )

        def parse():
            request = parse_request()
            if hasattr(request, "attempt_id"):
                row.update(
                    node=token(request.node_path), attempt=token(request.attempt_id)
                )
            return request

        response = await original(command, parse, *args, **kwargs)
        row.update(
            flag=getattr(response, "flag", None),
            returned_ns=time.clock_gettime_ns(time.CLOCK_BOOTTIME),
            readers=len(transport.handlers.scheduler.query_service.monitors.readers),
        )
        journal.append(row)
        return response

    transport.handlers.dispatch = observe


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--config", type=Path, required=True)
    args = parser.parse_args()
    server = TaklerServer(
        bind_host="127.0.0.1", connect_config=resolve_connect_config(args.config)
    )
    timing = ScheduleTiming(capacity=16384)
    timing.clock = time.CLOCK_BOOTTIME
    server.scheduler.core_backend.tree.timing = timing
    journal = []
    for transport, kind in (
        (server.grpc_transport, "grpc"),
        (server.http_transport, "http"),
    ):
        if transport is not None:
            _record_dispatch(transport, kind, journal)
    try:
        serve_forever(server)
    finally:
        usage = resource.getrusage(resource.RUSAGE_SELF)
        data = dict(
            clock="CLOCK_BOOTTIME",
            pid=os.getpid(),
            samples=[s._asdict() for s in timing.samples],
            dropped=timing.dropped,
            counts=dict(timing.counts),
            commands=journal,
            cpu_seconds=usage.ru_utime + usage.ru_stime,
            peak_rss_kib=usage.ru_maxrss,
            checkpoint=server.shutdown_checkpoint_ok,
        )
        Path("scheduler-evidence.json").write_text(json.dumps(data) + "\n")


if __name__ == "__main__":
    main()
