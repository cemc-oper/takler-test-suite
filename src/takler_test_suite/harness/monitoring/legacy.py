"""Measure the four original read paths with the baseline server installed."""

import argparse
import asyncio
from collections import Counter
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import time
from unittest.mock import patch

import grpc
from takler.client.full_snapshot import FullSnapshotComplete
from takler.client.service_client import TaklerServiceClient
from takler.protocol.query_v1 import FULL_DEFAULT_GROUPS

from ...paths import ROOT
from ...replay.clock import monotonic_ns
from ...replay.driver import session
from ...replay.environment import environment
from ..capacity import descendants
from .evidence import require, stamp
from .windows import RpcTrace

METHODS = ("summary", "three", "six", "tui")


def read(ready, method):
    client = TaklerServiceClient(
        host="127.0.0.1", port=str(ready["port"]), transport_name="grpc"
    )
    target = ready["idle"]
    if method == "summary":
        client.start()
        try:
            snapshot = client.run_query_snapshot()
            installed = monotonic_ns()
            groups = ["runtime", "definition", "artifacts", "parameters"]
            detail = client.run_query_detail(snapshot, target, groups)
            require(
                detail.path == target and detail.requested_groups == groups,
                "missing detail",
            )
            return dict(
                version=snapshot.revision,
                count=len(snapshot.ordered_paths),
                groups=["summary"],
                selected=groups,
                installed=installed,
            )
        finally:
            client.close_channel()
    groups = (
        ["summary", "runtime", "parameters"]
        if method == "three"
        else list(FULL_DEFAULT_GROUPS)
    )
    count = 0
    complete = None
    for row in client.iter_full_snapshot(field_groups=groups):
        if isinstance(row, FullSnapshotComplete):
            complete = row
            continue
        require(
            row["summary"]
            and set(row["groups"]) == set(groups) - {"summary", "service"},
            "missing groups",
        )
        count += 1
    require(
        complete and complete.total_nodes == count and complete.scope_path == "/",
        "incomplete export",
    )
    require(("service" in groups) == (complete.service is not None), "service coverage")
    return dict(
        version=complete.state_version,
        count=count,
        groups=groups,
        digest=complete.sha256,
        installed=monotonic_ns(),
    )


async def screen(ready, trace):
    from takler.tui.app import TaklerTuiApp
    from takler.tui.service import TaklerTuiService
    from textual.widgets import Switch

    class Observed(TaklerTuiService):
        # This historical measurement explicitly exercises the v1 query path.
        open_monitor = None

        pages = 0
        polls = 0

        def read_snapshot(self, **options):
            result = super().read_snapshot(**options)
            self.pages += 1
            self.received = monotonic_ns()
            return result

        def read_since(self, snapshot, **options):
            result = super().read_since(snapshot, **options)
            self.polls += 1
            return result

    with Observed("127.0.0.1", ready["port"], transport_name="grpc") as service:
        app = TaklerTuiApp(service)
        async with asyncio.timeout(60), app.run_test(size=(120, 40)) as pilot:
            app.query_one("#toolbar-auto-switch", Switch).value = False
            while not service.pages or app._snapshot is None:
                await pilot.pause(0.01)
            while "f000" not in app.export_screenshot():
                await pilot.pause(0.02)
            first = monotonic_ns()
            view = app._snapshot.query
            require(
                view.scope_path == "/" and not view.stale_scopes, "invalid TUI scope"
            )
            require(app._snapshot.service.status == "running", "missing root service")
            before = len(trace.calls)
            start = monotonic_ns()
            app.action_refresh()
            while not service.polls or any(
                w.group == "refresh" and w.is_running for w in app.workers
            ):
                await pilot.pause(0.01)
            require("f000" in app.export_screenshot(), "missing refresh")
            refreshed = monotonic_ns()
            require(
                view.revision == app._snapshot.query.revision and service.pages == 1,
                "unexpected rebuild",
            )
            return dict(
                version=view.revision,
                count=len(view.ordered_paths),
                installed=service.received,
                drawn=first,
                groups=["summary"],
                root=["service", "parameters"],
                first_requests=before,
                refresh_ns=refreshed - start,
                refresh_requests=len(trace.calls) - before,
            )


async def measure(directory, method, large):
    result = dict(method=method, start=stamp(), environment=environment())
    async with session(
        directory, "eps-reads" if large else "smoke", startup=180, shutdown=30
    ) as driver:
        channel = grpc.insecure_channel
        trace = RpcTrace(clock_ns=monotonic_ns)

        def traced(*args, **kwargs):
            return grpc.intercept_channel(channel(*args, **kwargs), trace)

        with patch.object(grpc, "insecure_channel", traced):
            result["open"] = monotonic_ns()
            info = (
                await screen(driver.ready, trace)
                if method == "tui"
                else await asyncio.to_thread(read, driver.ready, method)
            )
            result["finished"] = monotonic_ns()
        require(
            info["count"] == driver.ready["nodes"] + 1 and info["version"],
            "tree coverage",
        )
        require(
            trace.calls
            and all(
                row["code"] == "OK" and "query_error" not in row for row in trace.calls
            ),
            "RPC failure",
        )
        result.update(
            info,
            requests=dict(Counter(row["method"] for row in trace.calls)),
            bytes=sum(row["reply_bytes"] for row in trace.calls),
            rpc_ns=sum(row["end_ns"] - row["start_ns"] for row in trace.calls),
            first_page=next(
                row["end_ns"]
                for row in trace.calls
                if row["method"] in ("ReadPage", "ReadFullSnapshot")
            ),
            resets=sum("reset_reason" in row for row in trace.calls),
        )
        (directory / "rpc.json").write_text(json.dumps(trace.calls))
    result.update(
        reader_peak=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024,
        server_peak=resource.getrusage(resource.RUSAGE_CHILDREN).ru_maxrss * 1024,
        cleanup=json.loads((directory / "replay-cleanup.json").read_text()),
        end=stamp(),
    )
    (directory / "observation.json").write_text(json.dumps(result, indent=2))


def memory():
    return {
        k.removesuffix(":"): int(v) * 1024
        for k, v, *_ in (
            line.split() for line in Path("/proc/meminfo").read_text().splitlines()
        )
    }


def run_trial(directory, method, large):
    directory.mkdir(mode=0o700)
    cmd = [
        sys.executable,
        "-B",
        "-m",
        __spec__.name,
        str(directory),
        "--worker",
        method,
    ]
    if large:
        cmd.append("--large")
    swap = memory()["SwapFree"]
    with (
        (directory / "resources.jsonl").open("w") as stream,
        subprocess.Popen(cmd) as child,
    ):
        try:
            end = time.monotonic() + 400
            while child.poll() is None:
                rows = descendants(child.pid)
                mem = memory()
                rss = sum(row["rss_bytes"] for row in rows)
                disk = shutil.disk_usage(directory).free
                stream.write(
                    json.dumps(
                        dict(
                            **stamp(),
                            processes=rows,
                            rss=rss,
                            available=mem["MemAvailable"],
                            disk=disk,
                            swap_growth=swap - mem["SwapFree"],
                        )
                    )
                    + "\n"
                )
                stream.flush()
                require(
                    rss <= 8 << 30
                    and mem["MemAvailable"] >= 4 << 30
                    and disk >= 20 << 30
                    and swap - mem["SwapFree"] <= 1 << 30,
                    "resource guard",
                )
                require(time.monotonic() < end, "timeout")
                try:
                    child.wait(1)
                except subprocess.TimeoutExpired:
                    pass
            require(child.returncode == 0, "baseline worker failed")
        finally:
            if child.poll() is None:
                child.terminate()
                try:
                    child.wait(30)
                except subprocess.TimeoutExpired:
                    child.kill()
                    child.wait()
    data = json.loads((directory / "observation.json").read_text())
    elapsed = (data.get("drawn", data["finished"]) - data["open"]) / 1e9
    print(
        directory.name, data["count"], data["requests"], round(elapsed, 3), flush=True
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--large", action="store_true")
    parser.add_argument("--worker", choices=METHODS, help=argparse.SUPPRESS)
    parser.add_argument("--pilot", choices=METHODS)
    options = parser.parse_args()
    directory = options.directory.resolve()
    require(
        not directory.is_relative_to(ROOT),
        "use a private directory outside the checkout",
    )
    os.umask(0o077)
    if options.worker:
        asyncio.run(measure(directory, options.worker, options.large))
        return
    directory.mkdir(mode=0o700)
    if options.pilot:
        run_trial(directory / "pilot", options.pilot, options.large)
        return
    for trial in range(4):
        for name in METHODS:
            run_trial(directory / f"{trial}-{name}", name, options.large)


if __name__ == "__main__":
    main()
