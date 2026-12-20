"""Launch a private trial with a one-second sampler outside all measured processes."""

from hashlib import sha256
import json
import os
from pathlib import Path
import shutil
import signal
import subprocess
import sys
import time
import tomllib

from ..harness.capacity import descendants
from ..harness.monitoring.evidence import require, stamp
from ..paths import ASSETS, ROOT

LIMITS = tomllib.loads((ASSETS / "monitoring.toml").read_text())


def memory():
    fields = dict(
        line.split(":", 1) for line in Path("/proc/meminfo").read_text().splitlines()
    )
    return {
        key: int(fields[key].split()[0]) * 1024 for key in ("MemAvailable", "SwapFree")
    }


def host_activity():
    # System-wide counters for overlap checks on the Linux guest. No process
    # names, arguments, interfaces or other workloads' files are collected.
    cpu = Path("/proc/stat").read_text().splitlines()[0].split()[1:9]
    activity = dict(cpu_ticks=list(map(int, cpu)))
    for kind in ("cpu", "io", "memory"):
        path = Path("/proc/pressure") / kind
        if path.exists():
            first = path.read_text().splitlines()[0]
            activity[kind + "_stall_us"] = int(first.split("total=")[-1])
    for line in Path("/proc/vmstat").read_text().splitlines():
        name, value = line.split()
        if name in {"pswpin", "pswpout", "pgpgin", "pgpgout"}:
            activity[name] = int(value)
    return activity


def sample(root, pid, initial):
    rows = descendants(pid) if pid else []
    host = memory()
    return dict(
        **stamp(),
        available=host["MemAvailable"],
        free=shutil.disk_usage(root).free,
        swap_growth=initial["SwapFree"] - host["SwapFree"],
        processes=rows,
        rss=sum(p["rss_bytes"] for p in rows),
        load=os.getloadavg(),
        activity=host_activity(),
    )


def check(row):
    require(row["available"] >= LIMITS["min_available_bytes"], "memory reserve")
    require(row["free"] >= LIMITS["min_disk_free_bytes"], "disk reserve")
    require(row["swap_growth"] <= LIMITS["max_swap_growth_bytes"], "swap growth")
    require(row["rss"] <= LIMITS["max_rss_bytes"], "RSS ceiling")
    require(len(row["processes"]) <= LIMITS["max_owned_processes"], "owned processes")


def launch(
    directory,
    env,
    *,
    timeout=900,
    case="CAP-007",
    initial=None,
    output=None,
    observe=None,
    cleanup_seconds=150,
):
    directory = directory.resolve()
    require(
        not directory.is_relative_to(ROOT),
        "private directory outside the checkout required",
    )
    directory.mkdir(mode=0o700, parents=True)
    command = [
        sys.executable,
        "-B",
        "run.py",
        "--runs-dir",
        str(directory),
        "run",
        case,
        "--profile",
        "local",
    ]
    initial = initial or memory()
    check(sample(directory, None, initial))
    with (
        (directory / "resources.jsonl").open("x") as stream,
        subprocess.Popen(
            command,
            env={**os.environ, **env},
            cwd=ROOT,
            start_new_session=True,
            stdout=output,
            stderr=output,
        ) as process,
    ):
        end = time.monotonic() + timeout
        index = 0
        digest = sha256()
        try:
            while True:
                row = sample(directory, process.pid, initial)
                row["index"] = index
                index += 1
                try:
                    if observe is not None:
                        observe(row)
                finally:
                    line = json.dumps(row) + "\n"
                    digest.update(line.encode())
                    stream.write(line)
                    stream.flush()
                check(row)
                require(time.monotonic() < end, "window timeout")
                try:
                    result = process.wait(timeout=LIMITS["sample_seconds"])
                    receipt = dict(
                        **stamp(),
                        samples=index,
                        returncode=result,
                        sha256=digest.hexdigest(),
                    )
                    with (directory / "resources-end.json").open("x") as finished:
                        json.dump(receipt, finished)
                    return result
                except subprocess.TimeoutExpired:
                    continue
        except BaseException as exc:
            stream.write(
                json.dumps(dict(**stamp(), stopped=type(exc).__name__, reason=str(exc)))
                + "\n"
            )
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=cleanup_seconds)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=10)
            raise


def resources(path):
    rows = list(map(json.loads, path.read_text().splitlines()))
    require(rows, "missing resource samples")
    for row in rows:
        require("stopped" not in row, "resource protection stopped trial")
        check(row)
    times = [r["ns"] for r in rows]
    return dict(
        samples=len(rows),
        peak_rss=max(r["rss"] for r in rows),
        min_free=min(r["free"] for r in rows),
        min_available=min(r["available"] for r in rows),
        max_swap_growth=max(r["swap_growth"] for r in rows),
        max_gap_ms=max(((b - a) / 1e6 for a, b in zip(times, times[1:])), default=0),
    )
