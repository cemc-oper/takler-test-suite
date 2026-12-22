"""Sample Linux client executables independently of the monitor driver's own events."""

import argparse
import json
import os
from pathlib import Path
import time

from ..recovery.inputs import private_root
from ..replay.clock import monotonic_ns
from .handoff import process_identity
from .monitoring.evidence import require


PROBES = {
    b"takler_test_suite.full_monitor.python_probe": "python",
    b"takler_test_suite.full_monitor.tui_probe": "tui",
}


def observe(process, go):
    """Use only PIDs from the selected run. Never persist credentials or arguments."""
    pid, ticks = process["pid"], process["start_ticks"]
    path = Path("/proc") / str(pid)
    if process_identity(pid) != ticks:
        return None
    exe = (path / "exe").resolve(strict=True)
    argv = (path / "cmdline").read_bytes().split(b"\0")
    if exe == go:
        role = "go"
    elif len(argv) >= 4 and argv[1:3] == [b"-B", b"-m"] and argv[3] in PROBES:
        role = PROBES[argv[3]]
    else:
        return None
    libraries = sorted(
        {
            line.split()[-1]
            for line in (path / "maps").read_text().splitlines()
            if "/takler_core_native." in line or "/takler_summary_kernel." in line
        }
    )
    ns = monotonic_ns()
    if process_identity(pid) != ticks or (path / "exe").resolve(strict=True) != exe:
        return None
    return dict(
        pid=pid,
        ticks=ticks,
        exe=str(exe),
        argv0=os.fsdecode(argv[0]),
        role=role,
        ns=ns,
        libraries=libraries,
    )


def record(file, go, seen, output):
    with file.open("rb") as stream:
        stream.seek(max(0, os.fstat(stream.fileno()).st_size - 65536))
        rows = stream.read().splitlines()
    if not rows:
        return
    try:
        current = json.loads(rows[-1])
    except json.JSONDecodeError:
        # The writer may be appending a sample. The audit accounts for every client.
        return
    for p in current["processes"]:
        key = p["pid"], p["start_ticks"]
        if key in seen:
            continue
        try:
            sample = observe(p, go)
        except (FileNotFoundError, ProcessLookupError):
            continue
        if sample:
            print(
                json.dumps(dict(folder=file.parent.name, **sample)),
                file=output,
                flush=True,
            )
            seen.add(key)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--go", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--stop", type=Path, required=True)
    args = parser.parse_args()
    os.umask(0o077)
    go = args.go.resolve(strict=True)
    out = private_root(args.output.parent) / args.output.name
    require(
        not out.is_relative_to(args.runs_dir.resolve()) and not args.stop.exists(),
        "Use an independent directory and a fresh end marker",
    )
    seen = set()
    with out.open("x") as stream:
        while not args.stop.exists():
            latest = max(args.runs_dir.glob("??-r?-*/resources.jsonl"), default=None)
            if latest:
                record(latest, go, seen, stream)
            time.sleep(1)


if __name__ == "__main__":
    main()
