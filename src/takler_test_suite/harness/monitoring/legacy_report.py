"""Export only approved counters and durations from the four legacy reads."""

import csv
import json
from pathlib import Path
import sys

from .evidence import CLOCK_NAME, require
from .legacy import METHODS
from .qualification import CONFIG


def row(directory, trial, method, nodes):
    data = json.loads((directory / "observation.json").read_text())
    calls = json.loads((directory / "rpc.json").read_text())
    samples = [
        json.loads(line)
        for line in (directory / "resources.jsonl").read_text().splitlines()
    ]
    require(data["method"] == method and data["count"] == nodes, "wrong measurement")
    require(
        data["environment"]["native_sha256"] == CONFIG["baseline"]["native"],
        "wrong native build",
    )
    require(data["start"]["clock"] == data["end"]["clock"] == CLOCK_NAME, "mixed clock")
    require(
        data["start"]["ns"]
        <= data["open"]
        <= data["first_page"]
        <= data["installed"]
        <= data.get("drawn", data["finished"])
        <= data["finished"]
        <= data["end"]["ns"],
        "invalid measurement order",
    )
    require(
        data["cleanup"]["port_free"]
        and data["cleanup"]["fixture_closed"]
        and not data["cleanup"]["forced"]
        and data["cleanup"]["returncode"] == 0,
        "failed cleanup",
    )
    require(
        len(calls) == sum(data["requests"].values())
        and data["bytes"] == sum(c["reply_bytes"] for c in calls),
        "incomplete trace",
    )
    require(
        samples and all(s["clock"] == CLOCK_NAME for s in samples), "missing samples"
    )
    pages = data["requests"].get("ReadPage", data["requests"].get("ReadFullSnapshot"))
    require(pages and data["resets"] == 0, "unexpected page or reset count")
    require(
        data["version"] == 1
        and data["groups"]
        == {
            "summary": ["summary"],
            "tui": ["summary"],
            "six": CONFIG["groups"],
            "three": ["summary", "runtime", "parameters"],
        }[method],
        "different baseline fields",
    )
    if method == "tui":
        require(
            data["refresh_requests"] and data["requests"]["ReadSince"] == 1,
            "missing refresh",
        )
    if method == "summary":
        require(
            data["requests"]["ReadDetail"] == 1 and len(data["selected"]) == 4,
            "missing live selection",
        )
    ticks = {}
    for sample in samples:
        for p in sample["processes"]:
            ticks[(p["pid"], p["start_ticks"])] = p["cpu_ticks"]
    times = [s["ns"] for s in samples]
    return dict(
        trial=trial,
        method=method,
        nodes=nodes,
        version=data["version"],
        pages=pages,
        rpcs=len(calls),
        bytes=data["bytes"],
        resets=data["resets"],
        first_page_ms=(data["first_page"] - data["open"]) / 1e6,
        installed_ms=(data["installed"] - data["open"]) / 1e6,
        read_ms=(data.get("drawn", data["finished"]) - data["open"]) / 1e6,
        refresh_ms=data["refresh_ns"] / 1e6 if method == "tui" else "",
        rpc_ms=data["rpc_ns"] / 1e6,
        reader_peak_bytes=data["reader_peak"],
        service_peak_bytes=data["server_peak"],
        rss_sum_bytes=max(s["rss"] for s in samples),
        cpu_ticks=sum(ticks.values()),
        samples=len(times),
        max_sample_gap_ms=max((b - a for a, b in zip(times, times[1:])), default=0)
        / 1e6,
        cleanup="passed",
    )


def export(root, stream, nodes=112643):
    results = [
        row(root / f"{number}-{name}", number, name, nodes)
        for number in CONFIG["trial_order"]
        for name in METHODS
    ]
    writer = csv.DictWriter(stream, fieldnames=list(results[0]), lineterminator="\n")
    writer.writeheader()
    writer.writerows(results)


if __name__ == "__main__":
    export(Path(sys.argv[1]), sys.stdout)
