"""Validate the private fault windows and export only counts and durations."""

import argparse
import csv
import json
from pathlib import Path

from ...full_monitor.fault_link import verify_retries
from ...full_monitor.faults import inventory, plan
from ..runtime import require
from .tui import screen_observation


def lines(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def inspect_reader(path, killed=False):
    events = lines(path / "events.jsonl")
    require(
        events and all(e["ok"] and not e.get("legacy") for e in events),
        "failed reader or fallback",
    )
    require(not any(e["event"] == "suspend" for e in events), "stale control issued")
    installed = [
        e for e in events if e["event"] == "update" and e["state"] == "confirming"
    ]
    saved = [e for e in events if e["event"] == "saved"]

    def keys(items):
        return [(e["monitor_id"], e["index"], e["position"]) for e in items]

    require(keys(installed) == keys(saved), "missing installation")
    files = list(path.rglob("installed-*.ndjson"))
    require(
        len(files) == len(saved) == len(list(path.rglob("expected-*.ndjson"))),
        "unmatched installation",
    )
    for entry in files:
        expected = entry.with_name(entry.name.replace("installed-", "expected-"))
        require(
            entry.stat().st_size and expected.read_bytes() == entry.read_bytes(),
            "wrong view",
        )
    for event in events:
        if event.get("state") in ("denied", "unsupported"):
            require(
                event["stale"] and not event.get("nodes"), "ineligible data available"
            )
    last = events[-1]
    if killed:
        require(
            not any(e["event"] == "closed" for e in events),
            "not a silent disappearance",
        )
        return len(files), 0
    require(
        last["event"] == "closed"
        and 0 <= last["ns"] - last["start_ns"] <= 5_000_000_000,
        "late reader shutdown",
    )
    return len(files), last["ns"] - last["start_ns"]


LABELS = (
    "initial ping base busy folded selected values paused refused manual resumed detail "
    "subtree parent search-box found replaced removed restored before-rotation before-revoke "
    "denied recovered failed retry"
).split()


def inspect_terminal(path):
    frames = lines(path / "frames.jsonl")
    require([r["label"] for r in frames] == LABELS, "missing terminal observation")
    require(
        all(a["ns"] < b["ns"] for a, b in zip(frames, frames[1:])), "reordered frame"
    )
    for row in frames:
        text = (path / (row["label"] + ".txt")).read_text()
        require(
            all(v in text for v in row["words"])
            and not any(v in text for v in row["absent"]),
            "frame does not prove observation",
        )
    for label, state in (("selected", "aborted"), ("replaced", "unknown")):
        require(
            screen_observation(
                (path / (label + ".txt")).read_text().splitlines(),
                "/forecast/hidden",
                state,
                False,
            ),
            "selection and detail do not agree",
        )
    ui = lines(path / "ui.jsonl")
    denied = [row for row in ui if row["state"] == "denied"]
    require(
        denied
        and all(
            not any(
                row[k]
                for k in (
                    "selected",
                    "detail",
                    "alerts",
                    "matches",
                    "input",
                    "files",
                    "controls",
                    "parameters",
                    "cached_rows",
                    "nodes",
                )
            )
            for row in denied
        ),
        "cache survived denial",
    )
    for state in ("paused", "failed"):
        require(
            any(
                row["state"] == state
                and row["stale"]
                and not row["controls"]
                and not row["files"]
                for row in ui
            ),
            "unsafe stale state",
        )
    return len(frames)


def window(root, cell):
    transport, language, scenario = cell
    label = "-".join(cell)
    path = root / label
    meta = json.loads((root / (label + ".json")).read_bytes())
    require(
        meta["name"] == label and meta["files"] == inventory(path),
        "window changed or missing",
    )
    checks = meta["checks"]
    events = list(path.glob("*/events.jsonl"))
    count = (
        4
        if scenario == "terminal"
        else 0
        if scenario == "replay"
        else 2
        if scenario in ("initial", "delta", "expiry")
        else 1
    )
    require(len(events) == count, "reader count")
    evidence = [
        inspect_reader(f.parent, scenario == "expiry" and f.parent.name == language)
        for f in events
    ]
    total = sum(item[0] for item in evidence)
    frames = 0
    if scenario == "terminal":
        frames = inspect_terminal(path / "terminal")
        require(
            total == checks["installs"] + checks["healthy"] + 1
            and frames == checks["frames"],
            "wrong reader totals",
        )
    if scenario == "disconnect":
        verify_retries(json.loads((path / "link.json").read_bytes()))
        require(total == 3 and checks["reconnects"] == 4, "disconnect continuity")
    if scenario in ("private", "corrupt", "unknown_version"):
        require(not total, "untrusted read")
    if scenario == "restart":
        require(total == 2 and checks["reason"] == "session_changed", "owner switch")
    times = [
        checks.get(f, 0)
        for f in (
            "first_ms",
            "folded_ms",
            "selected_ms",
            "cancel_ms",
            "expired_ms",
            "rebuild_ms",
        )
    ]
    require(
        all(type(t) in (int, float) and 0 <= t <= 5000 for t in times)
        and max(times[:3]) <= 2000,
        "fault deadline",
    )
    audit = sum(len(lines(f)) for f in path.rglob("audit.jsonl"))
    require(audit, "empty audit")
    return [
        transport,
        language,
        scenario,
        count,
        total,
        frames,
        audit,
        round(max((e[1] for e in evidence), default=0) / 1e6, 3),
        *(round(t, 3) if t else "" for t in times),
    ]


def export(root, stream):
    rows = [window(root, cell) for cell in plan()]
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(
        "transport reader scenario processes views frames audit_records max_close_ms first_ms folded_ms selected_ms cancel_ms expired_ms rebuild_ms".split()
    )
    writer.writerows(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x") as stream:
        export(args.runs_dir, stream)


if __name__ == "__main__":
    main()
