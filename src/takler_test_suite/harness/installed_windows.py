"""Recheck the complete installed CAP-005 and CAP-006 campaigns offline."""

import argparse
from dataclasses import asdict
import json
from pathlib import Path

from ..recovery.capacity import review
from ..replay import baseline, report
from ..replay.checkpoint import overlaps
from ..replay.clock import CLOCK_NAME
from ..replay.driver import operations, read_operations
from ..replay.export import collected
from ..replay.ledger import Ledger
from ..replay.probe import check_probe
from ..replay.samples import load
from ..replay.window import interference
from ..schedule import batch, export
from .capacity_release import CapacityRelease, read
from .monitoring.evidence import require


def operation_ledger(raw, steps):
    ledger = Ledger(steps, raw["zero"])
    require(
        not raw["retries"] and len(steps) == len(ledger.rows),
        "Unexpected retries or duplicate operations",
    )
    for step, actual in zip(steps, raw["operations"], strict=True):
        require(
            all(actual[key] == value for key, value in asdict(step).items())
            and actual["channel"] == ledger.rows[step.id]["channel"]
            and actual["due"] == ledger.zero + step.offset
            and actual["outcome"] == "ok"
            and actual["receipt"]["flag"] == 0
            and actual["due"] <= actual["sent"] <= actual["finished"],
            "Changed operation, outcome or receipt",
        )
        ledger.rows[step.id] = actual
    require(ledger.summary() == raw["summary"], "Channel latency changed")
    return ledger


def replay_window(path, item, machine, plan, release, seen):
    window, variant = item["window"], item["variant"]
    env = read(path / "environment.json")
    peer = release.processes(path, "replay.peer", seen)
    ready = read(path / "preparation.json")["service"]
    require(
        env["environment"] == machine
        and not env["fault"]
        and ready["logging_backend"] == machine["logging_backend"]
        and ready["pid"] == peer
        and ready["nodes"] == 112642,
        "Wrong replay peer or load",
    )
    steps = operations(plan) + read_operations(plan) + interference(window, variant)
    ledger = operation_ledger(read(path / "operations.json"), steps)
    doc = read(path / "reconciliation.json")
    require(
        doc["summary"] == ledger.summary()
        and doc["timing"]["clock"] == CLOCK_NAME
        and doc["timing"]["planned_s"] == 60
        and doc["timing"]["drain_s"] <= 30
        and doc["observation"] == "complete"
        and not doc["differences"],
        "Inconsistent replay timing or result",
    )
    pings = 0
    if window == "post-flash":
        ping = read(path / "ping.json")
        require(
            peer != ping["pid"] == read(path / "ping-cleanup.json")["pid"]
            and check_probe(ping, ledger.zero, 60) == doc["ping"],
            "Wrong independent Ping",
        )
        pings = len(ping["operations"])
    if variant == "checkpoint":
        save = doc["checkpoint"]
        row = ledger.rows["checkpoint"]
        require(
            save["precision"] == "observed"
            and save["flag"] == 0
            and row["sent"]
            <= save["start"]
            <= save["pinned"]
            <= save["prepared"]
            <= save["published"]
            <= save["end"]
            <= row["finished"]
            and save["groups"] == overlaps(ledger.rows.values(), save)
            and save["groups"]["overlap"]["ids"],
            "Incomplete checkpoint intersection",
        )
    return len(steps), pings


def result(rows, warmups, formal, fields):
    require(
        len(rows) == warmups + formal
        and len({r["run"] for r in rows}) == len(rows)
        and all(
            r["run"] and type(r["round"]) is int and r["warmup"] is (r["round"] == 0)
            for r in rows
        ),
        "Mixed phases, reused runs or incomplete matrix",
    )
    totals = {}
    for group, count in (("warmup", warmups), ("formal", formal)):
        batch_rows = [r for r in rows if r["warmup"] is (group == "warmup")]
        require(len(batch_rows) == count, "Wrong number of trials")
        totals[group] = dict(
            trials=count,
            passed=sum(r["passed"] for r in batch_rows),
            **{k: sum(r[k] for r in batch_rows) for k in fields},
        )
    return dict(totals=totals, rows=rows)


def replay(root, release, seen):
    inputs, _, plans = load()
    groups = [
        (root / f"full-{prefix}{level.lower()}", level, backend)
        for prefix, backend in (("", "StdlibBackend"), ("loguru-", "LoguruBackend"))
        for level in ("INFO", "WARNING")
    ]
    checked = list(collected([path for path, _, _ in groups]))
    rows = []
    for directory, level, backend in groups:
        manifest = read(directory / "plan.json")
        machine = manifest["environment"]
        release.check(machine)
        loguru = backend == "LoguruBackend"
        trials = baseline.trials(level, "eps-force" if loguru else None)
        require(
            manifest["trials"] == trials
            and manifest["inputs"] == inputs
            and machine["logging_backend"]["name"] == backend
            and bool(machine["logging_backend"]["loguru"]) == loguru,
            "Wrong replay inputs, window order or backend",
        )
        actual = []
        for i, item in enumerate(trials):
            expected = checked[len(rows)]
            group = directory / f"{i:02d}-{item['window']}-{item['variant']}"
            (path,) = group.glob("cap-005-*")
            require(path.name == expected["run"], "Changed replay run")
            row = dict(report.summary(path), round=item["round"], warmup=item["warmup"])
            require(
                row == expected
                and row["result"] == "passed"
                and all(row["cleanup"].values()),
                "Unverified replay or cleanup",
            )
            actual.append(row)
            count, pings = replay_window(
                path, item, machine, plans[item["window"]], release, seen
            )
            rows.append(
                dict(
                    **item,
                    run=path.name,
                    backend=backend,
                    operations=count,
                    pings=pings,
                    saves=int(item["variant"] == "checkpoint"),
                    passed=row["performance"]["status"] == "met",
                )
            )
        require(
            read(directory / "summary.json")
            == dict(report.compare(actual), planned=len(trials), complete=True),
            "Changed replay summary or pairs",
        )
    return result(rows, 16, 48, ("operations", "pings", "saves"))


def schedule(root, pairs, release, seen):
    machine = read(root / "batch.json")["environment"]
    release.check(machine)
    totals, tables = export.tables(root)
    trials = tables["trials"]
    require(
        totals["scope"] == "matrix"
        and totals["complete"]
        and read(root / "summary.json") == batch.verdict(trials, batch.trials()),
        "Incomplete schedule matrix or changed verdict",
    )
    rows = []
    for i, trial in enumerate(trials):
        directory = batch.group(root, i, trial)
        require(
            trial["evidence"] == "pass"
            and trial["cleanup"]
            and read(directory / "exit.json")["code"] == 0,
            "Unverified assignment, service exit or cleanup",
        )
        path = directory / trial["run"]
        peer = release.processes(path, "schedule.peer", seen)
        require(peer == read(path / "ready.json")["pid"], "Wrong schedule peer")
        rows.append(
            dict(
                **{
                    k: trial[k]
                    for k in (
                        "run",
                        "round",
                        "warmup",
                        "window",
                        "authorized",
                        "received",
                        "reports",
                    )
                },
                passed=trial["result"] == "pass",
            )
        )
    holders = list(review(root, pairs))
    require(len(holders) == 4 * 3 * 17, "Incomplete fault recovery evidence")
    return result(rows, 16, 48, ("authorized", "received", "reports"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", type=Path, required=True)
    parser.add_argument("--checksum", required=True)
    parser.add_argument("--suite", required=True)
    parser.add_argument("--lock", required=True)
    parser.add_argument("--replay", type=Path, required=True)
    parser.add_argument("--schedule", type=Path, required=True)
    parser.add_argument("--pairs", type=Path, required=True)
    args = parser.parse_args()
    release = CapacityRelease.load(args.manifest, args.checksum, args.suite, args.lock)
    seen = set()
    data = {
        "CAP-005": replay(args.replay, release, seen),
        "CAP-006": schedule(args.schedule, args.pairs, release, seen),
    }
    passed = all(row["passed"] for case in data.values() for row in case["rows"])
    print(
        json.dumps(
            dict(
                release=asdict(release), groups=data, processes=len(seen), passed=passed
            ),
            indent=2,
        )
    )
    return int(not passed)


if __name__ == "__main__":
    raise SystemExit(main())
