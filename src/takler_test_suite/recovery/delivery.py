"""Recompute polling and process-exit bounds from two separate WSL batches."""

import argparse
import csv
import json
import os
import sys
from pathlib import Path
from itertools import pairwise
import tomllib

from ..harness.handoff import classify, clock_changes
from ..harness.pairing import installed_release
from ..harness.runtime import require
from ..harness.monitoring.qualification import digest
from ..paths import ROOT
from .controls import CASES, check_backup, check_service, concurrency, read

PRECHECK = "s5-delivery-precheck"
DELIVERY = "wsl-delivery"
OTHER_JOBS = {
    "CTL-001": (3, 2),
    "CTL-002": (3, 2),
    "CTL-003": (3, 2),
    "DEP-002": (2, 2),
    "DEP-003": (4, 4),
    "QRY-002": (2, 1),
    "QRY-003": (1, 1),
    "QRY-004": (4, 3),
    "QRY-005": (2, 1),
    "RES-001": (4, 2),
    "RES-002": (5, 2),
    "SEC-004": (3, 2),
}
SERIAL = {
    "TIM-001": ["timed.upstream", "timed.gated"],
    "TIM-002": ["repeated.daily.work"] * 3,
    "RCV-004": [
        "saving.baseline",
        "saving.inflight",
        "saving.downstream",
        "manual_gate.work",
    ],
}


def edges(case, events):
    """Enumerate the declared predecessor relationships, including the fork."""
    roles = [k.rsplit(".", 1)[0] for k in events]
    if case in SERIAL:
        require(roles == SERIAL[case], "Wrong process order")
        return list(pairwise(events))
    if case not in {"EXE-003", "DEP-001"}:
        return []
    named = dict(zip(roles, events, strict=True))
    require(len(named) == len(events), "Repeated fork task")
    result = []
    for flow in ["chain"] if case == "DEP-001" else ["workflow_ok", "workflow_fail"]:
        left, right = (named[flow + "." + role] for role in ("left", "right"))
        require(classify(events[left], events[right]) == "overlap", "No observed fork")
        for name in (left, right):
            result.append((named[flow + ".prepare"], name))
            if flow != "workflow_fail":
                result.append(
                    (name, named[flow + (".join" if case == "DEP-001" else ".merge")])
                )
    if case == "EXE-003":
        result.append((named["workflow_ok.merge"], named["workflow_fail.prepare"]))
    return result


def intervals(folder, case, journal, count, capacity):
    samples = journal["clocks"]
    ticks = journal["ticks_per_second"]
    require(
        journal["clock"] == "CLOCK_BOOTTIME"
        and ticks > 0
        and len(samples) > 1
        and all(
            a["boot_ns"] < b["boot_ns"] and a["monotonic_ns"] < b["monotonic_ns"]
            for a, b in pairwise(samples)
        )
        and clock_changes(samples, step_ns=10_000_000, gap_ns=500_000_000)
        == journal["clock_changes"],
        "Unverified clock changes",
    )
    result = concurrency(journal, count, capacity)
    result.update(
        samples=len(samples),
        max_step_ns=max(
            abs((b["utc_ns"] - a["utc_ns"]) - (b["monotonic_ns"] - a["monotonic_ns"]))
            for a, b in pairwise(samples)
        ),
    )
    if capacity:
        require(
            journal["peaks"]
            == dict(
                observed=result["lower"],
                legacy_upper=result["polling_upper"],
                kernel_upper=result["kernel_upper"],
                capacity=capacity,
            ),
            "Changed peak result",
        )
    records = dict(
        sorted(journal["intervals"].items(), key=lambda p: p[1]["first_seen_ns"])
    )
    require(
        len({(r["pid"], r["start_ticks"]) for r in records.values()}) == count,
        "Reused job process",
    )
    for key, item in records.items():
        # A polling sample can tighten the exit. A scan after a prior pidfd
        # event can tighten birth only for a PID absent in that scan.
        prior = records.get(item.get("absent_after"))
        start = item["start_floor_ns"]
        bound = item["bound_start_ns"]
        require(
            start == item["start_ticks"] * 1_000_000_000 // ticks
            and (
                bound == start
                or (prior is not None and prior["pidfd_exit"]["boot_ns"] <= bound)
            )
            and item["bound_exit_ns"]
            == min(item["exit_upper_ns"], item["pidfd_exit"]["boot_ns"]),
            "Inconsistent process boundary",
        )
        script = folder / item["script"]
        require(
            script.is_file()
            and script.resolve().is_relative_to(folder.resolve())
            and script.name.endswith(
                tuple(
                    ".job" + key.rsplit(".", 1)[1] + suffix
                    for suffix in ("", ".submit")
                )
            )
            and int((folder / "data" / (key + ".pid")).read_text()) == item["pid"],
            "Wrong script or process identity",
        )
    pairs = []
    for older, newer in edges(case, records):
        a, b = records[older], records[newer]
        relation = classify(a, b)
        require(relation == "separated", "Unproved handoff")
        pairs.append(
            dict(
                prior=older.rsplit(".", 1)[0],
                following=newer.rsplit(".", 1)[0],
                polling_gap_ns=b["start_floor_ns"] - a["exit_upper_ns"],
                kernel_gap_ns=b["bound_start_ns"] - a["bound_exit_ns"],
                order=relation,
            )
        )
    return result, pairs


def selection(root, name, *, original_parent=None):
    # Only the recorded argv may point to the previous storage location.
    recorded = root
    if original_parent is not None:
        require(
            original_parent.is_absolute() and ".." not in original_parent.parts,
            "Expected an absolute original batch parent",
        )
        recorded = original_parent / root.name
    expected = tomllib.loads((ROOT / "selections" / (name + ".toml")).read_text())
    groups = expected["groups"]
    plan = [
        dict(
            group=g["name"],
            profile=g["profile"],
            case_id=case,
            **{k: g[k] for k in ("client", "transport") if k in g},
        )
        for g in groups
        for case in g["cases"]
    ]
    counts = [len(g["cases"]) for g in groups]
    require(
        counts == ([5, 2] if name == PRECHECK else [5, 32, 9])
        and read(root, "selection") == expected
        and read(root, "plan") == plan,
        "Changed selection or execution plan",
    )
    summary = read(root, "summary")
    rows = summary["results"]
    by_id = {(r["group"], r["case_id"]): r for r in rows}
    require(
        len(plan) == len(by_id) == len(rows) == summary["expected_runs"]
        and summary["selection"] == expected["name"]
        and summary["result"] in {"passed", "failed"}
        and summary["passed_runs"]
        == sum(r["result"] == "passed" and r["exit_code"] == 0 for r in rows)
        and (summary["result"] == "passed") == (summary["passed_runs"] == len(plan)),
        "Incorrect selection result",
    )
    ordered = []
    for a in plan:
        row = by_id[a["group"], a["case_id"]]
        require(all(row[k] == v for k, v in a.items()), "Wrong pairing")
        require(isinstance(row.get("run_id"), str) and row["run_id"], "Missing run ID")
        path = root / a["group"] / row["run_id"]
        args = [
            "-B",
            str(ROOT / "run.py"),
            "--runs-dir",
            str(recorded / a["group"]),
            "run",
            a["case_id"],
            "--profile",
            a["profile"],
        ]
        for key in ("client", "transport"):
            if key in a:
                args.extend(("--" + key, a[key]))
        require(
            path.parent == root / a["group"]
            and path.resolve() == path
            and path.name.startswith(a["case_id"].lower() + "-")
            and row["argv"][1:] == args,
            "Wrong run directory",
        )
        ordered.append((path, row))
    require(
        {
            p.resolve()
            for g in groups
            for p in (root / g["name"]).iterdir()
            if p.is_dir()
        }
        == {p for p, r in ordered},
        "Unexpected or missing run",
    )
    return ordered


def lifetimes(path, report, release, codes):
    check_service(path, report, codes, release)
    spans = []
    for index in range(1, len(codes) + 1):
        life = read(path, f"service-{index}-lifecycle")
        start, end = life["start"]["boot_ns"], life["exit"]["boot_ns"]
        require(
            life["process_gone"]
            and end > start
            and (not spans or spans[-1][1] < start),
            "Overlapping service generations",
        )
        spans.append((start, end))
    peers = report.get("peer_cleanup", {})
    require(
        set(peers) == ({"peer"} if report["case_id"] == "BAS-003" else set()),
        "Missing peer",
    )
    for name, entry in peers.items():
        life = read(path / name, "service-1-lifecycle")
        require(
            life["passed"]
            and life["process_gone"]
            and life["cleanup_verified"]
            and life["port_free"]
            and not life["forced"]
            and life["start"]["boot_ns"] < life["exit"]["boot_ns"]
            and Path(life["program"]).parent == Path(release["python"]).parent
            and life["pid"] == entry["pid"]
            and entry["cleanup_verified"]
            and life["returncode"] == entry["returncode"] == 0
            and life["native_sha256"] == release["files"]["native"]["sha256"],
            "Incomplete peer cleanup",
        )
        spans.append((life["start"]["boot_ns"], life["exit"]["boot_ns"]))
    return spans


def audit(precheck, delivery, release, *, original_parent=None):
    all_runs, transitions = [], []
    seen = set()
    end = 0
    for name, root in ((PRECHECK, precheck), (DELIVERY, delivery)):
        for folder, row in selection(
            root.resolve(), name, original_parent=original_parent
        ):
            run = folder.name
            case = row["case_id"]
            report = read(folder, "report")
            require(
                run not in seen
                and report["run_id"] == run
                and report["case_id"] == case
                and report["profile"] == row["profile"]
                and report["result"] == row["result"]
                and row["argv"][0] == release["python"]
                and (row["exit_code"] == 0) == (row["result"] == "passed"),
                "Changed original run",
            )
            seen.add(run)
            point = dict(batch=name, group=row["group"], case=case, run=run)
            data = dict(
                point,
                services=0,
                jobs=0,
                exit=row["exit_code"],
                verdict=row["result"],
                legacy=row["result"],
            )
            if row["profile"] == "local":
                require(
                    all(report[k] == row[k] for k in ("client", "transport")),
                    "Client mismatch",
                )
                count, capacity, *codes = CASES.get(
                    case, (*OTHER_JOBS.get(case, (0, 0)), 0)
                )
                spans = lifetimes(folder, report, release, codes)
                if case == "RCV-002" and report["result"] == "passed":
                    check_backup(folder, approved=True)
                require(end < min(a for a, b in spans), "Overlapping runs")
                end = max(b for a, b in spans)
                data.update(services=len(spans), jobs=count)
                journal = folder / "process-intervals.json"
                require(bool(count) == journal.is_file(), "Unexpected job evidence")
                if count:
                    values, pairs = intervals(
                        folder, case, read(folder, "process-intervals"), count, capacity
                    )
                    flags = values.pop("clock_changes")
                    data.update(
                        values,
                        clock_flags=" ".join(sorted(set(flags))),
                        capacity=capacity or "",
                    )
                    if values["old_peak_pass"] is False:
                        data["legacy"] = "failed"
                    transitions.extend(dict(point, **pair) for pair in pairs)
            all_runs.append(data)
    for name in (PRECHECK, DELIVERY):
        require(
            sum(p["batch"] == name for p in transitions) == 28,
            "Incomplete handoff table",
        )
    return all_runs, transitions


def candidate():
    """Pin the installed programs and Python sources used by reproduce.py."""
    import takler
    import takflow
    from takler_core_native import takler_core_native as native

    from ..replay.environment import source_digest

    python = Path(sys.executable).absolute()
    programs = dict(
        python=python,
        server=python.with_name("takler-server"),
        client=python.with_name("takler-client-py"),
        go=Path(os.environ["SCENARIO_GO_CLIENT"]),
        probe=Path(os.environ["SCENARIO_GO_PROBE"]),
        orvix=Path(os.environ["SCENARIO_ORVIX_BIN"]),
    )
    require(
        installed_release().recovery
        and all(p.is_absolute() and os.access(p, os.X_OK) for p in programs.values()),
        "Missing paired program",
    )
    paths = dict(
        programs,
        native=Path(native.__file__),
        precheck=ROOT / "selections" / (PRECHECK + ".toml"),
        delivery=ROOT / "selections" / (DELIVERY + ".toml"),
        runner=ROOT / "reproduce.py",
        entry=ROOT / "run.py",
        catalog=ROOT / "catalog.toml",
        lock=ROOT / "uv.lock",
    )
    return dict(
        python=str(python),
        files={k: dict(path=str(v), sha256=digest(v)) for k, v in paths.items()},
        sources=dict(
            service=source_digest(Path(takler.__file__).parent),
            takflow=source_digest(Path(takflow.__file__).parent),
            suite=source_digest(ROOT / "src"),
            cases=source_digest(ROOT / "cases"),
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    freeze = commands.add_parser("freeze")
    freeze.add_argument("release", type=Path)
    review = commands.add_parser("review")
    review.add_argument("precheck", type=Path)
    review.add_argument("delivery", type=Path)
    review.add_argument("release", type=Path)
    review.add_argument("output", type=Path)
    review.add_argument(
        "--original-parent",
        type=Path,
        help="Original absolute parent of both batches when reviewing moved archives",
    )
    args = parser.parse_args()
    os.umask(0o077)
    if args.command == "freeze":
        release = candidate()
        with args.release.open("x") as f:
            print(json.dumps(release, indent=2, sort_keys=True), file=f)
        return 0
    release = json.loads(args.release.read_bytes())
    require(release == candidate(), "Changed release or selection")
    runs, pairs = audit(
        args.precheck, args.delivery, release, original_parent=args.original_parent
    )
    args.output.mkdir()
    for key, rows in (("runs", runs), ("handoffs", pairs)):
        with (args.output / (key + ".csv")).open("x", newline="") as f:
            writer = csv.DictWriter(
                f,
                fieldnames=list(dict.fromkeys(k for row in rows for k in row)),
                lineterminator="\n",
            )
            writer.writeheader()
            writer.writerows(rows)
    for name in (PRECHECK, DELIVERY):
        group = [r for r in runs if r["batch"] == name]
        print(
            name,
            len(group),
            "passed",
            sum(r["verdict"] == "passed" for r in group),
            "legacy",
            sum(r["legacy"] == "passed" for r in group),
        )
    return int(any(r["verdict"] != "passed" or r["legacy"] != "passed" for r in runs))


if __name__ == "__main__":
    raise SystemExit(main())
