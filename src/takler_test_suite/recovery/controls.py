"""Recompute the S4 control batch. Only the aggregate rows may be shared."""

import argparse
import hashlib
import json
from pathlib import Path
import tomllib

from ..harness.catalog import load_catalog
from ..harness.jobs import peak
from ..harness.runtime import require
from ..paths import ASSETS, ROOT
from .baseline import verify
from .inputs import MATRIX, EVENTS, POSITIONS

BUDGET = ASSETS / "recovery/budget.toml"
RULES = tomllib.loads(BUDGET.read_text())
CASES = RULES["legacy"]
SELECTION = ROOT / "selections/s4-recovery.toml"


def frozen():
    choices = tomllib.loads(SELECTION.read_text())
    require(choices["groups"][0]["cases"] == list(CASES), "Control case drift")
    require(
        tuple(RULES["events"]) == EVENTS and tuple(RULES["barriers"]) == POSITIONS,
        "Barrier drift",
    )
    catalog = load_catalog(ROOT / "catalog.toml")
    paths = [
        BUDGET,
        MATRIX,
        SELECTION,
        ASSETS / "controlled.takler",
        ASSETS / "monitoring.toml",
        ASSETS / "recovery/s4.json",
        ASSETS / "recovery/worker.py",
        ROOT / "uv.lock",
    ]
    paths.extend(catalog[name].entry for name in CASES)
    for folder in ("harness", "recovery"):
        paths.extend(sorted((ROOT / "src/takler_test_suite" / folder).glob("*.py")))
    return {
        str(p.relative_to(ROOT)): hashlib.sha256(p.read_bytes()).hexdigest()
        for p in paths
    }


def read(path, name):
    return json.loads((path / (name + ".json")).read_bytes())


def check_service(path, report, codes, release):
    starts, ends = report["server_history"], report["cleanup_history"]
    require(len(starts) == len(ends) == len(codes), "Incomplete service history")
    for i, (start, end, code) in enumerate(zip(starts, ends, codes, strict=True), 1):
        life = read(path, f"service-{i}-lifecycle")
        require(
            life["passed"]
            and life["cleanup_verified"]
            and life["port_free"]
            and start["pid"] == end["pid"] == life["pid"]
            and start["ports"] == life["ports"]
            and end["returncode"] == life["returncode"] == code
            and end["cleanup_verified"]
            and not end["forced"],
            "Service exit or cleanup differs",
        )
        if code == 1:
            require(
                life["expected_refusal"] and not life["ready"],
                "Missing startup refusal",
            )
        else:
            require(
                life["ready"]
                and life["native_sha256"] == release["files"]["native"]["sha256"],
                "Wrong native process image",
            )
        require(
            Path(life["program"]).parent == Path(release["python"]).parent,
            "Wrong service entry",
        )


def concurrency(journal, jobs, capacity):
    intervals = journal["intervals"]
    require(
        not journal["observer_error"]
        and len(intervals) == jobs
        and all(
            r.get("identity_verified")
            and r.get("pidfd_exit")
            and r["start_floor_ns"]
            <= r["bound_start_ns"]
            <= r["first_seen_ns"]
            < r["last_alive_ns"]
            <= r["bound_exit_ns"]
            <= r["exit_upper_ns"]
            and r["bound_exit_ns"] <= r["pidfd_exit"]["boot_ns"]
            for r in intervals.values()
        ),
        "No independent execution identity or exit",
    )
    lower = peak(intervals, "first_seen_ns", "last_alive_ns")
    old = peak(intervals, "start_floor_ns", "exit_upper_ns")
    current = peak(intervals, "bound_start_ns", "bound_exit_ns")
    require(lower <= current <= old, "Inconsistent process bounds")
    if capacity:
        require(lower == current == capacity, "Unproven concurrency")
    return dict(
        lower=lower,
        polling_upper=old,
        kernel_upper=current,
        old_peak_pass=(old == lower == capacity) if capacity else None,
        clock_changes=journal["clock_changes"],
        utc_timing="inconclusive"
        if journal["clock_changes"] or not journal["clocks"]
        else "sampled",
    )


def check_backup(path, *, approved):
    """Check the generation actually rotated into the backup, including its timestamp."""
    first = read(path, "first.checkpoint")
    second = read(path, "second.checkpoint")
    generation = "approved" if approved else "first"
    previous = read(path, "approved.checkpoint") if approved else first
    if approved:
        decision = read(path, "recovery-approval")
        require(
            decision["verified"] is True
            and decision["phase"] == "approved"
            and decision["snapshot"] == previous["sha256"] != first["sha256"],
            "Approval did not publish the previous generation",
        )
    backup = read(path, "first-backup.checkpoint")
    original = (path / "private-first-backup.check").read_bytes()
    chosen = read(path, "recovered-3.status")["restore_summary"]
    checks = read(path, "report")["checks"]
    require(
        chosen["source"] == "backup"
        and chosen["fallback"] is True
        and original == (path / f"private-{generation}.check").read_bytes()
        and hashlib.sha256(original).hexdigest()
        == backup["sha256"]
        == previous["sha256"]
        != second["sha256"]
        and checks["backup_saved_at"]
        == chosen["saved_at"]
        == backup["saved_at"]
        == previous["saved_at"]
        == json.loads(original)["saved_at"]
        and checks["primary_saved_at"] == second["saved_at"],
        "Backup generation or reported save time differs",
    )


def facts(path, case):
    if case == "RCV-002":
        check_backup(path, approved=False)
    elif case == "RCV-003":
        crash = read(path, "crash-timeline")
        require(
            len(crash["lost_changes"]) == 2
            and not crash["state_repaired_from_logs"]
            and crash["observed_publication_to_kill_request_s"] > 0,
            "Missing crash window",
        )
    elif case == "RCV-004":
        before = read(path, "combined-write-failure.status")
        rejected = read(path, "combined-resume-rejected")
        after = read(path, "combined-resume-side-effect.status")
        require(
            set(before["halt_causes"]) == {"checkpoint_failure", "manual"}
            and rejected["exit_code"] == 1
            and json.loads(rejected["stdout"])["flag"] == 33
            and after["halt_causes"] == ["checkpoint_failure"]
            and read(path, "failure-cleared-manual-remains.status")["halt_causes"]
            == ["manual"],
            "Changed legacy resume side effect",
        )
    elif case == "EXE-002":
        require(
            len((path / "data/submit-calls.jsonl").read_text().splitlines()) == 1,
            "Duplicate uncertain submission",
        )
    elif case == "RCV-001":
        require(
            read(path, "still-halted.status")["halt_causes"] == ["recovery"],
            "Lost paused recovery",
        )


def review(root, release):
    verify(release)
    require(
        read(root, "selection") == tomllib.loads(SELECTION.read_text()),
        "Changed selection",
    )
    summary = read(root, "summary")
    require(
        len(summary["results"]) == len(CASES)
        and {r["case_id"] for r in summary["results"]} == CASES.keys(),
        "Missing control",
    )
    rows = []
    for row in summary["results"]:
        case = row["case_id"]
        jobs, capacity, *codes = CASES[case]
        path = root / "python-grpc" / row["run_id"]
        report = read(path, "report")
        require(
            row["argv"][0] == release["python"]
            and row["group"] == "python-grpc"
            and report["run_id"] == path.name
            and report["case_id"] == case
            and report["result"] == row["result"] == "passed"
            and row["exit_code"] == 0,
            f"{case}: incomplete control",
        )
        check_service(path, report, codes, release)
        checks = concurrency(read(path, "process-intervals"), jobs, capacity)
        facts(path, case)
        rows.append(
            dict(
                case=case,
                run=path.name,
                services=len(codes),
                jobs=jobs,
                result=report["result"],
                **checks,
            )
        )
    return dict(inputs=frozen(), release=release["release"], rows=rows)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("batch", type=Path)
    parser.add_argument("release", type=Path)
    options = parser.parse_args()
    print(
        json.dumps(
            review(options.batch, json.loads(options.release.read_bytes())), indent=2
        )
    )
