"""Recompute the authorization, child, process and external receipt ledgers."""

from collections import Counter
from hashlib import blake2s
from pathlib import Path

import yaml

from ..harness.forecast import STEPS
from ..harness.runtime import require
from .inputs import digest
from .receipts import read

CHILD = {"init", "event", "meter", "complete", "abort"}
ATTEMPT = {
    "authorized",
    "enqueued",
    "submitted",
    "spawned",
    "exited",
    "init",
    "complete",
    "abort",
}


def tag(value):
    # ScheduleTiming stores a one-way label in place of every identity.
    return blake2s(value.encode(), digest_size=16).hexdigest()


def check_schedule(trace, receipts, row):
    commands = trace["commands"]
    require(
        trace["clock"] == "CLOCK_BOOTTIME"
        and not trace["dropped"]
        and trace["checkpoint"],
        "Incomplete scheduler trace or shutdown checkpoint",
    )
    require(
        all(
            c["transport"] == row["child_transport"]
            and (c["flag"] is None if c["command"] == "ping" else c["flag"] == 0)
            for c in commands
        ),
        "Wrong transport or unsuccessful command",
    )
    require(
        [c["command"] for c in commands if c["command"] not in CHILD | {"ping"}]
        == ["load", "begin"],
        "Unexpected manual mutation",
    )
    require(
        commands[-1]["command"] == "ping" and commands[-1]["readers"] == 0,
        "Reader remained registered at final Ping",
    )
    starts = {}
    finishes = {}
    total = 0
    events = [s for s in trace["samples"] if s["kind"] in ATTEMPT]
    require(len(events) == 7 * len(receipts), "Extra or missing attempt transitions")
    slots = [s for s in trace["samples"] if s["kind"] == "slot_free"]
    limits = [s for s in trace["samples"] if s["kind"] == "limit_free"]
    require(
        Counter(s["node"] for s in slots)
        == Counter(tag(STEPS[k]["path"]) for k in receipts)
        and slots[-1]["value"] == 0
        # A commit that changes a branch and its limit owner notifies "/".
        and [s["node"] for s in limits] == [tag("/")] * 2,
        "Unbalanced submission slots or worker tokens",
    )
    for name, item in receipts.items():
        path = STEPS[name]["path"]
        node = tag(path)
        attempt = tag(item["attempt"])
        generation = tag(item["generation"])
        sequence = [s for s in events if s["node"] == node]
        terminal = (
            "abort"
            if name == "right" and row["scenario"] == "right_exit_7"
            else "complete"
        )
        expected = [
            "authorized",
            "enqueued",
            "submitted",
            "spawned",
            "exited",
            "init",
            terminal,
        ]
        require(
            Counter(s["kind"] for s in sequence) == Counter(expected)
            and all(
                (s["attempt"], s["generation"]) == (attempt, generation)
                for s in sequence
            ),
            "Authorization or attempt identity differs",
        )
        marks = {s["kind"]: s["ns"] for s in sequence}
        require(
            marks["authorized"]
            < marks["enqueued"]
            <= marks["submitted"]
            <= marks["spawned"]
            < marks["init"]
            < marks[terminal]
            and marks["spawned"] < marks["exited"]
            and next(s for s in sequence if s["kind"] == "authorized")["value"] == 1,
            "Invalid job lifecycle",
        )
        starts[name] = marks["authorized"]
        finishes[name] = marks[terminal]
        reports = [c for c in commands if c.get("node") == node]
        expected = [
            "init",
            *(["event", "meter", "meter"] if name == "prepare" else []),
            terminal,
        ]
        require(
            [c["command"] for c in reports] == expected
            and all(c["attempt"] == attempt for c in reports),
            "Duplicate, missing or misbound child reports",
        )
        for c in (reports[0], reports[-1]):
            require(
                c["arrived_ns"] <= marks[c["command"]] <= c["returned_ns"],
                "Child state changed outside the actual request",
            )
        if STEPS[name]["tokens"]:
            require(
                sum(
                    reports[-1]["arrived_ns"] <= s["ns"] <= reports[-1]["returned_ns"]
                    for s in limits
                )
                == 1,
                "Missing release on branch exit",
            )
        total += len(reports)
    require(
        total == sum(c["command"] in CHILD for c in commands), "Foreign child report"
    )
    for name in starts:
        require(
            all(finishes[dep] < starts[name] for dep in STEPS[name]["requires"]),
            "Downstream task authorized before predecessor completion",
        )
    return starts, finishes, total


def check_cleanup(report, trace, intervals, exits):
    cleanup = report["cleanup"]
    require(
        cleanup["pid"] == trace["pid"] == report["server"]["pid"]
        and cleanup["returncode"] == 0
        and not cleanup["forced"]
        and cleanup["exit_expected"]
        and cleanup["port_free"]
        and cleanup["owned_listener_closed"]
        and report.get("descendants_collected") is True
        and not report.get("cleanup_error"),
        "Service or port cleanup failed",
    )
    require(intervals.keys() == exits.keys(), "Kernel exit ledger is incomplete")
    for key, item in intervals.items():
        exit = exits[key]
        require(
            (exit["pid"], exit["start_ticks"]) == (item["pid"], item["start_ticks"])
            and item["start_floor_ns"]
            <= item["first_seen_ns"]
            < item["last_alive_ns"]
            <= item["exit_upper_ns"]
            <= exit["reaped_ns"],
            "Process identity, observation or reap differs",
        )


def _check_files(root, item, name, terminal, child):
    path = item["path"]
    attempt = item["attempt"]
    job = Path(f"{root}/jobs{path}.job{attempt}")
    sidecar = Path(f"{job}.info.yaml")
    output = Path(f"{root}/jobs{path}.{attempt}")
    require(
        sidecar == root / item["sidecar"]
        and digest(sidecar) == item["sidecar_sha256"]
        and job.stat().st_size == item["script_bytes"]
        and digest(job) == item["script_sha256"]
        and digest(Path(f"{job}.submit")) == item["generated_sha256"]
        and Path(f"{job}.submit").is_file()
        and Path(f"{job}.submit.log").is_file()
        and item["child_sha256"] == child["sha256"],
        "Changed job or receipt",
    )
    info = yaml.safe_load(sidecar.read_bytes())
    require(
        info["scheduler"] == "local"
        and str(info["job_id"]) == str(item["pid"])
        and info["script_source"] == str(job)
        and info["script_generated"] == f"{job}.submit",
        "Local receipt is for another job",
    )
    for field in ("running", "terminal"):
        state = item[field]
        require(
            state["scheduler"] == "local"
            and str(state["job_id"]) == str(item["pid"])
            and (
                state["terminal"]
                if field == "terminal"
                else state["state"] == "RUNNING" and not state["terminal"]
            ),
            "External observations disagree",
        )
    lines = output.read_text().splitlines()
    marker = f"SCN05_FAIL {path} exit=7" if terminal else f"SCN05_OK {path} {attempt}"
    require(
        lines.count(marker) == 1
        and lines.count("received: success") == (5 if name == "prepare" else 2),
        "Missing or duplicate child acknowledgment",
    )


def reconcile_processes(root, report, receipts, row):
    trace = read(root, "scheduler-evidence.json")
    journal = read(root, "process-intervals.json")
    require(
        journal["clock"] == "CLOCK_BOOTTIME" and not journal["observer_error"],
        "Missing or unreliable process evidence",
    )
    intervals = journal["intervals"]
    exits = read(root, "kernel-exits.json")
    check_cleanup(report, trace, intervals, exits)
    expected = set(STEPS) if row["merge_runs"] == "1" else set(STEPS) - {"merge"}
    require(
        set(receipts) == expected
        and len({r["attempt"] for r in receipts.values()}) == len(expected)
        and len({(r["pid"], r["start_ticks"]) for r in receipts.values()})
        == len(expected)
        and {r["key"] for r in receipts.values()} == set(intervals)
        and len({r["generation"] for r in receipts.values()}) == 1,
        "Missing or repeated local execution",
    )
    require(
        len(list((root / "jobs").rglob("*.info.yaml"))) == len(expected)
        and len(list((root / "data").glob("*.pid"))) == len(expected),
        "Unaccounted process or receipt",
    )
    authorized, finishes, total = check_schedule(trace, receipts, row)
    starts = []
    child = read(root, "components.json")["child"]
    require(
        (child["client"], child["transport"])
        == (row["child_client"], row["child_transport"]),
        "Child route differs",
    )
    for name, item in receipts.items():
        path = STEPS[name]["path"]
        key = path[1:].replace("/", ".") + "." + item["attempt"]
        process = intervals[key]
        terminal = 7 if name == "right" and row["scenario"] == "right_exit_7" else 0
        require(
            item["key"] == key
            and item["path"] == path
            and exits[key]["code"] == terminal
            and (process["pid"], process["start_ticks"])
            == (item["pid"], item["start_ticks"])
            and int((root / "data" / (key + ".pid")).read_text()) == item["pid"],
            "Real process identity or exit code differs",
        )
        require(
            authorized[name]
            < process["first_seen_ns"]
            <= item["sampled_ns"]
            < finishes[name]
            <= process["exit_upper_ns"]
            <= item["terminal_ns"],
            "Receipt outside job lifetime",
        )
        _check_files(root, item, name, terminal, child)
        starts.append((name, process["first_seen_ns"]))
    branches = [intervals[receipts[k]["key"]] for k in ("left", "right")]
    overlap = min(b["last_alive_ns"] for b in branches) - max(
        b["first_seen_ns"] for b in branches
    )
    require(overlap > 0, "No independent process overlap")
    return dict(
        starts=starts,
        finishes=finishes,
        overlap_ns=overlap,
        authorized=authorized,
        right_exit=exits[receipts["right"]["key"]]["code"],
        child_reports=total,
    )
