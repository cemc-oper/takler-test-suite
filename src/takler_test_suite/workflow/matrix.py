"""Check one complete workflow batch and export only public measurements."""

import argparse
import csv
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys

from ..full_monitor.batch import private
from ..harness.forecast import REQUIREMENTS as SPEC
from ..harness.monitoring.qualification import workflows
from ..harness.runtime import require
from ..paths import ROOT
from .inputs import digest
from .receipts import read
from .review import compare, report_for, review


def _rows(root):
    expected = workflows()
    found = {}
    for path in root.iterdir():
        report = report_for(path, "EXE-004")
        key = report["workflow"]["id"]
        require(key not in found, "Repeated workflow run")
        found[key] = (path, report)
    require(set(found) == {row["id"] for row in expected}, "Missing or unexpected run")
    return [review(*found[row["id"]], row) for row in expected]


def _uncertain(root, checks):
    path = "/uncertain/worker"
    unknown = read(root, "submission-unknown.json")[path]
    current = read(root, "child-confirms-submission.json")[path]
    final = read(root, "final.json")[path]
    [call] = (root / "data/submit-calls.jsonl").read_text().splitlines()
    require(
        checks["definite_failure"]
        and checks["no_automatic_retry"]
        and checks["child_resolved_unknown"]
        and checks["limit_final"] == 0
        and json.loads(call)
        == dict(real_returncode=0, injected_exit=73, sidecar_exists=True)
        and unknown["groups"]["runtime"]["submission_unknown_reason"]
        and unknown["groups"]["runtime"]["task_id"] is None
        and current["groups"]["runtime"]["submission_unknown_reason"] is None
        and current["groups"]["runtime"]["task_id"] == str(checks["real_external_pid"])
        and all(
            item["groups"]["runtime"]["attempt_id"] == checks["unknown_attempt"]
            for item in (unknown, current, final)
        )
        and [item["summary"]["status"] for item in (unknown, current, final)]
        == ["submitted", "active", "complete"],
        "EXE-002 did not settle the original submission",
    )


def _business(root, checks):
    failed = read(root, "business-failure.json")
    merge = failed["/workflow_fail/merge"]
    require(
        checks["takflow_export"]
        and checks["orvix_local"]
        and checks["failed_merge_queued"]
        and checks["failure_exit"] == 7
        and checks["no_force_complete"]
        and not checks["exercise"]
        and checks["success_result"] == SPEC["result"]
        and (root / "data/workflow_ok.result.txt").read_bytes()
        == SPEC["result"].encode()
        and not (root / "data/workflow_fail.result.txt").exists()
        and merge["summary"]["status"] == "queued"
        and merge["groups"]["runtime"]["attempt_id"] is None
        and all(
            item["observed_overlap_s"] > 0
            for item in read(root, "parallel-evidence.json").values()
        ),
        "EXE-003 business result or failure protection differs",
    )


def _legacy(root, components):
    result = {}
    for directory in root.iterdir():
        case = directory.name[:7].upper()
        require(case in ("EXE-002", "EXE-003"), "Unexpected compatibility run")
        report = report_for(directory, case)
        checks = report["checks"]
        journal = read(directory, "process-intervals.json")
        jobs = checks["jobs"]
        require(
            not journal["observer_error"]
            and journal["clock"] == "CLOCK_BOOTTIME"
            and len(journal["intervals"]) == jobs == (2 if case == "EXE-002" else 7)
            and all(
                job["first_seen_ns"] < job["last_alive_ns"] <= job["exit_upper_ns"]
                for job in journal["intervals"].values()
            ),
            "Missing legacy process evidence",
        )
        if case == "EXE-002":
            orvix = read(directory, "orvix-version.json")
            _uncertain(directory, checks)
        else:
            versions = read(directory, "components.json")
            orvix = versions["orvix"]
            require(
                versions["takflow"]["version"] == components["packages"]["takflow"]
                and versions["takler"]["version"] == components["packages"]["takler"]
                and versions["jobspec"] == components["jobspec"],
                "Legacy component mismatch",
            )
            _business(directory, checks)
        key = (case, report["client"], report["transport"])
        require(
            orvix == components["orvix"] and key not in result,
            "Mismatched or duplicate legacy trial",
        )
        result[key] = dict(
            case=case,
            run=directory.name,
            child=key[1],
            transport=key[2],
            jobs=jobs,
            cleanup="passed",
            verdict="passed",
        )
    expected = [
        (case, client, kind)
        for case in ("EXE-002", "EXE-003")
        for client, kind in (("python", "grpc"), ("go", "http"))
    ]
    require(set(result) == set(expected), "Incomplete legacy pairs")
    return [result[k] for k in expected]


def _csv(rows):
    output = StringIO()
    writer = csv.DictWriter(output, fieldnames=rows[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue().encode()


def _inventory(directory):
    return {
        str(p.relative_to(directory)): digest(p)
        for p in sorted(directory.rglob("*"))
        if p.is_file() and not p.is_symlink()
    }


def directories(workflow, legacy, output):
    roots = tuple(map(private, (workflow, legacy, output)))
    require(
        all(
            not a.is_relative_to(b)
            for i, a in enumerate(roots)
            for j, b in enumerate(roots)
            if i != j
        ),
        "Use three distinct, non-overlapping directories",
    )
    return roots


def evaluate(workflow, legacy, output, *, verify):
    workflow, legacy, output = directories(workflow, legacy, output)
    files = dict(forecast=_inventory(workflow), compatibility=_inventory(legacy))
    if verify:
        require(read(output, "private-index.json") == files, "Raw evidence changed")
    trials = _rows(workflow)
    rows, jobs = compare(trials)
    compat = _legacy(legacy, trials[0]["components"])
    tables = {
        "workflows.csv": _csv(rows),
        "workflow-jobs.csv": _csv(jobs),
        "workflow-legacy.csv": _csv(compat),
    }
    if not verify:
        output.mkdir(mode=0o700, parents=True)
        (output / "private-index.json").write_text(json.dumps(files, indent=2) + "\n")
    for name, data in tables.items():
        if verify:
            require(
                (output / name).read_bytes() == data,
                "Export differs from recomputation",
            )
        else:
            (output / name).write_bytes(data)
    return len(rows), len(jobs), len(compat)


def plan():
    for row in workflows():
        yield "EXE-004", row["id"], row["child_client"], row["child_transport"]
    for case in ("EXE-002", "EXE-003"):
        for client, kind in (("python", "grpc"), ("go", "http")):
            yield case, None, client, kind


def execute(workflow, legacy, output):
    workflow, legacy, output = directories(workflow, legacy, output)
    require(
        not any(p.exists() for p in (workflow, legacy, output)),
        "Choose three new directories",
    )
    for case, row, client, kind in plan():
        env = os.environ.copy()
        env.pop("SCENARIO_FORECAST", None)
        if row:
            env["SCENARIO_FORECAST"] = row
        destination = workflow if row else legacy
        print(f"Running {row or case} using {client}/{kind}", flush=True)
        result = subprocess.run(
            [
                sys.executable,
                "-B",
                "run.py",
                "--runs-dir",
                str(destination),
                "run",
                case,
                "--profile",
                "local",
                "--client",
                client,
                "--transport",
                kind,
            ],
            env=env,
            cwd=ROOT,
        )
        require(result.returncode == 0, "Batch interrupted at " + (row or case))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path)
    parser.add_argument("--compat-dir", type=Path)
    parser.add_argument("--output", type=Path)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--execute", action="store_true", help="Run real local jobs and export"
    )
    mode.add_argument("--export", action="store_true", help="Export a completed batch")
    mode.add_argument(
        "--verify", action="store_true", help="Recompute and compare a prior export"
    )
    args = parser.parse_args()
    paths = (args.runs_dir, args.compat_dir, args.output)
    if not (args.execute or args.export or args.verify):
        if any(paths):
            parser.error("supply --execute, --export or --verify")
        for case, row, client, kind in plan():
            print(case, row or "compatibility", client, kind)
        print(
            "Preview only. 12 workflows, 44 forecast jobs, 4 separate compatibility runs."
        )
        return
    if not all(paths):
        parser.error("provide --runs-dir, --compat-dir and --output")
    os.umask(0o077)
    if args.execute:
        execute(*paths)
    trials, jobs, legacy = evaluate(*paths, verify=args.verify)
    print(
        f"Verified {trials} workflows, {jobs} forecast jobs and {legacy} separate compatibility runs"
    )


if __name__ == "__main__":
    main()
