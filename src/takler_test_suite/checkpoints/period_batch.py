"""Run and independently verify the CAP-008 period and restart groups."""

import argparse
from hashlib import sha256
import json
import os
from pathlib import Path
import sys

from ..full_monitor import guard
from ..full_monitor.batch import owner, private
from ..harness.monitoring.evidence import require, stamp
from ..harness.monitoring.matrix_audit import resource_samples
from ..harness.monitoring.matrix_traffic import read
from ..paths import ASSETS, ROOT
from ..recovery.controls import check_service
from ..replay.environment import source_digest
from ..schedule.batch import persist
from ..schedule.provenance import environment
from . import period, period_proof, safety


def specification(preflight=False):
    rows = []
    order = period.MODES[:-1]
    count = 1 if preflight else 3
    for i in range(count):
        for mode in (*order[i:], *order[:i]):
            rows.append(dict(mode=mode, round=i + 1))
    rows.append(dict(mode="held", round=1))
    return dict(
        preflight=preflight,
        interval=period.PREFLIGHT if preflight else 120,
        trials=rows,
        periods=period.COUNTS,
        after_restart={name: int(name == "error") for name in period.MODES},
        budget=dict(
            **safety.budget(),
            startup_seconds=20,
            binding_seconds=10,
            storage_delay_seconds=2,
            blocked_observation_seconds=2,
            manual_wait_seconds=0,
        ),
    )


def provenance():
    env = environment()
    require(
        env["takler"] and not env["takler"]["dirty"] and env["service_api"] == 10,
        "unexpected service",
    )
    return dict(
        **env,
        interpreter=str(Path(sys.executable).absolute()),
        suite_sha256=source_digest(ROOT / "src"),
        case_sha256=source_digest(
            ROOT / "cases/capacity/mixed_load/cap_008_checkpoint"
        ),
        server_script_sha256=sha256(
            (ASSETS / "checkpoints/periodic.py").read_bytes()
        ).hexdigest(),
        worker_sha256=sha256((ASSETS / "recovery/worker.py").read_bytes()).hexdigest(),
    )


def group(root, n, trial):
    return root / f"{n:02}-r{trial['round']}-{trial['mode']}"


def assess(directory, trial, manifest):
    spec = manifest["spec"]
    env = manifest["environment"]
    (root,) = directory.glob("cap-008-*")
    require(
        root.resolve() == root and directory.resolve() == directory, "unexpected link"
    )
    receipt = read(directory, "exit")
    report = read(root, "report")
    require(
        receipt["item"] == trial
        and receipt["code"] == 0
        and report["result"] == "passed"
        and report["case_id"] == "CAP-008"
        and report["run_id"] == root.name
        and report["checks"]["mode"] == trial["mode"]
        and report["checks"]["periods"] == spec["periods"][trial["mode"]],
        "incomplete case",
    )
    samples, host, _ = resource_samples(directory)
    require(
        host["indexed"]
        and receipt["start"]["ns"] <= samples[0]["ns"]
        and samples[-1]["ns"]
        <= read(directory, "resources-end")["ns"]
        <= receipt["end"]["ns"],
        "invalid host envelope",
    )
    verified = safety.verify(samples, dict(processes={}), receipt)
    release = dict(
        python=env["interpreter"], files=dict(native=dict(sha256=env["native_sha256"]))
    )
    check_service(root, report, [0 if trial["mode"] == "normal" else -9, 0], release)
    loops = [read(root, f"{i}-loop") for i in (1, 2)]
    for index, details in enumerate(report["server_history"]):
        require(
            details["checkpoint_interval"]
            == (
                period.PREFLIGHT
                if spec["preflight"] and (index == 0 or trial["mode"] == "error")
                else None
            )
            and details["pid"] == loops[index]["start"]["pid"],
            "changed periodic configuration",
        )
    data = period_proof.assess(root, trial["mode"], spec["interval"])
    require(
        int(data["repair"] is not None) == spec["after_restart"][trial["mode"]],
        "wrong repair count",
    )
    return dict(
        item=trial,
        processes=verified,
        host=host,
        start=receipt["start"]["ns"],
        finish=receipt["end"]["ns"],
        **data,
    )


def run_one(directory, item, manifest):
    spec = manifest["spec"]
    budget = spec["budget"]
    duration = spec["periods"][item["mode"]] * spec["interval"]
    duration += sum(budget[k + "_seconds"] for k in ("fault", "recovery", "cleanup"))
    watch = safety.Safety()
    receipt = dict(item=item, start=stamp())
    try:
        with directory.with_suffix(".log").open("xb") as output:
            receipt["code"] = guard.launch(
                directory,
                dict(
                    SCENARIO_CHECKPOINT="period-" + item["mode"],
                    SCENARIO_PERIOD_PREFLIGHT=str(int(spec["preflight"])),
                ),
                timeout=duration,
                case="CAP-008",
                initial=manifest["memory"],
                output=output,
                observe=watch.observe,
                cleanup_seconds=budget["cleanup_seconds"],
            )
    finally:
        receipt["end"] = stamp()
        receipt["cleared"] = watch.cleanup()
        if directory.is_dir():
            persist(directory / "exit.json", receipt)


def batch(root, preflight):
    root = private(root)
    root.mkdir(mode=0o700, parents=True)
    manifest = dict(
        spec=specification(preflight),
        environment=provenance(),
        memory=guard.memory(),
        started=stamp(),
    )
    with owner(root):
        persist(root / "batch.json", manifest)
        rows = []
        for n, item in enumerate(manifest["spec"]["trials"]):
            directory = group(root, n, item)
            print("Start", directory.name, flush=True)
            try:
                require(provenance() == manifest["environment"], "changed versions")
                run_one(directory, item, manifest)
                row = assess(directory, item, manifest)
                require(provenance() == manifest["environment"], "changed versions")
                persist(directory / "verdict.json", row)
                rows.append(row)
                persist(root / "summary.json", rows)
                print(
                    "Verified",
                    row["run"],
                    row["source"],
                    row["timeline"][-1],
                    flush=True,
                )
            except BaseException as exc:
                persist(
                    root / "stopped.json",
                    dict(item=item, reason=type(exc).__name__, at=stamp()),
                )
                raise
    return rows


def verify(root):
    root = private(root)
    manifest = read(root, "batch")
    spec = manifest["spec"]
    require(
        spec == specification(spec["preflight"])
        and not (root / "stopped.json").exists(),
        "changed or stopped period batch",
    )
    expected = [group(root, n, v) for n, v in enumerate(spec["trials"])]
    require(
        set(expected) == {p for p in root.iterdir() if p.is_dir()},
        "missing or extra trial",
    )
    rows = []
    end = manifest["started"]["ns"]
    for directory, item in zip(expected, spec["trials"], strict=True):
        row = assess(directory, item, manifest)
        require(
            row == read(directory, "verdict") and end < row["start"] < row["finish"],
            "wrong verdict or overlapping cases",
        )
        end = row["finish"]
        rows.append(row)
    require(
        read(root, "summary") == rows and len(set(r["run"] for r in rows)) == len(rows),
        "inconsistent batch",
    )
    return rows


def main():
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--execute", action="store_true")
    modes.add_argument("--verify", action="store_true")
    parser.add_argument("--preflight", action="store_true")
    parser.add_argument("--runs-dir", type=Path)
    args = parser.parse_args()
    if (args.verify or args.execute) and not args.runs_dir:
        parser.error("provide --runs-dir outside the checkout")
    if args.verify:
        if args.preflight:
            parser.error("verification reads the original plan")
        rows = verify(args.runs_dir)
        print(
            len(rows),
            "verified,",
            sum(len(r["attempts"]) for r in rows),
            "periodic attempts and",
            sum(r["repair"] is not None for r in rows),
            "periodic repairs after restart",
        )
    elif args.execute:
        batch(args.runs_dir, args.preflight)
    else:
        print(json.dumps(specification(args.preflight), indent=2))


if __name__ == "__main__":
    main()
