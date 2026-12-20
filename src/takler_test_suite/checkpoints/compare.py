"""Interleave two CAP-008 implementations on one exact service and suite tree."""

import argparse
import json
import os
from pathlib import Path
import traceback
from tempfile import TemporaryDirectory

from ..full_monitor import guard
from ..full_monitor.batch import owner, private, verdict
from ..harness.monitoring.evidence import require, stamp
from ..harness.monitoring.matrix_plan import group
from ..harness.monitoring.matrix_traffic import read
from ..schedule.batch import persist
from ..schedule.plan import fingerprint
from . import batch, choice, export


POLICIES = ("python", "reuse")


def proof(root, policy, item):
    """Check the writer and the status probe, not just the requested switch."""
    require(read(root, "validation") == dict(policy=policy), "missing policy")
    evidence = read(root, "checkpoint")
    stages = evidence["trace"]["events"]
    saves = [p for p in stages if p["stage"] == "validated"]
    expect = int(item["offset"] is not None) + 1
    require(len(saves) == expect, "missing validation result")
    info = {}
    for i, s in enumerate(saves, 1):
        op = "window" if i < expect else "stop"
        require(
            s["sequence"] == i
            and s["validation"] == policy
            and s["validated_rows"] + s["reused_rows"] == 112643
            and 0 < s["validated_rows"] <= 112643
            and 0 <= s["reused_rows"] < 112643
            and (s["reused_rows"] > 0) == (policy == "reuse"),
            "wrong validation path",
        )
        for k in ("validated_rows", "reused_rows"):
            info[op + "_" + k] = s[k]
        f = read(root, "readback-" + ("primary" if op == "stop" else "backup"))
        require(
            f["held"] and f["restored"] <= f["loaded"] <= f["end"],
            "missing protected status",
        )
    return info


def execute(root, tree, repeat=None, origin=None, pilot=None):
    root = private(root)
    require(bool(repeat) == bool(origin), "repeat must name its controls")
    spec = batch.schedule(repeat, pilot)
    root.mkdir(mode=0o700, parents=True)
    with owner(root):
        env = batch.candidate(root, tree)
        parent = None
        if origin:
            original = read(private(origin), "paired")
            require(
                original["environment"] == env and original["spec"] == batch.schedule(),
                "changed comparison",
            )
            parent = fingerprint(original)
        header = dict(
            environment=env,
            memory=guard.memory(),
            spec=spec,
            started=stamp(),
            origin=parent,
        )
        persist(root / "paired.json", header)
        for policy in POLICIES:
            (root / policy).mkdir(mode=0o700)
            persist(root / policy / "batch.json", dict(**header, policy=policy))
        data = {p: [] for p in POLICIES}
        try:
            for index, (policy, item) in enumerate(choice.order(spec)):
                print("Comparison", index + 1, policy, flush=True)
                path = root / policy
                directory = group(path, item)
                batch.launch(path, item, dict(**header, policy=policy))
                row, error = batch.assess(directory, item, env)
                if error:
                    (directory / "diagnosis.log").write_text(error)
                persist(directory / "verdict.json", row)
                data[policy].append(row)
                persist(path / "summary.json", data[policy])
                print(row["evidence"], row["behavior"], row["performance"], flush=True)
                require(
                    row["evidence"] == "complete" and row["behavior"] == "passed",
                    "unsafe or incomplete trial",
                )
                proof(directory / row["run"], policy, item)
        except BaseException:
            (root / "diagnosis.log").write_text(traceback.format_exc())
            persist(root / "stopped.json", dict(when=stamp(), policy=policy, item=item))
            raise
        for rows in data.values():
            batch.validate(spec, rows)
        return max(map(verdict, data.values()))


def receipts(header, runs):
    spec = header["spec"]
    last = header["started"]["ns"]
    evidence = {}
    first = {}
    for policy, item in choice.order(spec):
        manifest, records, paths = runs[policy]
        require(manifest == dict(**header, policy=policy), "different manifests")
        point = records[0 if spec["pilot"] else item["index"]]
        run = point["run"]
        require(
            point["item"] == item
            and last <= point["begin"] < point["end"]
            and point["environment"] == fingerprint(header["environment"]),
            "missing, shifted or overlapping sample",
        )
        last = point["end"]
        key = (item["id"], item["round"])
        info = proof(paths[run], policy, item)
        evidence[policy, *key] = dict(
            run=run,
            first=first.setdefault(key, policy),
            **info,
        )
    return evidence


def verify(root, output):
    root = private(root)
    require(
        not (root / "stopped.json").exists() and not output.exists(),
        "unfinished batch or existing output",
    )
    header = read(root, "paired")
    runs = {p: batch.replay(root / p) for p in POLICIES}
    evidence = receipts(header, runs)
    spec = header["spec"]
    output.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=output.parent) as temp:
        staging = Path(temp) / "comparison"
        staging.mkdir()
        if spec["pilot"]:
            points = []
            for (policy, key, number), info in evidence.items():
                result = runs[policy][1][0]["result"]
                points.append(
                    dict(
                        policy=policy,
                        cell=key,
                        round=number,
                        save_ms=result["save"]["ms"],
                        during=result["save"]["intersections"]["during"],
                        peak_rss=result["host"]["peak_rss"],
                        **info,
                    )
                )
            choice.save_table(staging / "pilot.csv", points)
        else:
            for policy, (manifest, rows, paths) in runs.items():
                export.export(
                    batch.inputs(spec), manifest, rows, paths, staging / policy
                )
            score = choice.summarize(staging, spec, evidence)
            if score is not None:
                print(json.dumps(score, indent=2))
        staging.rename(output)
    return max(verdict(items[1]) for items in runs.values())


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--runs-dir", type=Path, required=True)
    p.add_argument("--suite-tree")
    p.add_argument("--calibrate", choices=("P04", "P08"))
    p.add_argument("--repeat", nargs=2)
    p.add_argument("--repeat-from", type=Path)
    sub = p.add_mutually_exclusive_group(required=True)
    sub.add_argument("--execute", action="store_true")
    sub.add_argument("--export", type=Path)
    opts = p.parse_args()
    os.umask(0o077)
    if opts.execute:
        repeat = [int(opts.repeat[0]), opts.repeat[1]] if opts.repeat else None
        return execute(
            opts.runs_dir, opts.suite_tree, repeat, opts.repeat_from, opts.calibrate
        )
    if opts.suite_tree or opts.calibrate or opts.repeat or opts.repeat_from:
        p.error("verification uses the original manifest")
    return verify(opts.runs_dir, opts.export)


if __name__ == "__main__":
    raise SystemExit(main())
