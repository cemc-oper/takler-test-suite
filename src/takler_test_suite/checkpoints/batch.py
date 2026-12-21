"""Run, resume and independently replay CAP-008 on a frozen candidate."""

import argparse
from collections import Counter
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import traceback
import tomllib

from ..full_monitor import guard
from ..full_monitor.batch import ERRORS, owner, private, verdict
from ..harness.monitoring.evidence import require, stamp
from ..harness.monitoring.matrix_machine import machine, peer
from ..harness.monitoring.matrix_plan import group
from ..harness.monitoring.matrix_traffic import read
from ..paths import ROOT, ASSETS
from ..schedule.batch import persist
from ..schedule.evidence import cleanup
from ..schedule.plan import fingerprint
from ..replay.environment import source_digest
from . import audit, plan, safety


def candidate(root, suite_tree=None):
    env = machine(root) if suite_tree is None else machine(root, suite_tree=suite_tree)
    return dict(
        **env,
        checkpoint_sha256=source_digest(Path(__file__).parent),
        suite_sha256=source_digest(ROOT / "src"),
        catalog_sha256=sha256((ROOT / "catalog.toml").read_bytes()).hexdigest(),
        case_sha256=source_digest(
            ROOT / "cases/capacity/mixed_load/cap_008_checkpoint"
        ),
    )


def schedule(repeat=None, calibrate=None):
    spec = plan.specification(repeat=repeat)
    require(
        calibrate is None or (not repeat and calibrate in plan.IDS), "unknown pilot"
    )
    spec["scope"] = "calibration" if calibrate else "repeat" if repeat else "formal"
    spec["pilot"] = calibrate
    spec["eligibility"] = tomllib.loads(
        (ASSETS / "checkpoints/eligibility.toml").read_text()
    )
    if calibrate:
        spec["trials"] = [next(q for q in spec["trials"] if q["id"] == calibrate)]
    spec["budget"] = dict(
        **safety.budget(),
        trial_seconds=900,
        peer_startup_seconds=240,
        checkpoint_seconds=120,
        final_seconds=135,
        reader_close_seconds=5,
        probe_seconds=20,
    )
    return spec


def inputs(spec):
    return {
        k: v
        for k, v in spec.items()
        if k not in ("budget", "scope", "pilot", "eligibility")
    }


def validate(spec, rows, *, partial=False):
    require(
        fingerprint(spec) == fingerprint(schedule(spec["repeat"], spec["pilot"])),
        "changed workload or guard",
    )
    if spec["pilot"]:
        require(
            len(rows) <= 1
            and (partial or rows)
            and (not rows or rows[0]["item"] == spec["trials"][0]),
            "calibration count",
        )
    else:
        plan.validate(inputs(spec), rows, partial=partial)


def launch(root, item, manifest):
    environment = manifest["environment"]

    def current():
        tree = environment.get("suite_tree")
        return candidate(root, tree) if tree else candidate(root)

    config = {"SCENARIO_CHECKPOINT": item["id"]}
    if "policy" in manifest:
        config["SCENARIO_CHECKPOINT_VALIDATION"] = manifest["policy"]
    else:
        require(
            not os.environ.get("SCENARIO_CHECKPOINT_VALIDATION"), "undeclared policy"
        )
    require(current() == environment, "changed candidate")
    directory = group(root, item)
    budget = manifest["spec"]["budget"]
    record = dict(item=item, start=stamp(), environment=fingerprint(environment))
    monitor = safety.Safety()
    print(f"CAP-008 {item['index'] + 1} {item['id']} round {item['round']}", flush=True)
    try:
        try:
            with (root / f"{directory.name}.log").open("xb") as output:
                code = guard.launch(
                    directory,
                    config,
                    case="CAP-008",
                    timeout=budget["trial_seconds"],
                    initial=manifest["memory"],
                    output=output,
                    observe=monitor.observe,
                    cleanup_seconds=budget["cleanup_seconds"],
                )
        finally:
            record["end"] = stamp()
            record["cleared"] = monitor.cleanup()
        record["code"] = code
        persist(directory / "exit.json", record)
        require(current() == environment, "changed candidate")
    except BaseException as exc:
        persist(
            root / "stopped.json",
            dict(**record, reason=type(exc).__name__, stopped=stamp()),
        )
        raise


def assess(directory, item, environment):
    receipt = read(directory, "exit")
    start, end = receipt["start"], receipt["end"]
    samples = [
        json.loads(line)
        for line in (directory / "resources.jsonl").read_bytes().splitlines()
    ]
    finished = read(directory, "resources-end")
    paths = list(directory.glob("cap-008-*"))
    require(
        len(paths) == 1
        and re.fullmatch("cap-008-[a-z0-9_]{8}", paths[0].name)
        and paths[0].resolve() == paths[0],
        "missing or duplicate run",
    )
    root = paths[0]
    require(
        receipt["item"] == item
        and receipt["environment"] == fingerprint(environment)
        and start["clock"] == end["clock"] == environment["clock"]
        and start["ns"]
        <= samples[0]["ns"]
        < samples[-1]["ns"]
        <= finished["ns"]
        <= end["ns"]
        and finished["returncode"] == receipt["code"],
        "unverified process receipt",
    )
    ready = read(root, "ready")
    peer(ready, environment, item)
    report = read(root, "report")
    cleanup(root, report, ready, "mixed")
    watchdog = safety.verify(samples, read(root, "monitor-driver"), receipt)
    row = dict(
        item=item,
        run=root.name,
        environment=receipt["environment"],
        start=start,
        finish=end,
        begin=start["ns"],
        end=end["ns"],
        code=receipt["code"],
        cleanup=True,
        watchdog=watchdog,
    )
    try:
        require(
            not receipt["code"] and report["result"] == "passed", "incomplete trial"
        )
        _, result = audit.assess(directory, item, environment)
        require(
            result["host"]["indexed"]
            and all(
                r["version"] == 1
                for r in read(root, "monitor-service")["requests"]
                if r["op"] == "capabilities"
            ),
            "unproved samples or protocol",
        )
    except ERRORS as error:
        return dict(
            row,
            evidence="incomplete",
            behavior="unverified",
            performance="unverified",
            error=type(error).__name__,
        ), traceback.format_exc()
    return dict(
        row,
        result=result,
        evidence="complete",
        behavior=result["behavior"],
        performance=result["performance"],
    ), None


def replay(root, *, resume=False):
    root = private(root)
    manifest = read(root, "batch")
    spec = manifest["spec"]
    require(bool(manifest["origin"]) == bool(spec["repeat"]), "wrong origin")
    validate(spec, [], partial=True)
    require(not (root / "stopped.json").exists(), "interrupted trial")
    rows = []
    roots = {}
    for item in spec["trials"]:
        d = group(root, item)
        if resume and not d.exists():
            break
        require(d.resolve() == d, "unexpected link")
        row, _ = assess(d, item, manifest["environment"])
        require(row == read(d, "verdict"), "changed verdict")
        rows.append(row)
        roots[row["run"]] = d / row["run"]
    validate(spec, rows, partial=resume)
    require(
        {p for p in root.iterdir() if p.is_dir()}
        == {group(root, x["item"]) for x in rows},
        "inconsistent directories",
    )
    require(
        rows == (read(root, "summary") if (root / "summary.json").exists() else []),
        "changed summary",
    )
    return manifest, rows, roots


def execute(
    root, *, resume=False, repeat=None, origin=None, calibrate=None, suite_tree=None
):
    require(not resume or suite_tree is None, "resume uses the original suite tree")
    root = private(root)
    require(bool(repeat) == bool(origin), "repeat requires original evidence")
    if not resume:
        root.mkdir(mode=0o700, parents=True)
        spec = schedule(repeat, calibrate)
        env = candidate(root, suite_tree)
        parent = None
        if origin:
            before = read(private(origin), "batch")
            require(
                before["environment"] == env and before["spec"] == schedule(),
                "different original candidate",
            )
            parent = fingerprint(before)
        manifest = dict(
            spec=spec,
            environment=env,
            memory=guard.memory(),
            started=stamp(),
            origin=parent,
        )
    with owner(root):
        if resume:
            require(
                not (origin or calibrate or (root / "stopped.json").exists()),
                "protected or interrupted batch",
            )
            manifest, rows, _ = replay(root, resume=True)
            spec = manifest["spec"]
        else:
            persist(root / "batch.json", manifest)
            rows = []
        for item in spec["trials"][len(rows) :]:
            launch(root, item, manifest)
            directory = group(root, item)
            try:
                row, error = assess(directory, item, manifest["environment"])
            except BaseException as exc:
                persist(
                    root / "stopped.json",
                    dict(item=item, reason=type(exc).__name__, stopped=stamp()),
                )
                (directory / "diagnosis.log").write_text(traceback.format_exc())
                raise
            if error:
                (directory / "diagnosis.log").write_text(error)
            persist(directory / "verdict.json", row)
            rows.append(row)
            persist(root / "summary.json", rows)
            print(row["evidence"], row["behavior"], row["performance"], flush=True)
        validate(spec, rows)
        return verdict(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--execute", action="store_true")
    modes.add_argument("--verify", action="store_true")
    parser.add_argument("--runs-dir", type=Path)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--calibrate", choices=plan.IDS)
    parser.add_argument("--repeat", nargs=2, metavar=("ROUND", "CELL"))
    parser.add_argument("--repeat-from", type=Path)
    parser.add_argument("--export", type=Path)
    parser.add_argument("--suite-tree", help="pin a staged suite to its exact Git tree")
    opts = parser.parse_args()
    if opts.suite_tree is not None and (not opts.execute or opts.resume):
        parser.error("--suite-tree requires a new --execute run")
    repeat = [int(opts.repeat[0]), opts.repeat[1]] if opts.repeat else None
    os.umask(0o077)
    if (opts.execute or opts.verify) and not opts.runs_dir:
        parser.error("private --runs-dir required")
    if opts.resume and not opts.execute or opts.export and not opts.verify:
        parser.error("use --resume with --execute or --export with --verify")
    if opts.verify and (opts.repeat_from or repeat or opts.calibrate):
        parser.error("verification reads its original manifest")
    if opts.execute:
        return execute(
            opts.runs_dir,
            repeat=repeat,
            origin=opts.repeat_from,
            resume=opts.resume,
            calibrate=opts.calibrate,
            suite_tree=opts.suite_tree,
        )
    if opts.verify:
        manifest, rows, roots = replay(opts.runs_dir)
        print(len(rows), dict(Counter(r["performance"] for r in rows)))
        if opts.export:
            from .export import export

            require(
                not manifest["spec"]["pilot"] and verdict(rows) < 2,
                "not a complete group",
            )
            export(inputs(manifest["spec"]), manifest, rows, roots, opts.export)
        return verdict(rows)
    print(json.dumps(schedule(repeat, opts.calibrate), indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
