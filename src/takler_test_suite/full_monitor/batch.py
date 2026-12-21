"""Preview, run and replay the frozen CAP-007 matrix on one Linux host."""

import argparse
from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import re
import subprocess
import traceback

from ..harness.monitoring import matrix_activity, matrix_audit
from ..harness.monitoring.evidence import require, stamp
from ..harness.monitoring.matrix_machine import machine, peer
from ..harness.monitoring.matrix_plan import configuration, group, validate
from ..harness.monitoring.matrix_traffic import read
from ..paths import ROOT
from ..schedule.audit import Difference
from ..schedule.batch import persist
from ..schedule.evidence import cleanup
from ..schedule.plan import fingerprint
from .guard import launch, memory

ERRORS = (
    OSError,
    ValueError,
    KeyError,
    TypeError,
    IndexError,
    StopIteration,
    OverflowError,
    AssertionError,
    RuntimeError,
    subprocess.SubprocessError,
)
RUN_ID = re.compile(r"cap-007-[a-z0-9_]{8}")


def verdict(rows):
    if any(r["evidence"] != "complete" or r["behavior"] != "passed" for r in rows):
        return 2
    if any(r["performance"] != "passed" for r in rows):
        return 1
    return 0


def private(path):
    path = path.resolve()
    require(
        not path.is_relative_to(ROOT), "private storage outside the checkout required"
    )
    if path.exists():
        require(
            path.is_dir()
            and path.stat().st_uid == os.getuid()
            and not path.stat().st_mode & 0o077,
            "private directory required",
        )
    return path


def assess(directory, item, environment):
    """Reconstruct one result even when the case or independent checks failed."""
    receipt = read(directory, "exit")
    require(
        receipt["item"] == item
        and receipt["environment"] == fingerprint(environment)
        and receipt["start"]["clock"] == receipt["end"]["clock"] == environment["clock"]
        and receipt["end"]["ns"] > receipt["start"]["ns"],
        "trial receipt mismatch",
    )
    paths = list(directory.glob("cap-007-*"))
    require(
        len(paths) == 1
        and RUN_ID.fullmatch(paths[0].name)
        and not paths[0].is_symlink(),
        "missing or duplicate run",
    )
    path = paths[0]
    result = dict(
        item=item,
        run=path.name,
        start=receipt["start"],
        end=receipt["end"],
        code=receipt["code"],
        evidence="incomplete",
        behavior="unverified",
        performance="unverified",
        cleanup=False,
    )
    stage = "cleanup"
    try:
        report = read(path, "report")
        ready = read(path, "ready")
        cell = read(path, "matrix")
        cleanup(path, report, ready, cell["workload"])
        result["cleanup"] = True
        stage = "environment"
        peer(ready, environment, item)
        stage = "case"
        if receipt["code"] or report["result"] != "passed":
            result["behavior"] = "failed"
            raise ValueError("case failed")
        stage = "audit"
        stats = matrix_audit.verify(directory, item["id"])
        require(stats["host"]["indexed"], "missing independent sampling receipt")
        trace = read(path, "monitor-service")
        require(
            all(
                r["version"] == 1
                for r in trace["requests"]
                if r["op"] == "capabilities"
            ),
            "monitor protocol mismatch",
        )
        stage = "host"
        samples = [
            json.loads(row)
            for row in (directory / "resources.jsonl").read_bytes().splitlines()
        ]
        require(
            receipt["start"]["ns"]
            <= samples[0]["ns"]
            <= samples[-1]["ns"]
            <= read(directory, "resources-end")["ns"]
            <= receipt["end"]["ns"],
            "uncovered resource window",
        )
        stats["activity"] = matrix_activity.summarize(samples, path, stats["workload"])
        result.update(
            result=stats,
            evidence="complete",
            behavior=stats["behavior"],
            performance=stats["performance"],
        )
    except ERRORS as exc:
        if isinstance(exc, Difference):
            result["behavior"] = "failed"
        result.update(problem=stage, error=type(exc).__name__)
        return result, traceback.format_exc()
    return result, None


def start_trial(root, item, manifest):
    env = manifest["environment"]
    tree = env.get("suite_tree")

    def current():
        return machine(root, suite_tree=tree) if tree is not None else machine(root)

    require(current() == env, "changed environment")
    directory = group(root, item)
    record = dict(item=item, start=stamp(), environment=fingerprint(env))
    print(
        f"CAP-007 {item['index'] + 1}/96 {item['id']} round {item['round']}", flush=True
    )
    try:
        with (root / f"{directory.name}.log").open("xb") as output:
            code = launch(
                directory,
                {"SCENARIO_FULL_MONITOR": item["id"]},
                initial=manifest["memory"],
                output=output,
            )
        record.update(code=code, end=stamp())
        persist(directory / "exit.json", record)
        require(current() == env, "changed environment")
    except BaseException as error:
        # Do not reuse this directory or replace any failed run.
        persist(
            root / "stopped.json",
            dict(**record, reason=type(error).__name__, stopped=stamp()),
        )
        raise


def manifest_for(root, repeat_from, repeat_index, suite_tree=None):
    env = machine(root, suite_tree=suite_tree)
    origin = None
    if repeat_from is not None:
        earlier = read(private(repeat_from), "batch")
        require(
            earlier["spec"] == configuration() and earlier["environment"] == env,
            "repeat requires the original candidate",
        )
        origin = fingerprint(earlier)
    return dict(
        spec=configuration(repeat_index),
        environment=env,
        memory=memory(),
        started=stamp(),
        parent=origin,
    )


@contextmanager
def owner(root):
    with (root / "run.lock").open("a") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def check_layout(root, spec, rows):
    validate(spec, rows)
    require(
        {p for p in root.iterdir() if p.is_dir()}
        == {group(root, item) for item in spec["trials"]},
        "inconsistent run directories",
    )
    require(
        all(a["end"]["ns"] < b["start"]["ns"] for a, b in zip(rows, rows[1:])),
        "overlapping trials",
    )


def replay(root, *, resume=False):
    """Recompute the private summaries. No current-build check is needed to read them."""
    root = private(root)
    manifest = read(root, "batch")
    spec = manifest["spec"]
    require(
        spec == configuration(spec["repeat"])
        and bool(manifest["parent"]) == (spec["scope"] == "repeat"),
        "changed configuration",
    )
    rows = []
    for item in spec["trials"]:
        directory = group(root, item)
        if resume and not directory.exists():
            break
        require(directory.resolve() == directory, "unexpected linked trial")
        row, _ = assess(directory, item, manifest["environment"])
        require(row == read(directory, "verdict"), "offline verdict mismatch")
        rows.append(row)
    if resume:
        validate(spec, rows, partial=True)
        require(
            {p for p in root.iterdir() if p.is_dir()}
            == {group(root, r["item"]) for r in rows},
            "resume requires an uninterrupted prefix of completed directories",
        )
        require(
            rows == (read(root, "summary") if (root / "summary.json").exists() else []),
            "resume summary does not match the completed prefix",
        )
    else:
        check_layout(root, spec, rows)
        require(rows == read(root, "summary"), "summary changed")
    return manifest, rows


def run(root, *, resume=False, repeat_from=None, repeat_index=None, suite_tree=None):
    root = private(root)
    require(not resume or suite_tree is None, "resume uses the original suite tree")
    require(
        (repeat_from is None) == (repeat_index is None),
        "repeat needs an origin and index",
    )
    if not resume:
        require(not root.exists(), "use a new runs directory")
        root.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        manifest = manifest_for(root, repeat_from, repeat_index, suite_tree)
        root.mkdir(mode=0o700)
    with owner(root):
        if resume:
            require(
                not (root / "stopped.json").exists(), "protected or interrupted run"
            )
            manifest, rows = replay(root, resume=True)
            require(
                all(r["cleanup"] and r.get("problem") != "environment" for r in rows),
                "cannot resume after missing cleanup or environment change",
            )
        else:
            persist(root / "batch.json", manifest)
            rows = []
        spec = manifest["spec"]
        for item in spec["trials"][len(rows) :]:
            start_trial(root, item, manifest)
            directory = group(root, item)
            row, error = assess(directory, item, manifest["environment"])
            if error:
                (directory / "diagnosis.log").write_text(error)
            persist(directory / "verdict.json", row)
            rows.append(row)
            persist(root / "summary.json", rows)
            print(
                row["behavior"],
                row["evidence"],
                row["performance"],
                row.get("problem", ""),
                flush=True,
            )
            require(
                row["cleanup"] and row.get("problem") != "environment",
                "could not confirm environment or cleanup",
            )
        check_layout(root, spec, rows)
        return verdict(rows)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--execute", action="store_true")
    action.add_argument("--verify", action="store_true")
    action.add_argument("--export", type=Path, metavar="NEW_DIRECTORY")
    parser.add_argument("--runs-dir", type=Path)
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--repeat-from", type=Path)
    parser.add_argument("--repeat-index", type=int, choices=range(96), metavar="0..95")
    parser.add_argument("--suite-tree", help="pin a staged suite to its exact Git tree")
    args = parser.parse_args(argv)
    if args.suite_tree is not None and (not args.execute or args.resume):
        parser.error("--suite-tree requires a new --execute run")
    if args.resume and (not args.execute or args.repeat_from):
        parser.error("--resume requires --execute on the original directory")
    if bool(args.repeat_from) != (args.repeat_index is not None) or (
        args.repeat_from and (args.verify or args.export)
    ):
        parser.error("--repeat-from and --repeat-index select paired diagnostic runs")
    os.umask(0o077)
    try:
        if not (args.execute or args.verify or args.export):
            print(json.dumps(configuration(args.repeat_index), indent=2))
            return 0
        if not args.runs_dir:
            parser.error("provide --runs-dir")
        if args.execute:
            return run(
                args.runs_dir,
                resume=args.resume,
                repeat_from=args.repeat_from,
                repeat_index=args.repeat_index,
                suite_tree=args.suite_tree,
            )
        manifest, rows = replay(args.runs_dir)
        if args.export:
            from ..harness.monitoring.matrix_export import export

            export(manifest, rows, args.export)
        print(
            f"CAP-007 {manifest['spec']['scope']} {len(rows)} trials, "
            f"{sum(r['evidence'] == 'complete' for r in rows)} complete, "
            f"{sum(r['performance'] == 'passed' for r in rows)} within budget"
        )
        return verdict(rows)
    except ERRORS as exc:
        print(f"CAP-007 stopped ({type(exc).__name__}). Inspect private evidence.")
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
