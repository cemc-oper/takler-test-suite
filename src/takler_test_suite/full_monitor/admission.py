"""Preview, run or independently recheck the CAP-007 admission experiments."""

import argparse
import json
import os
from pathlib import Path

from ..harness.monitoring.evidence import require
from ..paths import ROOT
from ..replay.environment import source_digest
from ..schedule.audit import read, reconcile
from ..schedule.batch import persist
from ..schedule.provenance import environment
from .burst import validate
from .guard import launch, memory, resources


def plan():
    return [
        dict(mode=mode, round=i, warmup=i == 0)
        for mode in ("burst", "held")
        for i in range(4)
    ]


def identity():
    return dict(**environment(), reader=source_digest(Path(__file__).parent))


def trial(directory, item, *, offline):
    paths = list(directory.glob("cap-007-*"))
    require(len(paths) == 1, "unexpected trial count")
    path = paths[0]
    report = json.loads((path / "report.json").read_text())
    cleanup = json.loads((path / "replay-cleanup.json").read_text())
    require(
        report["result"] == "passed"
        and report["cleanup"]["port_free"]
        and cleanup["port_free"]
        and not cleanup["forced"]
        and cleanup["returncode"] == 0,
        "failed run or cleanup",
    )
    checks = report["checks"]
    if offline:
        require(len(reconcile(read(path))) == 516, "missing receipts")
        require(checks == validate(path, item["mode"] == "held"), "replay mismatch")
    return dict(
        **item, checks=checks, resources=resources(directory / "resources.jsonl")
    )


def execute(root, offline=False):
    root = root.resolve()
    require(not root.is_relative_to(ROOT), "use private storage outside the checkout")
    start = memory()
    if not offline:
        machine = identity()
        require(
            machine["logging_backend"]["name"] == "StdlibBackend", "unexpected logger"
        )
        root.mkdir(mode=0o700, parents=True)
        persist(
            root / "plan.json", dict(environment=machine, trials=plan(), memory=start)
        )
    else:
        require(
            json.loads((root / "plan.json").read_text())["trials"] == plan(),
            "changed plan",
        )
    rows = []
    for i, item in enumerate(plan()):
        mode = item["mode"]
        directory = root / f"{i:02}-{mode}"
        if not offline:
            require(identity() == machine, "environment changed")
            print(f"{i + 1}/8 {mode} round {item['round']}", flush=True)
            code = launch(directory, {"SCENARIO_FULL_MONITOR": mode}, initial=start)
            persist(directory / "exit.json", dict(code=code))
            require(
                code == 0 and identity() == machine,
                "trial failed or environment changed",
            )
        require(
            json.loads((directory / "exit.json").read_text())["code"] == 0,
            "failed exit",
        )
        row = trial(directory, item, offline=offline)
        rows.append(row)
        if not offline:
            persist(root / "summary.json", rows)
        print(json.dumps(row), flush=True)
    if offline:
        require(
            json.loads((root / "summary.json").read_text()) == rows, "summary differs"
        )
    require(
        all(r["checks"]["crossed"] for r in rows if r["mode"] == "held"),
        "history not crossed",
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--execute", action="store_true")
    group.add_argument("--verify", action="store_true")
    parser.add_argument("--runs-dir", type=Path)
    args = parser.parse_args()
    if not (args.execute or args.verify):
        print(json.dumps(plan(), indent=2))
        return
    if not args.runs_dir:
        parser.error("--runs-dir is required")
    os.umask(0o077)
    execute(args.runs_dir, args.verify)


if __name__ == "__main__":
    main()
