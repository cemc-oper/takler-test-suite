"""Print the serial CAP-005 plan. Only --execute launches the full-size trials."""

import argparse
import json
import os
import signal
import subprocess
import sys
from pathlib import Path

from takler_test_suite.paths import ROOT

from .environment import environment
from .report import compare, summary
from .samples import load

CONFIGURATIONS = (
    ("post-busy", "base"),
    ("post-busy", "checkpoint"),
    ("post-flash", "base"),
    ("post-flash", "requeue"),
    ("eps-force", "base"),
    ("eps-progress", "base"),
    ("eps-reads", "base"),
)


def trials(level, window=None):
    return [
        dict(level=level, window=name, variant=variant, round=i, warmup=i == 0)
        for i in range(4)
        for name, variant in CONFIGURATIONS
        if window is None or window == name
    ]


def run_trial(root, item):
    env = dict(os.environ)
    env.pop("SCENARIO_REPLAY_FAULT", None)
    env.update(
        SCENARIO_REPLAY_WINDOW=item["window"],
        SCENARIO_REPLAY_VARIANT=item["variant"],
        SCENARIO_REPLAY_LEVEL=item["level"],
    )
    command = [
        sys.executable,
        "-B",
        "run.py",
        "--runs-dir",
        str(root),
        "run",
        "CAP-005",
        "--profile",
        "local",
    ]
    with subprocess.Popen(
        command, cwd=ROOT, env=env, start_new_session=True
    ) as process:
        try:
            return process.wait(timeout=900)
        except (KeyboardInterrupt, subprocess.TimeoutExpired):
            process.send_signal(signal.SIGINT)
            try:
                process.wait(timeout=150)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            raise


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--execute",
        action="store_true",
        help="Run 106,300-leaf windows with real 60-second schedules",
    )
    parser.add_argument("--runs-dir", type=Path)
    parser.add_argument("--level", choices=("INFO", "WARNING"), default="INFO")
    parser.add_argument(
        "--window", choices=sorted({name for name, _ in CONFIGURATIONS})
    )
    args = parser.parse_args(argv)
    plan = trials(args.level, args.window)
    inputs, _, _ = load()
    if not args.execute:
        print(json.dumps(plan, indent=2))
        return 0
    if args.runs_dir is None:
        parser.error("--execute needs a new private --runs-dir")
    root = args.runs_dir.resolve()
    if root.exists() or root.is_relative_to(ROOT):
        parser.error("choose a new runs directory outside the checkout")
    os.umask(0o077)
    root.mkdir(mode=0o700, parents=True)
    machine = environment()
    (root / "plan.json").write_text(
        json.dumps(dict(environment=machine, inputs=inputs, trials=plan), indent=2)
        + "\n"
    )
    failed = False
    rows = []
    for i, item in enumerate(plan):
        if environment() != machine or load()[0] != inputs:
            raise RuntimeError("Version, environment or input changed during baseline")
        group = root / f"{i:02d}-{item['window']}-{item['variant']}"
        print(f"Trial {i + 1}/{len(plan)}: {item}", flush=True)
        status = run_trial(group, item)
        failed |= status != 0
        reports = list(group.glob("cap-005-*/report.json"))
        if len(reports) != 1:
            raise RuntimeError("Missing trial report")
        run = reports[0].parent
        rows.append(dict(summary(run), round=item["round"], warmup=item["warmup"]))
        failed |= rows[-1]["performance"]["status"] == "unverified"
        aggregate = compare(rows)
        aggregate.update(planned=len(plan), complete=len(rows) == len(plan))
        temporary = root / "summary.tmp"
        temporary.write_text(json.dumps(aggregate, indent=2) + "\n")
        temporary.replace(root / "summary.json")
        if not all(rows[-1]["cleanup"].values()):
            raise RuntimeError("Unsafe to continue after failed cleanup")
        recorded = json.loads((run / "environment.json").read_bytes())
        if (
            recorded["environment"] != machine
            or json.loads((run / "inputs.json").read_bytes()) != inputs
            or any(recorded[key] != item[key] for key in ("level", "window", "variant"))
        ):
            raise RuntimeError("Trial differs from frozen configuration")
    if (
        any(t["variant"] == "checkpoint" for t in plan)
        and aggregate["observed_checkpoint_windows"] < 3
    ):
        failed = True
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
