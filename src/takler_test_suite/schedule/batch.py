"""Preview the fixed CAP-006 matrix. Only --execute starts owned processes."""

import argparse
import json
import os
from pathlib import Path
import signal
import subprocess
import sys

from ..paths import ROOT
from .metrics import LIMITS
from .plan import BURSTS, DIAGNOSTICS, WINDOWS, fingerprint, inputs
from .provenance import environment
from .report import assess, verdict

MATRIX = ("idle", "chain", "clock", "limit", *BURSTS, "mixed", "faults")


def trials(window=None):
    if window is not None and window not in WINDOWS:
        raise ValueError("unknown window")
    if window == "smoke" or window in DIAGNOSTICS:
        return [dict(window=window, round=0, warmup=False)]
    return [
        dict(window=name, round=i, warmup=i == 0)
        for i in range(4)
        for name in MATRIX
        if window is None or name == window
    ]


def configuration(window=None):
    plan = trials(window)
    return dict(
        scope=window or "matrix",
        trials=plan,
        limits=LIMITS,
        hashes={w: fingerprint(inputs(w)) for w in sorted({t["window"] for t in plan})},
    )


def group(root, index, item):
    return root / f"{index:02d}-{item['window']}"


def persist(path, data):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, indent=2, allow_nan=False) + "\n")
    temporary.replace(path)


def launch(directory, window):
    env = dict(
        os.environ, SCENARIO_SCHEDULE_WINDOW=window, SCENARIO_SCHEDULE_TIMING="on"
    )
    command = [
        sys.executable,
        "-B",
        "run.py",
        "--runs-dir",
        str(directory),
        "run",
        "CAP-006",
        "--profile",
        "local",
    ]
    with subprocess.Popen(
        command, env=env, cwd=ROOT, start_new_session=True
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


def execute(root, spec):
    root = root.resolve()
    if root.exists() or root.is_relative_to(ROOT):
        raise ValueError("use a new private directory outside the checkout")
    machine = environment()
    if machine["logging_backend"]["name"] != "StdlibBackend":
        raise ValueError("CAP-006 requires standard-library logging")
    root.mkdir(mode=0o700, parents=True)
    persist(root / "batch.json", dict(environment=machine, **spec))
    rows = []
    plan = spec["trials"]
    for i, item in enumerate(plan):
        if (
            environment() != machine
            or fingerprint(inputs(item["window"])) != spec["hashes"][item["window"]]
        ):
            raise RuntimeError("environment or configuration changed")
        directory = group(root, i, item)
        print(
            f"CAP-006 {i + 1}/{len(plan)}  {item['window']}  round {item['round']}",
            flush=True,
        )
        code = launch(directory, item["window"])
        persist(directory / "exit.json", dict(code=code))
        paths = list(directory.glob("cap-006-*"))
        if len(paths) != 1:
            raise RuntimeError("missing or duplicate trial")
        trial, _ = assess(paths[0], item, machine, code)
        rows.append(trial)
        summary = verdict(rows, plan)
        persist(root / "summary.json", summary)
        print(
            f"{trial['result']}  {trial.get('problem', '')}  matched {trial.get('matched', 0)}",
            flush=True,
        )
        if not trial["cleanup"]:
            raise RuntimeError("could not verify cleanup")
        if trial.get("problem") == "environment" or environment() != machine:
            raise RuntimeError("changed environment")
    return int(summary["result"] != "pass")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--execute", action="store_true")
    parser.add_argument("--runs-dir", type=Path)
    parser.add_argument("--window", choices=WINDOWS)
    args = parser.parse_args(argv)
    spec = configuration(args.window)
    if not args.execute:
        print(json.dumps(spec, indent=2))
        return 0
    if not args.runs_dir:
        parser.error("--execute requires a new private --runs-dir")
    os.umask(0o077)
    return execute(args.runs_dir, spec)


if __name__ == "__main__":
    raise SystemExit(main())
