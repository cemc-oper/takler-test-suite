"""Run installed S5 and S6 query crossings with one fixed Go client."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import subprocess
import sys

from ...paths import ROOT
from ..installation import artifact
from ..runtime import require
from .compatibility import CELLS, IDENTIFY, monitor_pair, run_query

PAIRS = {
    key: c for key, c in CELLS.items() if c.language == "python" or c.client == "new"
}
CASES = ("QRY-002", "QRY-003", "WIRE")


def builds(tools, control):
    result = {}
    for name, paths in tools.items():
        python = paths["python"]
        observed = json.loads(
            subprocess.check_output([python, "-IB", "-c", IDENTIFY], timeout=20)
        )
        expected = "0.1.5" if name == "old" else "0.1.6"
        require(
            monitor_pair(observed) and observed["distribution"] == expected,
            "Wrong service version",
        )
        require(
            Path(observed["source"]).is_relative_to(python.parent.parent),
            "Source shadow",
        )
        manifest = json.loads(paths["manifest"].read_text())
        require(
            manifest["packages"]["takler_core_native"]["version"] == expected,
            "Wrong wheel set",
        )
        if name == "old":
            require(
                manifest["packages"]["takler"]["version"]
                == control["distributions"]["takler"],
                "Wrong archived main wheel",
            )
        else:
            require(
                manifest["packages"]["takler_core_native"]["library_sha256"]
                == observed["native"],
                "Wrong candidate library",
            )
        for key in ("cli", "probe", "monitor"):
            binary = paths[key]
            require(
                artifact(binary)["sha256"] == control["files"]["s5/bin/" + binary.name],
                "Go build changed",
            )
        entries = {
            k: python.with_name(k)
            for k in ("takler-client-py", "takler-server", "takler-tui")
        }
        observed["files"] = {
            k: artifact(path) for k, path in {**paths, **entries}.items()
        }
        result[name] = observed
    return result


def installation(root, manifest):
    return dict(
        python=root / "env/bin/python",
        cli=root / "takler_client",
        probe=root / "query_probe",
        monitor=root / "monitor_probe",
        manifest=manifest,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--s5", nargs=2, type=Path, required=True, metavar=("INSTALL", "MANIFEST")
    )
    parser.add_argument(
        "--s6", nargs=2, type=Path, required=True, metavar=("INSTALL", "MANIFEST")
    )
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--jobs", type=int, default=1)
    parser.add_argument("--cell", choices=PAIRS)
    args = parser.parse_args()
    tools = {"old": installation(*args.s5), "new": installation(*args.s6)}
    root = args.runs_dir.resolve()
    require(not root.is_relative_to(ROOT), "Keep installed evidence outside the suite")
    if args.cell:
        cell = PAIRS[args.cell]
        require(
            Path(sys.executable) == tools[cell.client]["python"], "Wrong client process"
        )
        if args.case == "WIRE":
            from .package_wire import run

            return run(root / args.cell, cell, tools)
        return run_query(root / args.cell, cell, tools, args.case)
    root.mkdir(mode=0o700)
    control = json.loads(args.control.read_text())
    before = builds(tools, control)
    (root / "builds.json").write_text(json.dumps(before, indent=2))

    def run_one(name):
        target = root / name
        target.mkdir(mode=0o700)
        python = tools[PAIRS[name].client]["python"]
        with (target / "process.log").open("wb") as stream:
            code = subprocess.run(
                [python, "-IB", "-m", __spec__.name, *sys.argv[1:], "--cell", name],
                cwd=ROOT,
                stdout=stream,
                stderr=subprocess.STDOUT,
            ).returncode
        print(name, code, flush=True)
        return name, code

    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        codes = dict(pool.map(run_one, PAIRS))
    (root / "exit.json").write_text(json.dumps(codes, indent=2))
    require(
        before == builds(tools, control), "Installed builds changed during the matrix"
    )
    return int(any(codes.values()))


if __name__ == "__main__":
    os.umask(0o077)
    sys.exit(main())
