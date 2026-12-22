"""Cross real installed v1 and candidate builds. Each cell owns its processes."""

import argparse
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from itertools import product
import json
import os
from pathlib import Path
import subprocess
import sys

from ...paths import ROOT
from ..catalog import load_catalog
from ..loader import load_entry
from ..probe import Probe
from ..runner import execute
from ..pairing import monitor_pair as monitor_pair
from ..runtime import require
from ..security import secure
from .qualification import CONFIG, digest


@dataclass(frozen=True)
class Cell:
    server: str
    client: str
    language: str
    transport: str

    @property
    def name(self):
        return "-".join((self.server, self.client, self.language, self.transport))


VERSIONS = ("old", "new")
CELLS = {
    c.name: c
    for c in (
        Cell(*values)
        for values in product(VERSIONS, VERSIONS, ("python", "go"), ("grpc", "http"))
    )
}
CASES = ("QRY-002", "QRY-003", "WIRE")
CAPABILITIES = {
    "kind": "capabilities",
    "schema_version": 1,
    "snapshot": True,
    "detail": True,
    "since": True,
    "max_page_nodes": 2048,
    "max_decoded_page_bytes": 262144,
    "max_chunk_bytes": 65536,
    "full_snapshot_v1": True,
}
IDENTIFY = """
import hashlib, importlib.metadata, json
from pathlib import Path
import takler
import takler_core_native as native
from takler.client import TaklerServiceClient

source = Path(takler.__file__).parent
binary = Path(native.takler_core_native.__file__)
summary = getattr(native, "SUMMARY_API", None)
if summary is not None:
    from takler._native.capabilities import supports_summary
    if not supports_summary(native):
        raise RuntimeError("Invalid summary receiver")
def checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()
print(json.dumps(dict(
    source=str(source), service=checksum(source/'server'/'cli.py'),
    client=checksum(source/'client'/'service_client.py'),
    monitor=hasattr(TaklerServiceClient, 'open_monitor'),
    recovery=hasattr(TaklerServiceClient, 'recovery'),
    native=checksum(binary), api=native.SERVICE_API, summary_api=summary,
    distribution=importlib.metadata.version("takler-core-native"),
)))
"""


def identify(binary, version):
    info = json.loads(
        subprocess.check_output(
            [binary, "-I", "-B", "-c", IDENTIFY], text=True, timeout=15
        )
    )
    require(info["monitor"] is (version == "new"), "wrong client installation")
    if version == "old":
        for key in ("api", "native"):
            require(info[key] == CONFIG["baseline"][key], "legacy native build changed")
    else:
        require(monitor_pair(info), "wrong candidate native API")
    return info


def build_paths(legacy):
    current = Path(sys.executable).absolute().parent
    return {
        "old": {
            "python": legacy / "venv/bin/python",
            "cli": legacy / "takler_client",
            "probe": legacy / "query_probe",
        },
        "new": {
            "python": current / "python",
            "cli": Path(os.environ["SCENARIO_GO_CLIENT"]),
            "probe": Path(os.environ["SCENARIO_GO_PROBE"]),
            "monitor": Path(os.environ["SCENARIO_GO_MONITOR"]),
        },
    }


def builds(legacy):
    found = {}
    for version, tools in build_paths(legacy).items():
        for binary in tools.values():
            require(
                binary.is_absolute() and os.access(binary, os.X_OK), "missing binary"
            )
        info = identify(tools["python"], version)
        directory = tools["python"].parent
        binaries = {
            **tools,
            "server_entry": directory / "takler-server",
            "client_entry": directory / "takler-client-py",
        }
        info["binaries"] = {
            key: {"path": str(path), "sha256": digest(path)}
            for key, path in binaries.items()
        }
        found[version] = info
    for name in ("cli", "probe"):
        require(
            found["old"]["binaries"][name]["sha256"]
            != found["new"]["binaries"][name]["sha256"],
            "two labels use one Go binary",
        )
    return found


def audit(service):
    return [
        json.loads(line)
        for line in (service.directory / "audit.jsonl").read_text().splitlines()
    ]


def configure(service, cell, tools, *, tls=False):
    # The harness owns the fixture writer. The server, CLI, job callbacks and
    # probe use explicit executable paths and fresh, non-inheriting environments.
    service.bin = tools[cell.server]["python"].parent
    client = tools[cell.client]
    service.probe_python = str(client["python"])
    service.probe_manifest = client.get("manifest")
    service.client_bin = (
        client["cli"]
        if cell.language == "go"
        else client["python"].with_name("takler-client-py")
    )
    os.environ["SCENARIO_GO_PROBE"] = str(client["probe"])
    service.env["PATH"] = f"{client['python'].parent}:/usr/bin:/bin"
    service.env["PYTHONDONTWRITEBYTECODE"] = "1"
    secure(service.evidence, service, tls=tls)


def check_capabilities(doc):
    require(
        json.dumps(doc, sort_keys=True) == json.dumps(CAPABILITIES, sort_keys=True),
        "changed v1 capabilities",
    )


def run_query(directory, cell, tools, name):
    case = load_catalog(ROOT / "catalog.toml")[name]
    scenario = load_entry(case.entry)

    class Entry:
        @staticmethod
        def prepare(evidence, service):
            evidence.report["compatibility"] = cell.name
            configure(service, cell, tools)

        @staticmethod
        def run(evidence, service):
            with Probe(evidence, service) as probe:
                capabilities = probe.ok(
                    "raw",
                    document={"kind": "capabilities_request", "schema_version": 1},
                )
                check_capabilities(capabilities)
                evidence.write_json("v1-capabilities.json", capabilities)
            scenario.run(evidence, service)
            require(
                not any(row["command"].startswith("monitor") for row in audit(service)),
                "v1 request unexpectedly opened a monitor",
            )

    return execute(case, "local", directory, cell.transport, cell.language, entry=Entry)


def run_one(options, name):
    directory = options.runs_dir / name
    directory.mkdir(mode=0o700)
    argv = [
        sys.executable,
        "-B",
        "-m",
        __spec__.name,
        "--legacy-dir",
        str(options.legacy_dir),
        "--runs-dir",
        str(directory),
        "--case",
        options.case,
        "--cell",
        name,
    ]
    with (directory / "process.log").open("wb") as log:
        status = subprocess.run(argv, cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    (directory / "exit.json").write_text(json.dumps({"returncode": status.returncode}))
    print(options.case, name, status.returncode, flush=True)
    return status.returncode


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy-dir", type=Path, required=True)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, required=True)
    parser.add_argument("--jobs", type=int, choices=range(1, 5), default=1)
    parser.add_argument("--cell", choices=CELLS)
    args = parser.parse_args()
    os.umask(0o077)
    args.legacy_dir = args.legacy_dir.resolve()
    directory = args.runs_dir = args.runs_dir.resolve()
    require(not directory.is_relative_to(ROOT), "use private storage outside checkout")
    if args.cell:
        cell = CELLS[args.cell]
        tools = build_paths(args.legacy_dir)
        if args.case == "WIRE":
            from .compatibility_wire import run_wire

            return run_wire(directory, cell, tools)
        return run_query(directory, cell, tools, args.case)
    directory.mkdir(mode=0o700, parents=True)
    initial = builds(args.legacy_dir)
    (directory / "builds.json").write_text(json.dumps(initial, indent=2))
    with ThreadPoolExecutor(max_workers=args.jobs) as pool:
        results = list(pool.map(lambda name: run_one(args, name), CELLS))
    require(builds(args.legacy_dir) == initial, "executables changed during run")
    return int(any(results))


if __name__ == "__main__":
    raise SystemExit(main())
