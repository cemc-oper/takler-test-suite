"""Replay the S4 offline control from its frozen wheel installation with -I."""

import argparse
import asyncio
import hashlib
from importlib import metadata
import json
import os
from pathlib import Path
import platform
import sys
from tempfile import TemporaryDirectory
from zipfile import ZipFile

ASSETS = Path(__file__).resolve().parents[3] / "assets/recovery"
REFERENCE = json.loads((ASSETS / "s4.json").read_text())


def checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def verify(report):
    for key in ("release", "parameters"):
        if report.get(key) != REFERENCE[key]:
            raise ValueError(f"S4 {key} mismatch")
    if report.get("role") != "release" or not report.get("python"):
        raise ValueError("expected an installed release")
    if set(report["files"]) != REFERENCE["sha256"].keys():
        raise ValueError("wrong artifact set")
    for name, expected in REFERENCE["sha256"].items():
        item = report["files"][name]
        path = Path(item["path"])
        if (
            not path.is_absolute()
            or item["sha256"] != expected
            or checksum(path) != expected
        ):
            raise ValueError(f"changed S4 artifact: {name}")


def identify(root, orvix):
    import takflow
    import takler.client.service_client as client
    import takler.server.cli as service
    import takler.server.protocol.takler_pb2 as binding
    import takler_core_native as native
    from takler_core_native import takler_core_native as library

    if Path(sys.prefix).resolve() != root / "env":
        raise ValueError("use the isolated S4 interpreter")
    sys.path.insert(0, str(root / "suite/src"))
    import takler_test_suite.harness.runner as suite

    release = dict(REFERENCE["release"])
    distribution = metadata.distribution("takflow")
    release.update(
        api=native.SERVICE_API,
        native=metadata.version("takler-core-native"),
        python=platform.python_version(),
        takflow=json.loads(distribution.read_text("direct_url.json"))["vcs_info"][
            "commit_id"
        ],
    )
    paths = {
        "native": Path(library.__file__),
        "client": Path(client.__file__),
        "service": Path(service.__file__),
        "binding": Path(binding.__file__),
        "suite": Path(suite.__file__),
        "takflow": Path(takflow.__file__),
        "go": root / "takler_client",
        "query": root / "query_probe",
        "monitor": root / "monitor_probe",
        "orvix": orvix,
        "service_lock": root / "source/uv.lock",
        "native_lock": root / "source/native/Cargo.lock",
        "suite_lock": root / "suite/uv.lock",
        "go_lock": root / "go/go.sum",
        "state": ASSETS / "queued-v3.json",
        "commands": ASSETS / "commands.json",
    }
    for name in ("service", "native", "binding", "client", "takflow"):
        if not paths[name].resolve().is_relative_to(root / "env"):
            raise ValueError("unexpected module origin")
    for path in [
        *(root / "458-dist").glob("*.whl"),
        *(root / "458-sources").glob("*.tar"),
    ]:
        paths[path.name] = path
    # Verify the actual package, including modules loaded lazily by replay.
    for package, entry in (("takler", "service"), ("takler_core_native", "native")):
        (wheel,) = (root / "458-dist").glob(package + "-*.whl")
        site = next(p.parent for p in paths[entry].parents if p.name == package)
        with ZipFile(wheel) as archive:
            for name in archive.namelist():
                if name.startswith(package + "/") and not name.endswith("/"):
                    if (site / name).read_bytes() != archive.read(name):
                        raise ValueError(f"installed wheel differs: {name}")
    return {
        "role": "release",
        "release": release,
        "parameters": REFERENCE["parameters"].copy(),
        "python": sys.executable,
        "files": {
            k: {"path": str(p.resolve()), "sha256": checksum(p)}
            for k, p in paths.items()
        },
        "installed": sorted(f"{d.name}=={d.version}" for d in metadata.distributions()),
    }


async def replay(directory, report):
    from takler.protocol.commands import Command, REQUEST_TYPE_BY_COMMAND
    from takler.server import TaklerServer
    from takler.server.handlers import CommandHandlers

    cfg = report["parameters"]
    checkpoint = directory / "test.check"
    checkpoint.write_bytes((ASSETS / "queued-v3.json").read_bytes())
    doc = json.loads(checkpoint.read_bytes())
    rows = json.loads((ASSETS / "commands.json").read_bytes())
    if (
        doc["format_version"] != cfg["format_version"]
        or doc["secrets"]["job_passwords"]
        or doc["definition"]["root"]["flows"][0]["children"][0]["type_id"]
        != cfg["task_type"]
        or [row["command"] for row in rows] != cfg["commands"]
    ):
        raise ValueError("unexpected baseline input")
    server = TaklerServer(
        host=cfg["host"], port=cfg["port"], checkpoint_file=checkpoint
    )
    scheduler = server.scheduler
    try:
        manager = server.checkpoint_manager
        if not manager.restore():
            raise ValueError("S4 could not read its checkpoint")
        server.bunch._native_tree.flush()
        scheduler.last_checkpoint_at = manager.last_checkpoint_at
        scheduler.restore_summary = manager.restore_summary
        scheduler.version_store.rebuild(state_version=scheduler.query_changes.revision)
        task = server.bunch.find_node(cfg["node"])
        handle = CommandHandlers(scheduler).handle
        limit = server.bunch.find_flow("sample").find_limit("quota")
        for row in rows:
            op = Command(row["command"])
            inputs = dict(row["request"])
            if inputs.get("attempt_id") == "$attempt":
                if not task.attempt_id or limit.value != cfg["quota"]:
                    raise ValueError("missing original binding or holder")
                inputs["attempt_id"] = task.attempt_id
            reply = await handle(op, REQUEST_TYPE_BY_COMMAND[op](**inputs))
            if reply.model_dump(mode="json") != row["response"]:
                raise ValueError(f"legacy response drift: {op}")
        if limit.value or task.state.node_status.name != "complete":
            raise ValueError("unexpected settlement")
    finally:
        scheduler.query_service.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("orvix", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    report = identify(args.root.resolve(), args.orvix.resolve())
    verify(report)
    with TemporaryDirectory(dir=args.output.parent) as directory:
        asyncio.run(replay(Path(directory), report))
    with args.output.open("x") as stream:
        json.dump(report, stream, indent=2)


if __name__ == "__main__":
    main()
