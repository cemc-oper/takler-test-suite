"""Verify isolated Python benchmark roles before and after a measurement."""

import argparse
from importlib import metadata
import json
from pathlib import Path
import runpy
import subprocess
import sys

from .installation import PACKAGES, artifact, capture, verify_install
from .installed_runtime import inventory
from .pairing import installed_release
from .runtime import require

MAIN, CORE, LEGACY = PACKAGES
ROLES = {
    "s5-pure": (MAIN,),
    "s5-standalone": (MAIN, LEGACY),
    "s5-core": (MAIN, CORE),
    "s5-full": PACKAGES,
    "s6-pure": (MAIN,),
    "s6-standalone": (MAIN, LEGACY),
    "s6-combined": (MAIN, CORE),
    "s5-server": (MAIN, CORE),
    "s6-server": (MAIN, CORE),
}
RECEIVERS = {
    "s6-pure": "python",
    "s6-combined": "combined",
    "s6-standalone": "standalone",
}


def sources(role, old, new):
    return {
        name: old if role.startswith("s5-") or name == LEGACY else new
        for name in ROLES[role]
    }


def occupied(name):
    dist = metadata.distribution(name)
    members = set()
    for item in dist.files:
        if "__pycache__" not in item.parts and item.suffix != ".pyc":
            path = Path(dist.locate_file(item)).resolve(strict=True)
            require(
                path.is_relative_to(sys.prefix) and path.is_file(),
                "External installed file",
            )
            members.add(path)
    return sum(path.stat().st_size for path in members)


def probe(role, old, new, fixture):
    # Client environments deliberately have no dependency on the test suite.
    import takler

    manifests = sources(role, old, new)
    receiver = RECEIVERS.get(role)
    client = None
    server = role.endswith("-server")
    if receiver:
        source = runpy.run_path(str(fixture))
        page = source["PageSource"]()
        client = source["QueryClient"](page)
        view = client.read_snapshot()
        require(
            view.ordered_paths == ("/", "/流", "/流/任务") and page.calls == 1,
            "Wrong reference read",
        )
    elif server:
        require(installed_release().service == 10, "Wrong service API")
    inputs = {"fixture": fixture}
    record = capture("server" if server else "client", inputs=inputs, client=client)
    receipts = verify_install(
        record,
        program=sys.executable,
        inputs=inputs,
        manifests=manifests,
        receiver=receiver,
        native_required=receiver in {"standalone", "combined"},
    )
    site = Path(takler.__file__).resolve().parent.parent
    sizes = {}
    for name, path in manifests.items():
        wheel = path.parent / receipts[name]["wheel"]["wheel"]
        inventory(site, name, wheel)
        sizes[name] = dict(wheel=wheel.stat().st_size, installed=occupied(name))
    other = {
        d.name: d.version
        for d in metadata.distributions()
        if d.name.lower().replace("-", "_") not in PACKAGES
    }
    return dict(
        role=role,
        probe=record,
        receipts=receipts,
        sizes=sizes,
        dependencies=other,
        cli=artifact(Path(sys.executable).with_name("takler-client-py")),
    )


def validate(records):
    require(set(records) == set(ROLES), "Missing package environment")
    require(
        len({r["probe"]["prefix"] for r in records.values()}) == len(ROLES),
        "Shared benchmark environment",
    )
    for name, r in records.items():
        server = name.endswith("-server")
        control = records["s5-server" if server else "s5-pure"]
        expected = RECEIVERS.get(name)
        require(
            r["role"] == name
            and set(r["receipts"]) == set(ROLES[name])
            and r["dependencies"] == control["dependencies"]
            and r["probe"]["program"]["sha256"]
            == control["probe"]["program"]["sha256"],
            "Installed dependencies differ",
        )
        for key, source in sources(name, "s5-core", "s6-combined").items():
            if key == LEGACY:
                source = "s5-standalone"
            require(
                r["receipts"][key]["manifest"]
                == records[source]["receipts"][key]["manifest"],
                "Mixed build inputs",
            )
        if CORE in r["receipts"]:
            require(
                r["receipts"][CORE]["wheel"]["version"]
                == ("0.1.5" if name.startswith("s5-") else "0.1.6"),
                "Wrong Core version",
            )
        require(
            r["probe"]["query"]
            == dict(receiver=expected, pages=int(bool(expected)), fallback=0),
            "Unexpected reference receiver",
        )


def check_short(receipt, usage, installation, operation, attempt=None):
    installed = installation["probe"]
    modules = receipt["modules"]
    require(
        receipt["begin_boot_ns"] < receipt["end_boot_ns"]
        and receipt["pid"] == usage["pid"]
        and receipt["operation"] == operation
        and receipt["attempt"] == attempt
        and receipt["executable"] == installed["program"]["path"]
        and usage["wall_ns"] == usage["end"] - usage["begin"] > 0
        and usage["cpu_s"] > 0
        and usage["rss_kib"] > 0,
        "Wrong command receipt",
    )
    if operation in PACKAGES:
        require(
            receipt["command"] == operation and operation in modules, "Wrong import"
        )
        if operation != MAIN:
            require(f"{operation}.{operation}" in modules, "Missing native import")
    else:
        require(
            receipt["command"] == installation["cli"]["path"]
            and "takler.client._console" in modules,
            "Wrong CLI",
        )
    native = {
        name.split(".")[0] for name in modules if name.split(".")[0] in (LEGACY, CORE)
    }
    require(
        native == ({operation} if operation in (LEGACY, CORE) else set()),
        "Unexpected native load",
    )
    for module, filename in modules.items():
        package = module.split(".")[0]
        site = Path(installed["packages"][package]["site"])
        require(
            ".." not in Path(filename).parts
            and Path(filename).is_relative_to(site / package),
            "Command imported a different installation",
        )


def matrix(paths, old, new, fixture):
    require(set(paths) == set(ROLES), "Wrong installation roles")
    script = """
import sys
sys.path.insert(0,sys.argv[1])
from takler_test_suite.harness.benchmark_install import probe
import json
from pathlib import Path
print(json.dumps(probe(sys.argv[2],*map(Path,sys.argv[3:]))))
"""
    records = {}
    for name, python in paths.items():
        raw = subprocess.check_output(
            [
                python,
                "-IB",
                "-c",
                script,
                Path(__file__).resolve().parents[2],
                name,
                old,
                new,
                fixture,
            ],
            timeout=30,
        )
        records[name] = json.loads(raw)
    validate(records)
    return records


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("paths", "old", "new", "fixture"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    result = matrix(
        json.loads(args.paths.read_bytes()), args.old, args.new, args.fixture
    )
    print(json.dumps(result, sort_keys=True, indent=2))
