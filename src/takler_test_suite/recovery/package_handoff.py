"""Bind the API 10 handoff to two independently verified installations."""

import json
import os
from pathlib import Path
import subprocess
import sys

from ..harness.monitoring.package_matrix import builds, installation
from ..harness.monitoring.package_report import check_builds, read
from ..harness.runtime import EnvironmentBlocked, require


def setting(name):
    path = Path(os.environ.get(name, ""))
    if not path.is_absolute() or not path.is_dir():
        raise EnvironmentBlocked(f"Set {name} to an absolute directory")
    return path.resolve()


def installations():
    media = setting("SCENARIO_S6_MEDIA")
    current = Path(sys.executable).absolute()
    paths = {
        "old": installation(
            setting("SCENARIO_S5_DIR"), media / "rollback/s5/wheels/3.14/manifest.json"
        ),
        "new": installation(
            current.parents[2], media / "linux-x86_64/3.14/manifest.json"
        ),
    }
    require(
        paths["new"]["python"] == current
        and paths["old"]["python"].parent != current.parent,
        "Use the dedicated S6 and S5 environments",
    )
    for k, name in (("cli", "CLIENT"), ("probe", "PROBE"), ("monitor", "MONITOR")):
        require(
            str(paths["new"][k]) == os.environ.get("SCENARIO_GO_" + name),
            "Unexpected Go command",
        )
    return paths


def verify_pair(pair, checkout):
    """Recheck the receipts against the operator's checkout, never a run-supplied program."""
    old = read(checkout / "native/tests/s5-release.json")
    pins = read(checkout / "native/tests/s6-release.json")
    require(set(pair) == {"old", "new"}, "Incomplete release pair")
    check_builds(pair, old)
    for side, release in (("old", "S5"), ("new", "S6")):
        doc = pair[side]
        files = doc["files"]
        receipt = doc["verified"]
        installed = receipt["installed"]
        core = installed["takler_core_native"]
        program = Path(files["python"]["path"])
        prefix = program.parent.parent
        require(
            receipt["index"] == pins["index_sha256"]
            and receipt["commit"] == pins["commit"]
            and receipt["python"].startswith("3.14.")
            and set(installed) == {"takler", "takler_core_native"}
            and doc["api"] == 10
            and doc["recovery"] is True
            and core["version"] == doc["distribution"]
            and core["library_sha256"] == doc["native"]
            and files["manifest"]["sha256"] == pins["targets"]["3.14"][release]
            and Path(installed["takler"]["origin"]).parent == Path(doc["source"])
            and Path(doc["source"]).is_relative_to(prefix)
            and all(
                Path(files[k]["path"]) == program.with_name(k)
                for k in ("takler-server", "takler-client-py", "takler-tui")
            ),
            "Mismatched S5/S6 installed release",
        )
    require(
        pair["old"]["source"] != pair["new"]["source"]
        and pair["old"]["verified"]["installed"]["takler"]["version"]
        == old["distributions"]["takler"]
        and pair["new"]["verified"]["installed"]["takler"]["version"].endswith(
            "+g" + pins["commit"][:9]
        ),
        "Wrong main package",
    )


def identify_pair(tools):
    checkout = setting("SCENARIO_S6_CHECKOUT")
    media = setting("SCENARIO_S6_MEDIA")
    require(tools == installations(), "Changed release paths")
    records = {}
    for name, role in (("old", "s5-service"), ("new", "native")):
        records[name] = json.loads(
            subprocess.check_output(
                [
                    tools[name]["python"],
                    "-IB",
                    checkout / "scripts/check_offline_release.py",
                    media,
                    "--installed",
                    role,
                ],
                timeout=60,
            )
        )
    observed = builds(tools, read(checkout / "native/tests/s5-release.json"))
    for name, record in records.items():
        observed[name]["verified"] = record
    verify_pair(observed, checkout)
    return observed


def pins(service, source, target):
    def manifest(side):
        data = service.pair[side]["files"]["manifest"]
        path = service.installed[side]["manifest"]
        require(str(path) == data["path"], "Changed manifest path")
        return path, data["sha256"]

    left, source_build = manifest(source)
    right, target_build = manifest(target)
    return dict(
        source_api=10,
        target_api=10,
        source_manifest=left,
        source_build=source_build,
        target_manifest=right,
        target_build=target_build,
    )
