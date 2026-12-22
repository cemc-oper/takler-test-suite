"""S5 and S6 share the service API and one unchanged Go control."""

from copy import deepcopy
import json

import pytest

from takler_test_suite.harness.monitoring.package_matrix import PAIRS
from takler_test_suite.harness.monitoring.package_report import (
    check_builds,
    process_check,
)
from takler_test_suite.harness.runtime import RunError


def test_cross_all_python_pairs_and_run_the_same_go_executable_once():
    assert len(PAIRS) == 12
    for server in ("old", "new"):
        for wire in ("grpc", "http"):
            assert {
                (c.client, c.language)
                for c in PAIRS.values()
                if c.server == server and c.transport == wire
            } == {("old", "python"), ("new", "python"), ("new", "go")}


@pytest.fixture
def pair():
    control = {
        "targets": {
            "3.14": {"packages": {"takler_core_native": {"library_sha256": "s5"}}}
        },
        "files": {
            "s5/bin/takler_client": "cli",
            "s5/bin/query_probe": "probe",
            "s5/bin/monitor_probe": "monitor",
        },
    }
    builds = {}
    for label in ("old", "new"):
        old = label == "old"
        builds[label] = dict(
            monitor=True,
            recovery=True,
            api=10,
            native="s5" if old else "s6",
            distribution="0.1.5" if old else "0.1.6",
            summary_api=None if old else 1,
            files={k: dict(sha256=k) for k in ("cli", "probe", "monitor")},
        )
    return builds, control


@pytest.mark.parametrize(
    "key", ["cli", "probe", "monitor", "summary_api", "distribution", "native"]
)
def test_reject_mixed_builds(pair, key):
    builds, control = pair
    check_builds(builds, control)
    changed = deepcopy(builds)
    if key in ("cli", "probe", "monitor"):
        changed["new"]["files"][key]["sha256"] = "other"
    else:
        changed["new"][key] = builds["old"][key]
    with pytest.raises(RunError):
        check_builds(changed, control)


def test_reject_fallback_in_an_installed_combined_cell(pair, tmp_path):
    builds, _ = pair
    cell = PAIRS["old-new-python-grpc"]
    builds["old"]["files"]["takler-server"] = {"path": "server"}
    client = builds["new"]["files"]
    client.update(python="new", manifest="wheel")
    life = dict(
        passed=True,
        cleanup_verified=True,
        forced=False,
        program="server",
        native_sha256="s5",
    )
    (tmp_path / "service-1-lifecycle.json").write_text(json.dumps(life))
    probe = dict(
        program="new",
        inputs=dict(manifest="wheel"),
        published=True,
        packages={"takler_core_native": {"library": {"sha256": "s6"}}},
    )

    def save(fallback):
        with (tmp_path / "receiver.jsonl").open("w") as stream:
            for pages in (2, 1):
                query = dict(receiver="combined", pages=pages, fallback=fallback)
                print(json.dumps(dict(probe=dict(probe, query=query))), file=stream)

    save(0)
    process_check(tmp_path, cell, "QRY-002", builds)
    save(1)
    with pytest.raises(RunError, match="receipt"):
        process_check(tmp_path, cell, "QRY-002", builds)
