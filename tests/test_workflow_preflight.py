"""The two routes must also match the independent requirements."""

from copy import deepcopy
import json
import os
from pathlib import Path
import subprocess
import sys
import uuid

import pytest

from takler_test_suite.harness.runtime import EnvironmentBlocked, RunError
from takler_test_suite.paths import ROOT
from takler_test_suite.workflow.definitions import (
    Inputs,
    make_templates,
    normalized_digest,
    python_definition,
    takflow_definition,
    validate_graph,
)
from takler_test_suite.workflow.inputs import paired_runtime, select
from takler_test_suite.workflow.preview import check_previews, observe_effects


@pytest.mark.parametrize(
    ("api", "distribution", "expected"),
    [
        (9, "0.1.4", True),
        (10, "0.1.5", True),
        (9, "0.1.5", False),
        (10, "0.1.4", False),
        ("10", "0.1.5", False),
        (10.0, "0.1.5", False),
        (11, "0.1.5", False),
    ],
)
def test_workflow_requires_a_known_native_release(api, distribution, expected):
    assert paired_runtime(api, distribution) is expected


@pytest.fixture
def builders(tmp_path):
    pytest.importorskip("takflow")
    inputs = Inputs(tmp_path, Path("/opt/tools/child"), 6)
    templates = make_templates(inputs)
    try:
        flow, python = python_definition(inputs)
        takflow = takflow_definition(inputs)
        files = dict(python=python, takflow=takflow)
        yield inputs, flow, files, templates
    finally:
        inputs.templates.chmod(0o700)
        (inputs.templates / "shared").chmod(0o700)


def test_both_exports_checked_in_read_only_tree(builders):
    inputs, flow, files, templates = builders
    roots = {
        name: validate_graph(path.read_bytes(), inputs) for name, path in files.items()
    }
    assert roots["python"] == roots["takflow"]
    assert len(templates) == 9 and "shared/control.takler" in templates
    result = check_previews(inputs, flow, files, roots)
    assert result["files_unchanged"] and result["builder_unchanged"]
    assert not any(result["effects"].values())
    assert len(result["success"]["jobs"]) == 4
    assert {k: i["status"] for k, i in result["controls"]["python"].items()} == {
        key: ("unverified" if key in ("plugin", "dynamic") else "failed")
        for key in (
            "variable",
            "cycle",
            "outside",
            "dynamic",
            "script",
            "reference",
            "capacity",
            "plugin",
            "large",
            "command",
            "time",
        )
    }
    assert not (inputs.root / "jobs").exists() and flow.definition_generation is None


@pytest.mark.parametrize(
    "change",
    [
        "product",
        "order",
        "event",
        "range",
        "path",
        "tokens",
        "claim",
        "trigger",
        "time",
        "definition",
    ],
)
def test_consistent_but_wrong_graph_is_rejected(builders, change):
    inputs, flow, files, _ = builders
    data = json.loads(files["takflow"].read_text())
    root = data["root"]
    prepare, branches, merge = root["children"]
    left = branches["children"][0]
    if change == "product":
        root["user_parameters"][0]["value"] = "x"
    elif change == "order":
        branches["children"].reverse()
    elif change == "event":
        prepare["events"][0]["initial_value"] = True
    elif change == "range":
        prepare["meters"][0]["max_value"] = 200
    elif change == "path":
        merge["script_path"] = inputs.script("prepare")
    elif change == "tokens":
        left["in_limits"][0]["tokens"] = 2
    elif change == "claim":
        left["in_limits"][0]["limit_name"] = "another"
    elif change == "trigger":
        merge["trigger"] = "./branches/right == complete"
    elif change == "time":
        left["times"] = [dict(time="14:00")]
    elif change == "definition":
        merge["default_node_status"] = "complete"
    for doc in (data, deepcopy(data)):
        with pytest.raises((RunError, ValueError)):
            validate_graph(doc, inputs)


def test_private_directory_is_the_only_normalization(builders):
    inputs, _, files, _ = builders
    root = json.loads(files["python"].read_text())["root"]
    second = Inputs(inputs.root.parent / "separate", inputs.child, 6)
    moved = json.loads(json.dumps(root).replace(str(inputs.root), str(second.root)))
    assert normalized_digest(root, inputs) == normalized_digest(moved, second)
    moved["children"][0]["events"].clear()
    assert normalized_digest(root, inputs) != normalized_digest(moved, second)


def test_audit_finds_transient_writes_and_identity_generation(tmp_path):
    with observe_effects() as effects:
        path = tmp_path / "created-then-removed"
        path.write_text("test")
        path.unlink()
        uuid.uuid4()
    assert not list(tmp_path.iterdir())
    assert effects["writes"] >= 2 and effects["hooks"] == ["uuid4"]
    with observe_effects() as other:
        pass
    assert not any(other.values())


@pytest.mark.parametrize(
    ("name", "client", "transport", "expected"),
    [
        (None, "python", "grpc", "W01"),
        (None, "go", "http", "W07"),
        ("W02", "python", "grpc", "W02"),
        ("W12", "go", "http", "W12"),
        ("W01", "go", "http", None),
        ("W10", "go", "grpc", None),
        ("W13", "python", "grpc", None),
    ],
)
def test_explicit_pairing(name, client, transport, expected):
    if expected:
        assert select(name, client, transport)["id"] == expected
    else:
        with pytest.raises(EnvironmentBlocked):
            select(name, client, transport)


def test_missing_orvix_is_blocked_before_startup(tmp_path):
    env = {k: v for k, v in os.environ.items() if not k.startswith("SCENARIO_")}
    result = subprocess.run(
        [
            sys.executable,
            "-B",
            "run.py",
            "--runs-dir",
            str(tmp_path),
            "run",
            "EXE-004",
            "--profile",
            "local",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=15,
        env=env,
    )
    assert result.returncode == 1 and "environment_blocked" in result.stdout
    report = json.loads(next(tmp_path.glob("exe-004-*/report.json")).read_text())
    assert report["result"] == "environment_blocked" and "server" not in report
