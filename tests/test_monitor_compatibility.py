"""Every release direction has a denominator; a v1 view cannot count as full."""

from copy import deepcopy
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest
from takler.protocol.full_snapshot_codec import GROUP_KEYS, unpack_node

from takler_test_suite.harness.monitoring.compatibility import (
    CAPABILITIES,
    CELLS,
    Cell,
    check_capabilities,
    configure,
)
from takler_test_suite.harness.monitoring.compatibility_report import (
    stable_output,
    strict_result,
)
from takler_test_suite.harness.monitoring.compatibility_wire import (
    GROUPS,
    LEAF,
    SCOPE,
    SELECTION,
    WIDE,
    compare_capture,
)
from takler_test_suite.harness.runtime import RunError


def test_matrix_preserves_distinct_server_command_and_probe_versions(
    tmp_path, monkeypatch
):
    assert len(CELLS) == 16
    tools = {
        name: {
            role: tmp_path / name / "bin" / role for role in ("python", "cli", "probe")
        }
        for name in ("old", "new")
    }
    monkeypatch.setenv("SCENARIO_GO_PROBE", "")
    for cell in CELLS.values():
        directory = tmp_path / cell.name
        directory.mkdir()
        service = SimpleNamespace(
            evidence=SimpleNamespace(directory=directory),
            directory=directory,
            security={},
            env={},
        )
        configure(service, cell, tools)
        assert service.bin.parent.name == cell.server
        assert service.client_bin.parent.parent.name == cell.client
        assert service.probe_python == str(tools[cell.client]["python"])
        assert service.client_bin.name == (
            "cli" if cell.language == "go" else "takler-client-py"
        )


@pytest.mark.parametrize(
    "change", [{"monitor_v1": True}, {"since": 1}, {"max_page_nodes": 2049}]
)
def test_wrong_capability_shape(change):
    check_capabilities(CAPABILITIES)
    with pytest.raises(RunError):
        check_capabilities(CAPABILITIES | change)


def test_original_output_compared_with_only_ephemeral_fields_removed():
    summary = "# summary as_of=2026-12-18T12:00:00Z\n|- first [unknown]\n"
    old = dict(
        show=dict(out=summary, err="", code=0),
        sync=dict(out="# revision=2 session=old\n" + summary, err="", code=0),
        denied=dict(out="", err="denied by 127.0.0.1:50001", code=1),
        missing=dict(out="", err="resource_exhausted", code=3),
    )
    expected = stable_output(old)
    actual = deepcopy(old)
    actual["sync"]["out"] = (
        actual["sync"]["out"].replace("old", "new").replace("12:00", "12:01")
    )
    actual["denied"]["err"] = "denied by 127.0.0.1:9"
    assert stable_output(actual) == expected
    actual["sync"]["out"] = actual["sync"]["out"].replace("revision=2", "revision=3")
    assert stable_output(actual) != expected
    actual["missing"]["code"] = 0
    with pytest.raises(ValueError, match="status"):
        stable_output(actual)


def test_unsupported_requires_positive_confirmation_and_clean_close(tmp_path):
    cell = Cell("old", "new", "go", "http")
    checks = dict(mode="unsupported", tui=None)
    (tmp_path / "audit.jsonl").touch()
    directory = tmp_path / "strict"
    directory.mkdir()
    rows = [
        dict(event="open", ok=True),
        dict(
            event="update",
            ok=True,
            legacy=True,
            state="unsupported",
            reason="unsupported_capability",
            index=0,
        ),
        dict(event="closed", ok=True),
    ]
    path = directory / "events.jsonl"

    def write():
        path.write_text("\n".join(map(json.dumps, rows)))

    write()
    assert strict_result(cell, tmp_path, checks) == 0
    rows[1]["legacy"] = False
    write()
    with pytest.raises(ValueError, match="unverified"):
        strict_result(cell, tmp_path, checks)
    rows.pop()
    write()
    with pytest.raises(ValueError, match="unclosed"):
        strict_result(cell, tmp_path, checks)


def test_wide_capture_checks_both_reference_proof_and_actual_content(tmp_path):
    rows = [["context", [], {"status": "running"}, None]]
    last = SCOPE + "/second"
    nodes = {}
    for path in ("/", SCOPE, LEAF, last):
        packed = [
            path,
            None,
            [],
            ["leaf", "task", "type", "queued", False, "g", None],
            [
                [None] * len(GROUP_KEYS["definition"]),
                [[["WIDE", WIDE, False]] if path == last else [], []],
                [None] * len(GROUP_KEYS["runtime"]),
                [None] * len(GROUP_KEYS["artifacts"]),
            ],
        ]
        rows.append(["put", packed, None, None])
        nodes[path] = unpack_node(packed, GROUPS)
    ref = dict(
        blob_id="id",
        pointer="/groups/parameters/user/0/value",
        total_bytes=len(WIDE.encode()),
        sha256=sha256(WIDE.encode()).hexdigest(),
    )
    nodes[last]["blob_refs"] = [ref]
    doc = dict(
        nodes_by_path=nodes,
        completion=dict(service=rows[0][2], state_version=11, session_id="s"),
    )
    row = dict(
        position=dict(tree=11, observation=0), session_id="s", selection_hash=SELECTION
    )
    path = tmp_path / "view.ndjson"
    path.write_text("".join(json.dumps(line) + "\n" for line in rows))
    compare_capture(path, doc, row)
    with pytest.raises(RunError, match="different monitor version"):
        compare_capture(path, doc, row | {"session_id": "changed"})
    ref["sha256"] = "a" * 64
    with pytest.raises(RunError, match="chunk proof"):
        compare_capture(path, doc, row)
    ref["sha256"] = sha256(WIDE.encode()).hexdigest()
    nodes[last]["groups"]["parameters"]["user"][0]["value"] = "other"
    with pytest.raises(ValueError, match="different value"):
        compare_capture(path, doc, row)
