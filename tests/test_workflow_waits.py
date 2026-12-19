"""Controls for sampled reasons, attempt provenance and the public table."""

import asyncio
from dataclasses import replace
from types import SimpleNamespace

import pytest
from takler.client.monitor_view import MonitorCheck
from takler.protocol.monitor_v1 import Position

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.workflow.wait_records import facts, Records
from takler_test_suite.workflow.wait_schedule import overflow
from takler_test_suite.workflow.waits import NATIVE, LOCAL, _row, replay

PATH = "/f/t"
STAMP = "2026-12-19T09:40:33.000001Z"


def sample():
    runtime = dict(
        status="submitted",
        attempt_id="attempt-private",
        task_id=None,
        try_no=1,
        started_at=None,
        submission_unknown_reason="internal detail",
    )
    check = MonitorCheck(
        reason="submission_unknown", tree=3, checked_at=STAMP, completion=None
    )
    node = SimpleNamespace(
        groups={"runtime": runtime},
        status="submitted",
        last_check=check,
        attempt_id=runtime["attempt_id"],
        definition_generation="gen-private",
        suspended=False,
    )
    params = {
        name: dict(source_path=PATH, value=value, redacted=False)
        for name, value in (
            ("TAKLER_RID", None),
            ("TAKLER_ATTEMPT_ID", node.attempt_id),
        )
    }
    return SimpleNamespace(
        get=lambda path: node,
        parameters=lambda path: params,
        flow_generations={"/f": node.definition_generation},
        as_of=STAMP,
        position=Position(tree=3, observation=6),
        service={"status": "running"},
        scope_guard=None,
        session_id="session-private",
    )


@pytest.mark.parametrize(
    "mutation",
    [
        "rid",
        "attempt",
        "generation",
        "time",
        "tree",
        "fact",
        "inherited",
        "redacted",
        "early-init",
        "started",
    ],
)
def test_wait_fact_cannot_fabricate_identity_or_reuse_time(mutation):
    view = sample()
    node = view.get(PATH)
    runtime = node.groups["runtime"]
    params = view.parameters(PATH)
    if mutation == "rid":
        params["TAKLER_RID"]["value"] = "unbound"
    elif mutation == "attempt":
        runtime["attempt_id"] = "wrong"
    elif mutation == "generation":
        node.definition_generation = "other"
    elif mutation == "time":
        node.last_check = replace(node.last_check, checked_at="2026-12-18T10:00:00")
    elif mutation == "tree":
        node.last_check = replace(node.last_check, tree=4)
    elif mutation == "fact":
        node.last_check = replace(node.last_check, reason="spawned")
    elif mutation == "inherited":
        params["TAKLER_ATTEMPT_ID"]["source_path"] = "/f"
    elif mutation == "redacted":
        params["TAKLER_RID"]["redacted"] = True
    elif mutation == "early-init":
        runtime["task_id"] = params["TAKLER_RID"]["value"] = "invented"
    else:
        runtime["started_at"] = STAMP
    with pytest.raises(RunError):
        facts(view, PATH, "submitted", "submission_unknown")


def test_public_row_omits_receipt_and_internal_identifiers():
    item = facts(sample(), PATH, "submitted", "submission_unknown")
    item["receipt"] = {"status": "private", "pid": 123456}
    row = _row("grpc", "local", "unknown", item)
    assert row["check"] == "submission_unknown" and row["checked_at"] == STAMP
    assert row["attempt"] and not row["rid"]
    assert all(
        k not in str(row) for k in ("private", "123456", "/f/t", "internal detail")
    )
    assert len(set(NATIVE + LOCAL)) == len(NATIVE) + len(LOCAL) == 52


def test_unreviewed_result_or_newline_cannot_enter_csv():
    item = facts(sample(), PATH, "submitted", "submission_unknown")
    for value in (
        "=1+2",
        "invalid\ncolumn",
        "receipt/private",
        "unverified credential",
    ):
        with pytest.raises(RunError):
            _row("grpc", "local", "unknown", dict(item, status=value))


def test_offline_check_fails_on_evidence_gap(tmp_path):
    (tmp_path / "index.json").write_text('{"files":{"grpc/unknown.json":"absent"}}')
    with pytest.raises(RunError, match="changed"):
        replay(tmp_path)


def test_actual_overflow_classifies_only_checked_tasks(tmp_path):
    records = Records(tmp_path)
    asyncio.run(overflow(records, "grpc"))
    blocked = records.items["overflow"]
    assert blocked["eligible"] > blocked["cached"]
    assert blocked["baseline"]["tree"] == blocked["position"]["tree"]
    assert blocked["position"]["observation"] > blocked["baseline"]["observation"]
    assert records.items["overflow-exclusion"]["check"] is None
    assert records.items["capacity-returned"]["check"] is None
    assert records.items["wait-capacity"]["result"]["status"] == "timeout"
