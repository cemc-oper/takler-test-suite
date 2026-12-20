"""Negative controls for an independent fixed-version and acknowledgement oracle."""

import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from takler.core import Bunch
from takler.server.checkpoint import CheckpointManager, CheckpointRestoreError
from takler_test_suite.checkpoints import readback, oracle
from takler_test_suite.checkpoints.exposure import exposure
from takler_test_suite.checkpoints.ledger import reconstruct
from takler_test_suite.checkpoints.window import small
from takler_test_suite.harness.monitoring.matrix_traffic import read


@pytest.fixture(scope="module")
def saved(tmp_path_factory):
    path = tmp_path_factory.mktemp("cut")
    result = asyncio.run(small(SimpleNamespace(directory=path)))
    assert result["readbacks"] == 3
    return path


def test_separate_readers_and_real_holds(saved):
    result = readback.audit(saved, exercise_fallback=True)
    assert result["primary"]["sequence"] == 2
    assert result["backup"]["sequence"] == result["corrupt"]["sequence"] == 1
    for row in result.values():
        assert row["nodes"] == 3 and row["in_flight"] == row["tokens"] == 1
        assert 0 < row["ms"] < row["total_ms"]
    ledger = read(saved, "commits")
    early, late = ledger["saves"]
    assert reconstruct(ledger, early)["/f/t"]["parameters"]["marker"] == "2"
    assert reconstruct(ledger, late)["/f/t"]["parameters"]["marker"] == "3"
    with pytest.raises(ValueError):
        reconstruct(ledger, dict(early, through=early["through"] + 1))
    with pytest.raises(ValueError):
        reconstruct(ledger, dict(early, version=late["version"]))


@pytest.mark.parametrize(
    "variant,error",
    [
        ("event", "event_values"),
        ("meter", "meter_values"),
        ("later", "parameter outside"),
        ("missing", "missing runtime"),
        ("lost_id", "credential"),
        ("replaced", "credential"),
        ("token", "limit allocation"),
        ("expression", "frozen definition"),
        ("owner", "missing in-flight"),
        ("halt", "header"),
        ("time", "header"),
        ("parent", "frozen definition"),
    ],
)
def test_actual_previous_snapshot_rejects_corruption(saved, variant, error):
    path, _, point, reference, live = readback.original(saved, "backup")
    raw = json.loads(path.read_bytes())
    nodes = raw["runtime"]["nodes"]
    row = nodes["/f/t"]
    task = raw["definition"]["root"]["flows"][0]["children"][0]
    secrets = raw["secrets"]["job_passwords"]
    if variant == "event":
        row["event_values"]["ready"] = False
    elif variant == "meter":
        row["meter_values"]["progress"] = 1
    elif variant == "later":
        task["user_parameters"][0]["value"] = "3"
    elif variant == "missing":
        del nodes["/f/t"]
    elif variant == "lost_id":
        row["attempt_id"] = None
    elif variant == "replaced":
        secrets["/f/t"]["password"] = "unrelated"
    elif variant == "token":
        nodes["/f"]["limit_usage"]["shared"] = dict(value=0, node_paths=[])
    elif variant == "expression":
        task["trigger"] = "/f/t == complete"
    elif variant == "owner":
        secrets.clear()
    elif variant == "halt":
        raw["runtime"]["server_state"]["halt_causes"] = ["manual"]
    elif variant == "time":
        raw["saved_at"] = "1999-01-01T00:00:00Z"
    else:
        nodes["/f"]["state"]["status"] = 3
    with pytest.raises(ValueError, match=error):
        oracle.check_file(raw, point, reference, live)


def test_missing_deployment_is_not_an_empty_restore(tmp_path):
    main = tmp_path / "state.check"
    assert not CheckpointManager(Bunch(), main).restore()
    with pytest.raises(CheckpointRestoreError):
        CheckpointManager(Bunch(), main, expect_recovery=True).restore()
    manager = CheckpointManager(Bunch(), main)
    for path in (main, manager.backup_file):
        path.write_bytes(b"{")
        path.chmod(0o600)
    with pytest.raises(CheckpointRestoreError):
        manager.restore()
    assert main.read_bytes() == manager.backup_file.read_bytes() == b"{"


def test_last_value_does_not_hide_receipts_lost_or_crossing_replies():
    def op(i, ack):
        return dict(
            index=i,
            revision=10 + i,
            sent=i * 10 - 1,
            commit=i * 10,
            ack=ack,
            category="meter",
            id=str(i),
            field=("t", "m"),
        )

    cut = dict(through=2, version=12, ns=25)
    rows = [
        op(1, 15),
        op(2, 45),
        op(3, 42),
        op(4, 41),
        op(5, None),
        op(6, 72),
        dict(op(7, None), sent=None),
    ]
    result = exposure(rows, cut, 65)
    assert (result["confirmed"], result["covered"], result["superseded"]) == (4, 2, 1)
    assert result["reply_after_cut"] == 1 and result["earliest"] == 41
    assert [x["id"] for x in result["missing"]] == ["4", "3"]
    assert result["by_kind"] == {"meter": 2}
    assert result["exposure_ms"] == 24 / 1e6 and result["age_ms"] == 40 / 1e6
    assert result["unknown_replies"] == 2 and result["unsent"] == 1
    assert exposure(rows[:2], cut, 65)["exposure_ms"] == 0
    changed = deepcopy(rows)
    changed[2]["commit"] = None
    result = exposure(changed, cut, 65)
    assert result["exposure_ms"] is None and result["lower_ms"] == 24 / 1e6
    assert result["unknown_coverage"] == 1
    with pytest.raises(ValueError, match="conflicting"):
        exposure([dict(op(1, 15), revision=14)], cut, 65)
    with pytest.raises(ValueError, match="before commit"):
        exposure([op(1, 9)], cut, 65)


def test_unsealed_reference_is_rejected(saved):
    path = saved / "expected-1.json"
    data = path.read_bytes()
    try:
        path.write_bytes(data + b" ")
        with pytest.raises(ValueError, match="unsealed"):
            readback.original(saved, "backup")
        with pytest.raises(ValueError, match="file mismatch"):
            readback.audit(saved)
    finally:
        path.write_bytes(data)


def test_join_rejects_an_ack_for_the_wrong_attempt_or_before_commit(monkeypatch):
    from takler_test_suite.checkpoints import exposure as module

    def state(n):
        return dict(
            state={"status": 5},
            attempt_id="a",
            meter_values={"progress": n},
            event_values={},
            parameters={},
        )

    commits = [
        dict(ns=i * 10, serial=i + 2, revision=i + 1, values={"t": state(i)})
        for i in range(1, 2353)
    ]
    ledger = dict(initial={"t": state(0)}, commits=commits)
    ops = [
        (
            str(i),
            "meter",
            "meter",
            dict(
                path="t",
                progress=i,
                sent=10 * i - 1,
                ack=10 * i + 1,
                attempt="a",
                flag=0,
            ),
        )
        for i in range(1, 2353)
    ]
    monkeypatch.setattr(module, "operations", lambda p: reversed(ops))
    rows = module.match(None, ledger)
    assert len(rows) == 2352 and rows[19]["revision"] == 21 and rows[19]["serial"] == 22
    ops[-1][3]["attempt"] = "b"
    with pytest.raises(ValueError, match="different committed attempt"):
        module.match(None, ledger)
    ops[-1][3].update(attempt="a", ack=23519)
    with pytest.raises(ValueError, match="missing or ambiguous"):
        module.match(None, ledger)
