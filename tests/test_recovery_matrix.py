import json
from types import SimpleNamespace

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery.boundaries import verify_order
from takler_test_suite.recovery.inputs import A, BOUNDARIES
from takler_test_suite.recovery.operator import inventory
from takler_test_suite.recovery.verify import jobs, verify


@pytest.mark.parametrize("event,position", BOUNDARIES)
def test_order_uses_commit_not_clock(event, position):
    row = dict(
        event="external_accepted" if event == "accepted" else "commit",
        nodes={
            A: dict(
                unknown=event == "reply_lost",
                status="active" if event == "init" else "complete",
            )
        },
    )
    trace = [
        dict(event="pinned", revision=30, nodes={}),
        dict(event="published", revision=34, nodes={}),
    ]
    trace.insert(("before", "pinned", "published").index(position), row)
    result = verify_order(trace, event, position)
    assert result["revision"] == 30
    with pytest.raises(RunError):
        verify_order(trace, event, "before" if position != "before" else "pinned")
    with pytest.raises(RunError):
        verify_order(trace + [trace[result["pin_index"]]], event, position)


@pytest.mark.parametrize("fault", ["revision", "offset", "duplicate", "total", None])
def test_inventory_validates_complete_view(monkeypatch, fault):
    first = dict(
        op="inventory",
        offset=0,
        entries=[dict(item="one")],
        revision="a",
        total=2,
        next_cursor="token",
    )
    second = dict(first, entries=[dict(item="two")], offset=1, next_cursor="")
    if fault == "duplicate":
        second["entries"] = first["entries"]
    elif fault:
        second[fault] = "wrong"
    replies = iter([first, second])
    monkeypatch.setattr(
        "takler_test_suite.recovery.operator.call",
        lambda *args, **kwargs: next(replies),
    )
    if fault:
        with pytest.raises(RunError):
            inventory(SimpleNamespace())
    else:
        assert len(inventory(SimpleNamespace())["entries"]) == 2


def test_no_cleanup_as_success(tmp_path):
    target = tmp_path / "owned"
    target.mkdir()
    (target / "birth").write_text(json.dumps({"attempt": "a", "pid": 100}))
    (target / "reaped.json").write_text('{"returncode":-9}')
    jobs(tmp_path, [-9])
    with pytest.raises(RunError):
        jobs(tmp_path, [0])
    (target / "product").write_text("a\n")
    with pytest.raises(RunError):
        jobs(tmp_path, [-9])
    with pytest.raises(RunError):
        verify([])
