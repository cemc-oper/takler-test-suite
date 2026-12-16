from collections import Counter

from takler_test_suite.replay.driver import operations
from takler_test_suite.replay.samples import load


def test_busy_plan_routes_every_operation_without_building_a_tree():
    plan = load()[2]["post-busy"]
    steps = operations(plan)
    assert Counter(o.kind for o in steps) == {
        "submit": 615,
        "init": 693,
        "done": 676,
        "event": 25,
        "alter_add_variable": 615,
    }
    assert len({o.id for o in steps}) == len(steps)
    assert [(o.offset, o.actor, o.kind) for o in steps] == [
        tuple(s) for s in plan["steps"]
    ]


def test_flash_peak_includes_all_201_due_children_even_when_unsent():
    from takler_test_suite.replay.audit import flash_peak
    from takler_test_suite.replay.ledger import Ledger

    steps = operations(load()[2]["post-flash"])
    assert Counter(o.kind for o in steps) == {
        "submit": 231,
        "init": 304,
        "done": 266,
        "event": 5,
        "alter_add_variable": 231,
    }
    peak = flash_peak(Ledger(steps, 100))
    assert peak["planned"] == 201 and peak["sent"] == 0
    assert peak["outcomes"] == {"unsent": 201}
    assert peak["sent_in_second"] == peak["finished_in_second"] == 0


def test_flash_peak_distinguishes_due_sent_and_finished_in_the_second():
    from takler_test_suite.replay.audit import flash_peak
    from takler_test_suite.replay.driver import Operation
    from takler_test_suite.replay.ledger import Ledger

    offsets = (14, 15, 15, 15, 16)
    steps = [Operation(str(i), t, i, "init") for i, t in enumerate(offsets)]
    ledger = Ledger(steps, 100)
    times = [(115, 115.1), (115, 115.9), (115.9, 116), (116, 117), (116, 116.1)]
    for row, (sent, finished) in zip(ledger.rows.values(), times, strict=True):
        row.update(sent=sent, finished=finished, outcome="ok")
    peak = flash_peak(ledger)
    assert peak["planned"] == peak["sent"] == peak["outcomes"]["ok"] == 3
    assert peak["sent_in_second"] == 2
    assert peak["finished_in_second"] == 1


def test_small_public_snapshot_includes_cross_window_attempts(tmp_path):
    import asyncio
    import json

    from takler_test_suite.harness.catalog import load_catalog
    from takler_test_suite.harness.runtime import Evidence
    from takler_test_suite.paths import ROOT
    from takler_test_suite.replay.tree import SMOKE
    from takler_test_suite.replay.window import run_window

    evidence = Evidence(
        tmp_path, load_catalog(ROOT / "catalog.toml")["CAP-005"], "local"
    )
    result = asyncio.run(run_window(evidence, "smoke", SMOKE))
    assert result["differences"] == []
    timing = result["timing"]
    assert timing["clock"] == "CLOCK_MONOTONIC_RAW"
    assert timing["elapsed_s"] >= timing["planned_s"] == SMOKE["seconds"]
    assert timing["drain_s"] == timing["elapsed_s"] - SMOKE["seconds"]
    assert result["reads"]["succeeded"] == 3
    assert result["reads"]["rpc_calls"] >= 5 and result["reads"]["reply_bytes"] > 0
    operations = json.loads((evidence.directory / "operations.json").read_bytes())
    for row in operations["operations"]:
        assert row["due"] <= row["sent"] <= row["finished"]
        if "dispatch" in row:
            assert row["dispatch"] <= row["sent"]
            assert row["receipt"]["rpcs"][-1]["end_ns"] / 1e9 <= row["finished"]
    assert result["balance"] == dict(
        incoming=4,
        new=2,
        complete=2,
        outgoing=4,
        states=dict(complete=2, active=2, submitted=2),
        distinct_attempts=6,
    )
    view = json.loads((evidence.directory / "observed.json").read_bytes())
    assert view["nodes"] == 16
    assert len(view["selected"]) == 7
    assert sum(n["tries"] for n in view["selected"].values()) == 6


def test_two_matching_receipts_must_not_share_one_execution_identity():
    from takler_test_suite.replay.audit import audit_state

    plan = dict(
        phases=["active", "new"],
        after=["active", "submitted"],
        steps=[[0, 1, "submit"]],
    )
    ready = dict(paths=["/a", "/b"], idle="/idle", nodes=3)
    fields = dict(events={}, meters={}, parameters={})
    view = dict(
        nodes=4,
        selected={
            "/a": dict(status="active", attempt="same", tries=1, **fields),
            "/b": dict(status="submitted", attempt="same", tries=1, **fields),
            "/idle": dict(status="queued", attempt=None, tries=0, **fields),
        },
    )
    result = dict(matched={"submit": 1}, differences=[])
    audit_state(plan, ready, {0: "same", 1: "same"}, view, result)
    assert result["balance"]["distinct_attempts"] == 1
    (error,) = result["differences"]
    assert (error["id"], error["actor"], error["actual"]) == (
        "step-0",
        1,
        {"also_used_by": 0},
    )


def test_post_read_loads_preserve_offsets_and_cursor_lanes():
    from takler_test_suite.replay.driver import read_operations

    for name, expected in (("post-busy", 29), ("post-flash", 27)):
        plan = load()[2][name]
        steps = read_operations(plan)
        assert Counter(o.kind for o in steps) == {
            "news": 2,
            "sync": expected,
            "sync_full": 1,
        }
        assert [[o.offset, o.kind] for o in steps] == plan["reads"]
        assert len({(o.index, o.offset) for o in steps if o.kind == "sync"}) == expected


def test_final_observation_failure_cannot_pass(tmp_path, monkeypatch):
    import asyncio
    import json

    import pytest

    from takler_test_suite.harness.catalog import load_catalog
    from takler_test_suite.harness.runtime import Evidence
    from takler_test_suite.paths import ROOT
    from takler_test_suite.replay import window
    from takler_test_suite.replay.eps import SMALL_EPS

    def lose_view(ready):
        raise ConnectionError

    monkeypatch.setattr(window, "observe", lose_view)
    evidence = Evidence(
        tmp_path, load_catalog(ROOT / "catalog.toml")["CAP-005"], "local"
    )
    with pytest.raises(ExceptionGroup):
        asyncio.run(
            window.run_window(evidence, "smoke-force", SMALL_EPS["smoke-force"])
        )
    saved = json.loads((evidence.directory / "reconciliation.json").read_bytes())
    assert saved["observation"] == "interrupted" and saved["differences"] == [
        {"id": "observation", "error": "ConnectionError"}
    ]
    assert json.loads((evidence.directory / "replay-cleanup.json").read_bytes())[
        "port_free"
    ]
