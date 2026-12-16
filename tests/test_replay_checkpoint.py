import asyncio

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.paths import ROOT
from takler_test_suite.replay.checkpoint import overlaps
from takler_test_suite.replay.tree import SMOKE
from takler_test_suite.replay.window import run_window


def test_estimated_intervals_are_never_claimed_as_confirmed():
    rows = [
        dict(
            id=str(i),
            kind="init",
            due=0,
            sent=s,
            finished=e,
            channel="child",
            outcome="ok",
        )
        for i, (s, e) in enumerate([(0, 1), (0, 1.1), (1, 2), (2, 3)])
    ]
    groups = overlaps(rows, dict(start=1, end=2, precision="estimated"))
    assert groups["possible_overlap"]["ids"] == ["1", "2"]
    assert groups["outside"]["ids"] == ["0", "3"]
    assert not groups["overlap"]["ids"]


def test_actual_save_records_pin_and_restores_receipts(tmp_path):
    evidence = Evidence(
        tmp_path, load_catalog(ROOT / "catalog.toml")["CAP-005"], "local"
    )
    result = asyncio.run(run_window(evidence, "smoke", SMOKE, variant="checkpoint"))
    assert not result["differences"]
    save = result["checkpoint"]
    offsets = save["window_offsets_s"]
    assert offsets["planned"] == 0.015
    assert offsets["sent"] <= offsets["start"] <= offsets["pinned"] <= offsets["end"]
    assert (
        save["start"]
        <= save["pinned"]
        <= save["prepared"]
        <= save["published"]
        <= save["end"]
    )
    assert save["version"] > 0 and save["verified_receipts"] >= 4 and save["bytes"] > 0
    assert save["verified_tasks"] == 6
    assert save["verified_events"] + save["ambiguous_children"] >= 2
    assert save["groups"]["overlap"]["ids"]
    assert not list(evidence.directory.glob("replay.check.tmp*"))


def test_saved_state_respects_acknowledged_and_ambiguous_children():
    import pytest

    from takler_test_suite.replay.checkpoint import check_saved_state
    from takler_test_suite.replay.driver import Operation
    from takler_test_suite.replay.ledger import Ledger
    from takler_test_suite.replay.tree import SMALL, build

    tree = build(SMALL, SMOKE)
    node = tree.actors[0]
    node.run()
    path = node.node_path
    prepared = [dict(path=path, kind="submit")]
    save = dict(start=2, pinned=2.01)
    ledger = Ledger([Operation("init", 1, 0, "init")], 0)
    row = ledger.rows["init"]
    row.update(sent=1, finished=2.02, outcome="ok", receipt={"path": path})
    result = check_saved_state(tree.bunch, ledger, prepared, save)
    assert result["ambiguous_children"] == 1 and not result["confirmed_children"]
    row["finished"] = 1.9
    with pytest.raises(ValueError, match="state mismatch"):
        check_saved_state(tree.bunch, ledger, prepared, save)
    node.init("example")
    assert (
        check_saved_state(tree.bunch, ledger, prepared, save)["confirmed_children"] == 1
    )


def test_checkpoint_rejects_an_event_or_marker_written_after_the_pin():
    import pytest

    from takler_test_suite.replay.checkpoint import check_saved_state
    from takler_test_suite.replay.driver import Operation
    from takler_test_suite.replay.ledger import Ledger
    from takler_test_suite.replay.samples import WRITE
    from takler_test_suite.replay.tree import MARKER, SMALL, build

    tree = build(SMALL, SMOKE)
    event_node, marker_node = tree.actors[0], tree.actors[2]
    save = dict(version=4, start=2, pinned=2.01)
    ledger = Ledger(
        [Operation("event", 3, 0, "event"), Operation("marker", 3, 2, WRITE)], 0
    )
    ledger.rows["event"].update(
        sent=3,
        finished=4,
        outcome="ok",
        receipt=dict(path=event_node.node_path, event="e0"),
    )
    ledger.rows["marker"].update(
        sent=3,
        finished=4,
        outcome="ok",
        receipt=dict(path=marker_node.node_path, version=5),
    )
    check_saved_state(tree.bunch, ledger, [], save)
    event_node.find_event("e0").value = True
    with pytest.raises(ValueError, match="event mismatch"):
        check_saved_state(tree.bunch, ledger, [], save)
    event_node.find_event("e0").value = False
    marker_node.find_user_parameter(MARKER).value = "too early"
    with pytest.raises(ValueError, match="Later marker"):
        check_saved_state(tree.bunch, ledger, [], save)
