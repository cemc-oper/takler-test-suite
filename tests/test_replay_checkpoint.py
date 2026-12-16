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
    assert (
        save["start"]
        <= save["pinned"]
        <= save["prepared"]
        <= save["published"]
        <= save["end"]
    )
    assert save["version"] > 0 and save["verified_receipts"] >= 4 and save["bytes"] > 0
    assert save["groups"]["overlap"]["ids"]
    assert not list(evidence.directory.glob("replay.check.tmp*"))
