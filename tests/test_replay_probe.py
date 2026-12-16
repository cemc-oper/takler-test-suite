import asyncio
import json
import os

import pytest

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.paths import ROOT
from takler_test_suite.replay.ledger import Ledger
from takler_test_suite.replay.probe import check_probe, ping_plan
from takler_test_suite.replay.tree import SMOKE
from takler_test_suite.replay.window import interference, run_window


def test_ping_schedule_and_requeue_offset():
    assert len(ping_plan(60)) == 600
    assert ping_plan(60)[599].offset == 59.9
    assert interference("post-flash", "base") == []
    assert interference("post-flash", "requeue")[0].offset == 14.95


def test_probe_matches_the_driver_clock_and_original_ping_sequence():
    ledger = Ledger(ping_plan(60), 100)
    for row in ledger.rows.values():
        row.update(sent=row["due"], finished=row["due"] + 0.01, outcome="ok")
    data = ledger.export()
    assert check_probe(data, 100, 60)["peak"]["outcomes"] == {"ok": 10}
    with pytest.raises(ValueError, match="schedule"):
        check_probe(data, 101, 60)
    data["operations"][150] = data["operations"][149]
    with pytest.raises(ValueError, match="ping-150"):
        check_probe(data, 100, 60)


def test_idle_requeue_and_independent_ping(tmp_path):
    evidence = Evidence(
        tmp_path, load_catalog(ROOT / "catalog.toml")["CAP-005"], "local"
    )
    result = asyncio.run(run_window(evidence, "smoke", SMOKE, variant="requeue"))
    assert not result["differences"]
    assert result["ping"]["outcomes"] == {"ok": 2}
    probe = json.loads((evidence.directory / "ping-cleanup.json").read_bytes())
    server = json.loads((evidence.directory / "replay-cleanup.json").read_bytes())
    assert probe["returncode"] == server["returncode"] == 0
    assert len({os.getpid(), probe["pid"], server["pid"]}) == 3
    assert (
        result["requeue"]["receipt"]["target"]
        == json.loads((evidence.directory / "preparation.json").read_bytes())[
            "service"
        ]["idle"]
    )
