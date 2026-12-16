import asyncio
import json
import os

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.paths import ROOT
from takler_test_suite.replay.tree import SMOKE
from takler_test_suite.replay.window import interference, run_window
from takler_test_suite.replay.probe import ping_plan


def test_ping_schedule_and_requeue_offset():
    assert len(ping_plan(60)) == 600
    assert ping_plan(60)[599].offset == 59.9
    assert interference("post-flash", "base") == []
    assert interference("post-flash", "requeue")[0].offset == 14.95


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
