import asyncio
import json

import pytest

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.paths import ROOT
from takler_test_suite.replay.tree import SMOKE
from takler_test_suite.replay.window import run_window


@pytest.mark.parametrize(
    "fault,index,actor,outcome",
    [
        ("omit", 0, 0, "unsent"),
        ("duplicate", 0, 0, "ok"),
        ("wrong_value", 4, 2, "ok"),
        ("wrong_target", 4, 2, "ok"),
        ("stale", 0, 0, "rejected"),
    ],
)
def test_replay_fault_is_localized(tmp_path, fault, index, actor, outcome):
    evidence = Evidence(
        tmp_path, load_catalog(ROOT / "catalog.toml")["CAP-005"], "local"
    )
    result = asyncio.run(run_window(evidence, "smoke", SMOKE, fault=fault))
    assert result["observation"] == "complete"
    diff = next(
        d
        for d in result["differences"]
        if d["id"] == f"step-{index}" and d.get("actor") == actor
    )
    assert diff["expected"] != diff["actual"]
    rows = json.loads((evidence.directory / "operations.json").read_bytes())
    item = rows["operations"][index]
    assert item["outcome"] == outcome
    if fault != "duplicate":
        public = next(
            d
            for d in result["differences"]
            if d.get("stage") == "public_state" and d.get("actor") == actor
        )
        assert public["id"] == f"step-{index}"
        assert public["field"] == (
            "events.e0" if index == 0 else "parameters.LOAD_MARKER"
        )
    if fault == "wrong_target":
        assert diff["expected"]["value"] == diff["actual"]["value"]
        assert diff["expected"]["path"] != diff["actual"]["path"]
        assert all(r["outcome"] == "ok" for r in rows["operations"])
    if fault == "duplicate":
        assert len(rows["retries"]) == 1
        assert rows["retries"][0]["retry_of"] == "step-0"
    if fault == "stale":
        assert item["receipt"]["flag"] == 32
        assert diff["expected"]["attempt"] != diff["actual"]["attempt"]
