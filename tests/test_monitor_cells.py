"""Keep a real, short paired path through the same service, client and launch gates."""

import asyncio
from collections import Counter
import json
from types import SimpleNamespace

import pytest

from takler_test_suite.full_monitor import matrix
from takler_test_suite.harness.monitoring.qualification import monitoring
from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.replay.tree import SMALL
from takler_test_suite.schedule.plan import inputs


def test_original_pairs_and_lead():
    cells = monitoring()[:14]
    assert [row["id"] for row in cells] == list(matrix.CELLS[:14])
    assert matrix.CONFIG["cold_lead_ms"] == 1000
    for a, b in zip(cells[::2], cells[1::2], strict=True):
        left, right = matrix.load_cell(a["id"]), matrix.load_cell(b["id"])
        assert (left[0], right[0]) == (a, b)
        assert left[1] == right[1]
        assert a["start"] == "off" and a["workload"] == b["workload"]
        assert b["reference"] == a["id"] and b["python"] == 1
        assert b["start"] == ("cold" if b["workload"].startswith("burst") else "steady")
    assert Counter(c["workload"] for c in cells) == {
        w: 2 for w in matrix.CONFIG["plans"] if w != "faults"
    }


@pytest.mark.parametrize("start", ["off", "steady", "cold"])
def test_independent_driver_smoke(start, tmp_path, monkeypatch):
    evidence = Evidence(tmp_path, SimpleNamespace(id="CAP-007"), "local")
    directory = evidence.directory
    monkeypatch.setitem(matrix.CONFIG, "leaves", SMALL["tasks"])
    monkeypatch.setitem(matrix.CONFIG, "ancestors", SMALL["groups"])
    cell = dict(
        id="smoke",
        start=start,
        workload="smoke",
        transport="grpc",
        python=int(start != "off"),
        go=0,
        tui=0,
    )
    plan = inputs("smoke")
    evidence.write_json("matrix.json", cell)
    evidence.write_json("plan.json", plan)

    async def launch():
        observation = matrix.Observation(evidence, cell, plan)
        async with observation.owned():
            return await matrix.scheduling(observation)

    assert asyncio.run(launch())["authorized"] == 4
    stats = matrix.validate(directory)
    log = matrix.read(directory / "monitor-driver.json")
    trace = matrix.read(directory / "monitor-service.json")
    assert trace["controls"]["monitor-close"]["readers"] == 0
    assert not any(
        (directory / name).exists()
        for name in ("operator-A", "operator-B", "monitor-keys")
    )
    assert stats["published"] >= 5
    assert [s["label"] for s in trace["samples"]] == ["V", "end", "next"]
    assert log["snapshots"]["next"]["service"]["target"][0] > log["end"]["target"][0]
    if start == "off":
        assert not stats["readers"] and not stats["compared"] and not trace["requests"]
    else:
        assert stats["readers"] == 1 and stats["compared"] == 3
        assert not trace["controls"]["monitor-close"]["retained"]
        assert all(row["reply"] for row in trace["requests"])
        assert trace["requests"][-1]["result"] == "closed"
        assert trace["batches"][0]["pages"] == 1
        if start == "cold":
            assert log["zero"] - log["release"] >= 1_000_000_000
        else:
            assert log["ready"] < log["zero"]
        target = directory / "python-1" / "installed-000001.ndjson"
        target.write_text(json.dumps({"wrong": "tree"}))
        with pytest.raises(ValueError, match="differs"):
            matrix.validate(directory)
