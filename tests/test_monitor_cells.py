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


def test_transports_owners_and_fault_controls(monkeypatch):
    rows = {row["id"]: row for row in monitoring()}
    assert tuple(rows) == matrix.CELLS
    for start, transport in ((15, "grpc"), (19, "http")):
        for i, client in enumerate(("python", "go", "tui"), start):
            cell, plan = matrix.load_cell(f"M{i}")
            assert cell["transport"] == transport and cell[client] == 1
            assert plan == inputs("mixed") and cell["reference"] == "M03"
            assert cell["start"] == "cold"
    for name in ("M18", "M22"):
        assert [rows[name][k] for k in ("python", "go", "tui")] == [2, 1, 1]
        assert (
            sum(rows[name][k] for k in ("python", "go", "tui"))
            == 2 * matrix.CONFIG["readers_per_identity"]
        )
    assert rows["M22"]["reference"] == "M18"
    assert rows["M24"]["reference"] == "M23"
    for name in ("M23", "M24"):
        assert matrix.load_cell(name)[1] == inputs("faults")
    monkeypatch.delenv("SCENARIO_GO_MONITOR", raising=False)
    with pytest.raises(matrix.EnvironmentBlocked, match="Go monitor"):
        matrix.prerequisites(rows["M16"])
    monkeypatch.setattr(matrix.shutil, "which", lambda _: None)
    with pytest.raises(matrix.EnvironmentBlocked, match="tmux"):
        matrix.prerequisites(rows["M21"])


def test_transient_checkpoint_uses_actual_installation():
    row = dict(position=dict(tree=12, observation=5))
    assert matrix.matches(row, [12, 5], exact=True)
    assert not matrix.matches(row, [11, 5], exact=True)
    assert matrix.matches(row, [11, 5], exact=False)
    assert not matrix.matches(row, [11, 6], exact=False)
    assert not matrix.matches(row, [13, 4], exact=False)


@pytest.mark.parametrize(
    "start,transport",
    [("off", "-"), ("steady", "grpc"), ("cold", "grpc"), ("cold", "http")],
)
def test_independent_driver_smoke(start, transport, tmp_path, monkeypatch):
    evidence = Evidence(tmp_path, SimpleNamespace(id="CAP-007"), "local")
    directory = evidence.directory
    monkeypatch.setitem(matrix.CONFIG, "leaves", SMALL["tasks"])
    monkeypatch.setitem(matrix.CONFIG, "ancestors", SMALL["groups"])
    cell = dict(
        id="smoke",
        start=start,
        workload="smoke",
        transport=transport,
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
    assert len(trace["resources"]) >= 2
    assert trace["resources"][0][1:] == trace["resources"][-1][1:] == [0, 0, []]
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
        close = log["processes"]["python-1"]["close"]
        assert close["peak_kib"] > 0 and close["rusage_kib"] > 0
        assert not trace["controls"]["monitor-close"]["retained"]
        assert all(row["reply"] for row in trace["requests"])
        assert trace["requests"][-1]["result"] == "closed"
        assert trace["requests"][-1]["released"]
        assert trace["batches"][0]["worker_cpu"] > 0
        assert trace["batches"][0]["page_rows"] == [
            [0, SMALL["tasks"] + SMALL["groups"] + 2, True]
        ]
        assert trace["batches"][0]["pages"] == 1
        if start == "cold":
            assert log["zero"] - log["release"] >= 1_000_000_000
        else:
            assert log["ready"] < log["zero"]
        target = directory / "python-1" / "installed-000001.ndjson"
        target.write_text(json.dumps({"wrong": "tree"}))
        with pytest.raises(ValueError, match="differs"):
            matrix.validate(directory)


def test_linux_reader_peak_is_for_current_image():
    from takler_test_suite.full_monitor.python_probe import peak_kib

    assert peak_kib("VmSize: 9999 kB\nVmHWM:   2468 kB\nVmRSS: 1234 kB") == 2468
    for invalid in ("VmRSS: 123 kB", "VmHWM: 12 MB", "VmHWM: 0 kB"):
        with pytest.raises(ValueError):
            peak_kib(invalid)
