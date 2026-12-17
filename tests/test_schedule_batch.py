"""A smoke-only real batch plus offline tampering, without large jobs in CI."""

import json
import shutil

import pytest

from takler_test_suite.schedule import batch
from takler_test_suite.schedule.evidence import Incomplete
from takler_test_suite.schedule.export import cell, export, tables
from takler_test_suite.schedule.metrics import backlog, performance
from takler_test_suite.schedule.report import verdict


def test_printing_the_matrix_does_not_create_a_run(tmp_path, capsys):
    folder = tmp_path / "preview"
    assert batch.main(["--runs-dir", str(folder)]) == 0
    assert not folder.exists()
    plan = json.loads(capsys.readouterr().out)
    assert len(plan["trials"]) == 64 and len(plan["hashes"]) == 16
    for window in batch.MATRIX:
        rows = [item for item in plan["trials"] if item["window"] == window]
        assert [(r["round"], r["warmup"]) for r in rows] == [
            (0, True),
            (1, False),
            (2, False),
            (3, False),
        ]
    assert "smoke" not in plan["hashes"]
    assert not set(batch.DIAGNOSTICS).intersection(plan["hashes"])


def test_missing_warmup_repeat_or_failure_cannot_be_averaged_away():
    plan = batch.trials()
    rows = [dict(**item, run=str(i), result="pass") for i, item in enumerate(plan)]
    assert verdict(rows, plan)["result"] == "pass"
    assert verdict(rows[1:], plan)["result"] == "unverified"
    rows[0]["run"] = rows[1]["run"]
    assert not verdict(rows, plan)["complete"]
    rows[0]["run"] = "0"
    rows[4]["result"] = "fail"
    assert verdict(rows, plan)["result"] == "fail"


def test_nearest_rank_thresholds_and_late_backlog():
    records = [
        dict(phase=i % 10, latency_ms=1000 if i < 456 else 1001) for i in range(480)
    ]
    assert performance("chain", records)
    records[455]["latency_ms"] = 1000.01
    assert not performance("mixed", records)
    with pytest.raises(Incomplete, match="phase"):
        performance("chain", [dict(r, phase=0) for r in records])
    requests = [
        dict(planned=90, ack=30_000_000_101),
        dict(planned=100, ack=50_000_000_100),
    ]
    assert backlog(requests, 100) == dict(outstanding=1, drain_ms=30000.000001)


@pytest.fixture(scope="module")
def pilot(tmp_path_factory):
    root = tmp_path_factory.mktemp("cap006") / "smoke"
    assert batch.execute(root, batch.configuration("smoke")) == 0
    return root


def test_smoke_batch_only_uses_twelve_leaves_and_redacts_every_attempt(tmp_path, pilot):
    summary, rows = tables(pilot)
    (trial,) = rows["trials"]
    assert trial["nodes"] == 16 and trial["expected"] == trial["authorized"] == 4
    assert summary["result"] == "pass" and not summary["matrix_passed"]
    output = tmp_path / "release"
    export(pilot, output)
    text = "".join(p.read_text() for p in output.iterdir())
    source = next(pilot.glob("*/cap-006-*"))
    ready = json.loads((source / "ready.json").read_text())
    receipts = json.loads((source / "receipts.json").read_text())
    for private in [
        *ready["attempts"],
        *ready["generations"],
        *ready["paths"],
        *(r["attempt"] for r in receipts),
        str(pilot),
    ]:
        assert private not in text
    with pytest.raises(Incomplete):
        cell("command", "password")
    with pytest.raises(Incomplete):
        cell("channel", "=unsafe")
    with pytest.raises(FileExistsError):
        export(pilot, output)


@pytest.mark.parametrize(
    "fault,expected",
    [
        ("sample", "unverified"),
        ("clock", "unverified"),
        ("wrong_binary", "unverified"),
        ("cleanup", "fail"),
        ("exit", "fail"),
        ("dropped", "unverified"),
        ("receipt", "fail"),
        ("response", "fail"),
        ("metadata", "unverified"),
        ("unmeasured", "unverified"),
        ("missing", "unverified"),
    ],
)
def test_forged_success_summary_never_overrides_raw_evidence(
    pilot, tmp_path, fault, expected
):
    root = tmp_path / "copy"
    shutil.copytree(pilot, root)
    run = next(root.glob("*/cap-006-*"))

    def change(name, field, value):
        path = run / name
        data = json.loads(path.read_text())
        here = data
        for key in field[:-1]:
            here = here[key]
        here[field[-1]] = value
        path.write_text(json.dumps(data))

    if fault == "sample":
        change("service.json", ["samples"], [])
    elif fault == "clock":
        change("boundaries.json", ["start", "after", "ns"], 1)
    elif fault == "wrong_binary":
        change("ready.json", ["identity", "binary"], "0" * 64)
    elif fault == "cleanup":
        change("replay-cleanup.json", ["port_free"], False)
    elif fault == "exit":
        change("../exit.json", ["code"], 1)
    elif fault == "dropped":
        change("service.json", ["dropped"], 1)
    elif fault == "receipt":
        change("receipts.json", [0, "attempt"], "stale")
    elif fault == "response":
        change("reports.json", [0, "flag"], 1)
    elif fault == "metadata":
        change("environment.json", ["clock"], "CLOCK_REALTIME")
    elif fault == "unmeasured":
        change("report.json", ["checks", "measured"], False)
    else:
        (run.parent / "exit.json").unlink()
    summary, rows = tables(root)
    assert summary["result"] == expected
    assert rows["trials"][0]["performance"] == "unverified"
    assert "latency" not in rows


def test_omitted_warmup_in_manifest_is_not_a_smaller_valid_plan(tmp_path):
    spec = batch.configuration()
    spec["trials"].pop(0)
    batch.persist(tmp_path / "batch.json", spec)
    with pytest.raises(Incomplete, match="matrix"):
        tables(tmp_path)


def test_one_backlogged_request_fails_even_if_both_percentiles_pass():
    from takler_test_suite.replay.samples import WRITE
    from takler_test_suite.schedule.metrics import responses

    plan = batch.inputs("mixed")
    due = plan["load"]["at_ns"]
    item = dict(planned=due, sent=due, ack=due)
    rows = plan["rows"]
    data = dict(
        plan=plan,
        service=dict(start=dict(ns=0)),
        operations=[dict(item, id=r["id"]) for r in rows],
        receipts=[dict(path=r["id"], accepted=due) for r in rows],
        reports=[
            dict(item, path=r["id"], kind=k) for r in rows for k in ("init", "done")
        ],
        traffic=[
            dict(item, kind=k)
            for k, n in (("meter", 201), ("ping", 600), ("query", 600), (WRITE, 231))
            for _ in range(n)
        ],
    )
    assert responses(data)[0]
    stalled = data["traffic"][0]
    stalled["ack"] = due + 31_000_000_001
    ok, channels = responses(data)
    meter = next(r for r in channels if r["channel"] == "meter")
    assert meter["p95"] == meter["p99"] == 0
    assert meter["outstanding"] == 1 and meter["drain_ms"] > 30_000 and not ok
    stalled["sent"] = due + 1_000_000_000
    with pytest.raises(Incomplete, match="spread-out"):
        responses(data)
