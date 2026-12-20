"""Check S5 pair membership, event boundaries and redaction without a large tree."""

import asyncio
from copy import deepcopy
import json
from types import SimpleNamespace

import pytest

from takler.core import Bunch
from takler.server.scheduler import Scheduler
from takler_test_suite.checkpoints import audit, export, plan
from takler_test_suite.checkpoints.peer import Saves
from takler_test_suite.checkpoints.window import small
from takler_test_suite.replay.clock import monotonic_ns


def batch(spec):
    return [
        dict(
            item=deepcopy(i),
            environment="same host",
            run=f"cap-008-{n:08d}",
            begin=n * 10,
            end=n * 10 + 1,
        )
        for n, i in enumerate(spec["trials"])
    ]


def test_frozen_rounds_and_replacement_groups(tmp_path):
    spec = plan.specification()
    items = spec["trials"]
    assert len(items) == 40 and sum(x["warmup"] for x in items) == 10
    assert len({(x["round"], x["id"]) for x in items}) == 40
    assert len([x for x in items if x["offset"] and not x["warmup"]]) == 15
    assert set((x["id"], x["offset"]) for x in items if x["offset"]) == {
        ("P02", 30),
        ("P04", 30),
        ("P06", 1),
        ("P08", 1),
        ("P10", 1),
    }
    rows = batch(spec)
    assert len(plan.validate(spec, rows)) == 40
    plan.validate(spec, rows[:-1], partial=True)
    with pytest.raises(ValueError, match="incomplete"):
        plan.validate(spec, rows[:-1])
    for name, n in (("P02", 4), ("P09", 6)):
        repeat = plan.specification(repeat=[3, name])
        assert len(plan.validate(repeat, batch(repeat))) == n
        assert {x["round"] for x in repeat["trials"]} == {3}
    with pytest.raises(ValueError, match="invalid repeat"):
        plan.specification(repeat=[False, "P08"])
    path = tmp_path / "matrix"
    path.write_bytes(plan.MATRIX.read_bytes() + b"\n")
    with pytest.raises(ValueError, match="changed checkpoint"):
        plan.cells(path)
    spec["logging"] = "DEBUG"
    with pytest.raises(ValueError, match="changed manifest"):
        plan.validate(spec, rows)


def test_disallow_aliases_and_different_time_or_environment():
    spec = plan.specification()
    for key, values in (
        ("environment", "other"),
        ("run", "cap-008-00000000"),
        ("begin", 0),
        ("item", dict(spec["trials"][1], round=1)),
        ("item", dict(spec["trials"][1], index=True)),
        ("item", dict(spec["trials"][1], plan="other")),
    ):
        rows = batch(spec)
        rows[1][key] = values
        with pytest.raises(ValueError, match="duplicate run"):
            plan.validate(spec, rows)


def op(sent, ack):
    return dict(planned=1, kind="ping", sent=sent, ack=ack, flag=0)


def test_only_observed_calls_intersect_and_control_uses_exact_ids():
    save = dict(begin=10, end=20)
    sample = {"a": op(8, 10), "b": op(9, 11), "c": op(20, 23)}
    control = {"a": op(8, 900), "b": op(1, 3), "c": op(21, 31)}
    buckets = audit.classify(dict(sample, d=op(None, None), e=op(2, None)), save)
    assert buckets == dict(
        during=["b"], outside=["a", "c"], unsent=["d"], unfinished=["e"]
    )
    counts = audit.counts(audit.classify(sample, save))
    result = audit.compare_requests(sample, control, save, counts)
    assert result["during"]["ping"]["control"]["p100"] == 2e-6
    assert result["outside"]["ping"]["saved"]["n"] == 2
    with pytest.raises(ValueError, match="forged"):
        audit.compare_requests(sample, control, save, dict(counts, during=3))
    with pytest.raises(ValueError, match="different operations"):
        audit.compare_requests(
            sample, dict(control, b=op(2, 3), extra=op(1, 2)), save, counts
        )
    with pytest.raises(ValueError, match="intersection"):
        audit.compare_requests(
            sample, control, dict(begin=100, end=101), dict(counts, during=0, outside=3)
        )


def test_trace_and_disk_must_prove_both_publications(tmp_path):
    asyncio.run(small(SimpleNamespace(directory=tmp_path)))
    path = tmp_path / "checkpoint.json"
    data = json.loads(path.read_bytes())

    def check(d):
        path.write_text(json.dumps(d))
        return audit.check_writes(tmp_path, 0, data["zero"], data["stop"]["begin"] - 1)

    assert check(data)["stop"]["sequence"] == 2
    for stage, column, value in (
        ("outcome", "published", False),
        ("request", "final", True),
        ("pinned", "state_version", -1),
        ("pack", "raw_ns", 0),
    ):
        corrupted = deepcopy(data)
        next(x for x in corrupted["trace"]["events"] if x["stage"] == stage)[column] = (
            value
        )
        with pytest.raises(ValueError):
            check(corrupted)
    with pytest.raises(ValueError):
        check(dict(data, window=data["stop"]))
    (tmp_path / "state.check.b").write_bytes(b"new")
    with pytest.raises(ValueError, match="backup"):
        check(data)


def test_control_has_only_a_real_stop(tmp_path):
    async def run():
        b = Bunch()
        b.add_flow("f").add_task("t")
        scheduler = Scheduler(b)
        try:
            writer = Saves(scheduler, tmp_path, None)
            zero = monotonic_ns()
            writer.arm(zero)
            end = monotonic_ns()
            await writer.final()
            return zero, end
        finally:
            scheduler.query_service.close()

    zero, end = asyncio.run(run())
    assert audit.check_writes(tmp_path, None, zero, end)["stop"]["sequence"] == 1
    with pytest.raises(ValueError):
        audit.check_writes(tmp_path, 0, zero, end)


def test_export_computes_real_contrasts_and_drops_private_fields(monkeypatch):
    spec = plan.specification(repeat=[2, "P03"])
    rows = batch(spec)
    sample = {"a": op(1, 6), "b": op(7, 9)}
    monkeypatch.setattr(export, "requests", lambda *_: sample)
    for row in rows:
        end = row["end"]
        value = {"P01": 1, "P02": 3, "P03": 2, "P04": 8}[row["item"]["id"]]
        save = dict(
            begin=2,
            end=5,
            stop={"ms": value},
            path="SECRET",
            intersections=dict(during=1, outside=1, unsent=0, unfinished=0),
        )
        row.update(
            start=dict(ns=row["begin"], utc="2026-01-01T00:00:01Z"),
            finish=dict(ns=end, utc="2026-01-01T00:00:02Z"),
            result=dict(
                save=save, commands={}, traffic={"cpu_s": value, "path": "SECRET"}
            ),
            code=0,
            cleanup=True,
            evidence="complete",
            performance="passed",
            behavior="passed",
        )
    tables = export.project(spec, rows, {x["run"]: None for x in rows})
    assert len(tables["windows_pairs"]) == 4
    assert tables["windows_interaction"][0]["traffic_cpu_s_delta"] == 4
    assert len(tables["intersection"]) == 8
    assert "SECRET" not in json.dumps(tables)
    rows[0]["run"] = "cap-008-default/SECRET"
    with pytest.raises(ValueError):
        export.project(spec, rows, {x["run"]: None for x in rows})
