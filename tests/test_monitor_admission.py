"""Replay the admission proof, including a held transfer and targeted omissions."""

import asyncio
import json

import pytest

from takler_test_suite.full_monitor import burst
from takler_test_suite.full_monitor.admission import plan
from takler_test_suite.full_monitor.boundaries import exercise
from takler_test_suite.full_monitor.guard import check, LIMITS


def test_history_and_reader_budget_edges():
    results = asyncio.run(exercise())
    assert [
        (r["count"], r["legacy"], r["old_changes"], r["updates"])
        for r in results["history"]
    ] == [
        (1024, "since", 1024, 1),
        (1025, "history_expired", 0, 1),
        (2048, "since", 2048, 2048),
        (2049, "structure_changed", 1, 2049),
    ]
    assert [r["reason"] for r in results["limits"]] == [
        "pending_keys",
        "pending_bytes",
        "expired",
    ]
    assert all(
        r["released"] and r["rebuilt"] and r["continued"] for r in results["limits"]
    )


def test_preview_includes_all_controlled_repeats():
    assert plan() == [
        {"mode": mode, "round": i, "warmup": not i}
        for mode in ["burst", "held"]
        for i in range(4)
    ]


@pytest.mark.parametrize(
    "key", ["rss", "available", "free", "swap_growth", "processes"]
)
def test_guard_thresholds(key):
    sample = dict(
        rss=LIMITS["max_rss_bytes"],
        free=LIMITS["min_disk_free_bytes"],
        available=LIMITS["min_available_bytes"],
        swap_growth=LIMITS["max_swap_growth_bytes"],
        processes=[None] * LIMITS["max_owned_processes"],
    )
    check(sample)
    if key == "processes":
        sample[key].append(None)
    else:
        sample[key] += -1 if key in ("available", "free") else 1
    with pytest.raises(ValueError):
        check(sample)


def evidence(monkeypatch):
    # The small fixture exercises timeline validation. Separate tests corrupt raw views.
    rows = []
    base = 11
    begin = 50
    zero = 1000
    for i in range(1025):
        rows.append(
            dict(meter=None, ns=zero + i + 10, target=[base + 1 + i, 0], tree=True)
        )
    meters = []
    for i in range(600):
        planned = zero + i * 100_000_000
        sent = planned + (2000 if i == 0 else 5)
        meters.append(
            dict(planned=planned, sent=sent, ack=sent + 20, value=i + 1, flag=0)
        )
        rows.append(
            dict(meter=i + 1, ns=sent + 10, target=[base + 1026 + i, 0], tree=True)
        )
    pins = []
    log = [dict(kind="held", ns=150)]
    for phase, i, start in (
        ("V", None, begin),
        ("W", 1025, 5000),
        ("X", 1027, 300_000_000),
        ("end", -1, 61_000_000_000),
    ):
        target = [base, 0] if i is None else rows[i]["target"]
        pins.append(dict(ns=start + 1, target=target, nodes=112643))
        log.append(
            dict(
                kind="installed",
                phase=phase,
                nodes=112643,
                pages=7,
                target=target,
                begin=start,
                first=start + 50,
                last=start + 4000,
                installed=start + 4100,
                confirmed=start + 4200,
            )
        )
    monkeypatch.setattr(burst, "verify", lambda directory, reports: pins)
    return dict(
        reader=log,
        operations=[
            dict(planned=zero, sent=zero + 1, ack=zero + 5),
            dict(planned=zero + 100, sent=zero + 101, ack=zero + 105),
        ],
        published=rows,
        meters=meters,
        receipts=[{}] * 516,
        reports=[{}] * 1032,
        history=dict(
            base={"revision": base},
            held=True,
            release=dict(ns=2100, revision=base + 1025),
            reset=dict(
                revision=base + 1030, kind="reset", reason="history_expired", lost=True
            ),
        ),
    )


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("none", ""),
        ("lost", "history not crossed"),
        ("gap", "publication gap"),
        ("ack", "meter mismatch"),
        ("barrier", "missing barrier"),
        ("late", "not caught up"),
        ("trigger", "event outside"),
        ("executor", "incomplete executor"),
        ("target", "wrong targets"),
    ],
)
def test_admission_timeline(monkeypatch, tmp_path, fault, reason):
    data = evidence(monkeypatch)
    if fault == "lost":
        data["history"]["reset"]["lost"] = False
    elif fault == "gap":
        data["published"].pop(50)
    elif fault == "ack":
        data["meters"][-1]["ack"] -= 11
    elif fault == "barrier":
        data["history"]["release"]["revision"] -= 1
    elif fault == "late":
        data["reader"][3]["confirmed"] = data["published"][-1]["ns"]
    elif fault == "trigger":
        data["operations"][0]["ack"] = data["reader"][1]["last"]
    elif fault == "executor":
        data["reports"].pop()
    elif fault == "target":
        data["reader"].pop(2)
    for name, records in data.items():
        (tmp_path / f"{name}.json").write_text(json.dumps(records))
    if reason:
        with pytest.raises(ValueError, match=reason):
            burst.validate(tmp_path, True)
    else:
        result = burst.validate(tmp_path, True)
        assert (
            result["crossed"] and result["meter"] == 1 and result["scheduler"] == 1025
        )


def test_native_applied_samples_are_mandatory(monkeypatch):
    from takler_test_suite.harness.monitoring.admission_report import applied

    data = evidence(monkeypatch)
    receipts = data["meters"]
    writes = [row for row in data["published"] if row["meter"] is not None]
    samples = [row["ns"] - 1 for row in writes]
    costs = applied(receipts, samples, writes)
    assert costs["count"] == 600
    assert costs["maximum"] > costs["p99"]
    with pytest.raises(ValueError, match="sample count"):
        applied(receipts, samples[1:], writes)
    samples[1], samples[2] = samples[2], samples[1]
    with pytest.raises(ValueError, match="wrong applied sample"):
        applied(receipts, samples, writes)


@pytest.mark.parametrize(
    "defect", ["none", "meter", "attempt", "generation", "terminal", "missing"]
)
def test_installation_vs_external_truth(tmp_path, defect):
    from takler_test_suite.harness.monitoring.admission_report import (
        check_installations,
    )

    receipts = [
        dict(path=f"/f/t{i}", attempt=f"a{i}", generation="current", tries=1)
        for i in range(516)
    ]
    meter = dict(path="/background", attempt="independent", generation="fixture")
    references = [dict(ns=n) for n in (0, 60, 64, 600)]
    writes = [dict(ns=i, meter=i) for i in range(1, 601)]

    def row(task, phase, value=None):
        new = value is None and phase == "V"
        status = "active" if value is not None else "queued" if new else "complete"
        generation = task["generation"]
        attempt = None if new else task["attempt"]
        if phase == "end" and task == receipts[-1]:
            if defect == "generation":
                generation = "old"
            elif defect == "attempt":
                attempt = "old"
            elif defect == "terminal":
                status = "active"
        summary = ["task", "task", "takler.task", status, False, generation, attempt]
        runtime = [None] * 17
        runtime[3] = int(not new)
        if value is not None:
            runtime[16] = dict(progress=value)
            runtime[11] = [
                dict(name="progress", min_value=0, max_value=1000, value=value)
            ]
            if phase == "W" and defect == "meter":
                runtime[16]["progress"] -= 1
        return (
            json.dumps(
                [
                    "put",
                    [task["path"], "/", [], summary, [[], [], runtime, []]],
                    None,
                    None,
                ],
                separators=(",", ":"),
            )
            + "\n"
        )

    for phase, pin in zip(("V", "W", "X", "end"), references, strict=True):
        with (tmp_path / f"installed-{phase}.ndjson").open("w") as output:
            output.write(row(meter, phase, pin["ns"]))
            for task in receipts:
                if phase == "end" and defect == "missing" and task == receipts[-1]:
                    continue
                output.write(row(task, phase))

    if defect == "none":
        assert check_installations(tmp_path, receipts, meter, references, writes) == [
            0,
            60,
            64,
            600,
        ]
    else:
        with pytest.raises(ValueError, match=defect):
            check_installations(tmp_path, receipts, meter, references, writes)
