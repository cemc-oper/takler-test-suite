"""The fault denominator counts authorizations, launches and receipts separately."""

from collections import Counter
from copy import deepcopy

import pytest

from takler_test_suite.schedule.audit import Difference
from takler_test_suite.schedule.fault_audit import recovery, reports
from takler_test_suite.schedule.plan import inputs


def test_expected_losses_have_explicit_owners():
    plan = inputs("faults")
    rows = plan["rows"]
    assert len({row["target"] for row in rows}) == 38
    assert Counter(row["position"] for row in rows) == {
        "reject": 1,
        "lost": 1,
        "hold": 16,
        "pause": 1,
        "requeue": 1,
        "replace": 1,
        "flight": 16,
        "stop": 1,
    }
    assert sum(r["authorizations"] for r in rows) == 39
    assert sum(r["launches"] for r in rows) == 36
    assert sum(r["launches"] and r["position"] != "reject" for r in rows) == 35
    assert sum(r["position"] in ("lost", "flight") for r in rows) == 17


@pytest.fixture
def snapshot():
    paths = [f"/job{i}" for i in range(38)]
    flight = sorted([paths[1], *paths[21:37]])
    final = dict(
        version=6,
        count=112643,
        tasks={p: dict(status="submitted", unknown=p == paths[1]) for p in flight},
        limits=dict(remote=1),
    )
    ready = dict(pid=11, flows=list(range(12)))
    save = dict(
        flag=0,
        version=5,
        start=10,
        pinned=11,
        prepared=12,
        published=13,
        end=14,
        saved_at="now",
    )
    state = dict(
        summary=dict(
            source="primary",
            saved_at="now",
            fallback=False,
            effective_status="halted",
            flow_count=12,
            node_count=112642,
            in_flight_count=17,
        ),
        private=True,
        credentials=flight,
        status="halted",
        causes=["recovery"],
        counts={},
        pid=12,
        unexpected=0,
        start=20,
        end=21,
        final=deepcopy(final),
    )
    data = dict(
        plan=inputs("faults"),
        ready=ready,
        service=dict(final=final, end=dict(ns=18)),
        stages=dict(save=save, drained=dict(deepcopy(final), version=5)),
        recovered=state,
    )
    recovery(data, paths)
    return data, paths


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("late", "restart gate"),
        ("resume", "restart gate"),
        ("lost", "in-flight"),
        ("identity", "restored tasks"),
        ("release", "restored limits"),
        ("permissions", "save"),
        ("checkpoint", "save"),
    ],
)
def test_recovery_rejects_incomplete_or_mutated_snapshots(snapshot, fault, reason):
    data, paths = snapshot
    result = data["recovered"]
    if fault == "late":
        result["unexpected"] += 1
    elif fault == "resume":
        result["status"] = "running"
    elif fault == "lost":
        result["credentials"].remove(paths[1])
    elif fault == "identity":
        result["final"]["tasks"][paths[1]]["unknown"] = False
    elif fault == "release":
        result["final"]["limits"]["remote"] = 0
    elif fault == "permissions":
        result["private"] = False
    elif fault == "checkpoint":
        data["stages"]["save"]["version"] -= 1
    with pytest.raises(Difference, match=reason):
        recovery(data, paths)


def test_old_completions_must_be_rejected_for_the_correct_attempt():
    paths = [f"/job{i}" for i in range(38)]
    attempts = [f"try{i}" for i in range(38)]
    actions = [
        dict(
            id=i,
            path=paths[i],
            kind=k,
            stale=False,
            flag=0,
            attempt=attempts[i],
            sent=2,
            ack=3,
        )
        for i in (*range(2, 18), 19, 20)
        for k in ("init", "done")
    ]
    for i, attempt in ((19, "previous"), (20, attempts[20])):
        actions.append(
            dict(
                id=i,
                path=paths[i],
                kind="done",
                stale=True,
                flag=32,
                attempt=attempt,
                sent=5,
                ack=6,
            )
        )
    data = dict(
        reports=actions,
        stages=dict(
            waiting=dict(tasks={paths[19]: dict(attempt="previous")}),
            requeued=dict(ns=4),
        ),
        operations=[dict(ack=4)] * 12,
    )
    assert len(reports(data, paths, attempts)) == 36
    actions[-1]["flag"] = 0
    with pytest.raises(Difference, match="stale"):
        reports(data, paths, attempts)
    actions[-1]["flag"] = 32
    actions[-2]["attempt"] = attempts[19]
    with pytest.raises(Difference, match="stale"):
        reports(data, paths, attempts)
