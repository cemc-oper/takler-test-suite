"""The frozen workload, independent clocks and contention checks."""

from collections import Counter

import pytest

from takler_test_suite.replay.samples import WRITE, load
from takler_test_suite.schedule.audit import (
    Difference,
    check_traffic,
    clock_boundary,
    ranks,
)
from takler_test_suite.schedule.plan import fingerprint, inputs
from takler_test_suite.schedule.traffic import extra_plan


def test_control_and_mixed_keep_the_frozen_chain_and_independent_targets():
    assert (
        fingerprint(inputs("idle"))
        == "c30c3672d862bf5741a85fb28ce38ff34ca607cdb85b80950b6710758200254d"
    )
    assert (
        fingerprint(inputs("chain"))
        == "c54482c0ef2e3bedac801d9aa3be4800a7123dcd3bf20352e108f44530ce7870"
    )
    plan = inputs("mixed")
    assert plan["rows"] == inputs("chain")["rows"]
    extra = list(extra_plan(plan))
    assert Counter(k for k, *_ in extra) == {
        "meter": 201,
        WRITE: 231,
        "ping": 600,
        "query": 600,
    }
    assert set(due // 10**9 for k, i, a, due in extra if a is not None) == {15}
    assert len(set(a for k, i, a, due in extra if a is not None)) == 432
    for kind in ("query", "ping"):
        assert [d for k, i, a, d in extra if k == kind] == [
            i * 100_000_000 for i in range(600)
        ]


def test_clock_inputs_span_the_minute_and_alignment_rejects_ambiguous_clocks():
    clock = inputs("clock")
    assert Counter(
        (row["time_only"], row["offset_ns"] < 0) for row in clock["rows"]
    ) == {(True, True): 60, (False, False): 60}
    due = 60_000_000_000
    service = dict(start=dict(utc_ns=1), clocks=[(1, due - 1000), (2001, due + 1000)])
    ready = dict(due_wall_ns=due)
    assert clock_boundary(service, ready) == 1001
    service["clocks"][1] = (2_000_000_000, due + 1)
    with pytest.raises(Difference, match="alignment"):
        clock_boundary(service, ready)
    service["clocks"] = [(i, due + i % 2 - 1) for i in range(4)]
    with pytest.raises(Difference, match="crossing count 2"):
        clock_boundary(service, ready)


def test_two_contending_flows_and_the_third_control_are_distinct():
    paths = ranks(load()[1])
    plan = inputs("limit")
    assert [paths[r["target"]].split("/")[1] for r in plan["rows"]] == [
        "f000",
        "f000",
        "f001",
        "f000",
        "f001",
        "f001",
        "f002",
        "f002",
    ]
    assert list(extra_plan(plan)) == [
        ("set", 0, 1, 300_000_000),
        ("clear", 0, 1, 450_000_000),
    ]


def test_required_background_lanes_cannot_be_dropped():
    data = dict(
        plan=inputs("mixed"),
        ready={},
        traffic=[],
        service=dict(start=dict(ns=0), final=dict(tasks={})),
    )
    with pytest.raises(Difference, match="missing traffic"):
        check_traffic(data, {}, True)


def test_published_meter_shape_and_identity_are_both_checked():
    meter = dict(name="progress", value=1, min_value=0, max_value=100)
    data = dict(
        plan=dict(rows=[], load=dict(meters=1, writes=0, reads=0, at_ns=3, width_ns=1)),
        ready=dict(paths=["/f/background"], extra_attempts=["current"]),
        traffic=[
            dict(
                kind="meter",
                index=0,
                actor=0,
                planned=4,
                sent=4,
                ack=8,
                flag=0,
                path="/f/background",
                attempt="current",
            )
        ],
        service=dict(
            start=dict(ns=1),
            final=dict(
                tasks={
                    "/f/background": dict(
                        attempt="current", status="active", meters=[meter]
                    )
                }
            ),
        ),
    )
    check_traffic(data, {}, False)
    meter["value"] = 0
    with pytest.raises(Difference, match="background report"):
        check_traffic(data, {}, False)
    meter["value"] = 1
    data["traffic"][0]["attempt"] = "previous"
    with pytest.raises(Difference, match="background report"):
        check_traffic(data, {}, False)
