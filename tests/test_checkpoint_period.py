"""Qualifying time is counted on the service timer, not on civil time."""

import pytest

from takler_test_suite.checkpoints import period_batch, period_proof


def test_all_groups_require_real_periods_and_a_separate_hold():
    cfg = period_batch.specification()
    assert cfg["interval"] == 120 and not cfg["preflight"]
    assert sum(cfg["after_restart"][x["mode"]] for x in cfg["trials"]) == 3
    assert cfg["after_restart"]["error"] == 1
    assert len(cfg["trials"]) == 13 and cfg["trials"][-1] == dict(mode="held", round=1)
    for mode in ("normal", "error", "slow", "fallback"):
        assert sorted(s["round"] for s in cfg["trials"] if s["mode"] == mode) == [
            1,
            2,
            3,
        ]
        assert cfg["periods"][mode] == (3 if mode == "error" else 2)
    test = period_batch.specification(True)
    assert test["preflight"] and test["interval"] < 120 and len(test["trials"]) == 5


def test_no_catch_up_even_after_an_overrun():
    finish = dict(raw=130 * 10**9, mono=131 * 10**9)
    start = dict(raw=245 * 10**9, mono=251 * 10**9)
    assert period_proof.pause(finish, start, 120) == dict(
        wait_ms=120000, wait_raw_ms=115000
    )
    for gap in (0, 60 * 10**9, 120 * 10**9 - 1):
        with pytest.raises(ValueError, match="period measured"):
            period_proof.pause(finish, dict(start, mono=finish["mono"] + gap), 120)


def test_unresolved_work_ends_at_observation_instead_of_authorization():
    held = dict(
        fault=1,
        stopped=2,
        restart=3,
        selected=4,
        ping=5,
        queryable=6,
        observed_until=2000000006,
        cleanup=2100000000,
    )
    times = period_proof.verification_timeline(held, True)
    assert times[-1]["event"] == "observed_until" and times[-1]["step_ms"] == 2000
    with pytest.raises(ValueError, match="unresolved work"):
        period_proof.verification_timeline(dict(held, drained=9), True)
    with pytest.raises(ValueError, match="inverted"):
        period_proof.verification_timeline(dict(held, queryable=3), True)


def test_authorization_may_precede_the_terminal_reply():
    done = dict(
        fault=1,
        stopped=2,
        restart=3,
        selected=4,
        ping=5,
        queryable=6,
        reviewed=7,
        approved=8,
        resumed=9,
        original_exit=10,
        authorized=11,
        original_ack=12,
        accepted=13,
        drained=14,
        cleanup=15,
    )
    timeline = period_proof.verification_timeline(done, False)
    assert timeline[-1]["elapsed_ms"] == 13 / 1e6
    with pytest.raises(ValueError, match="inverted"):
        period_proof.verification_timeline(dict(done, authorized=7), False)
    with pytest.raises(ValueError, match="budget"):
        period_proof.verification_timeline(dict(done, cleanup=31 * 10**9), False)
