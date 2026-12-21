import asyncio

import pytest

from takler_test_suite.replay import clock


def test_early_loop_wakeups_keep_the_absolute_replay_deadline(monkeypatch):
    delays = []
    readings = iter([1, 3.5, 4])

    async def early_wakeup(seconds):
        delays.append(seconds)

    monkeypatch.setattr(clock, "monotonic", lambda: next(readings))
    monkeypatch.setattr(clock.asyncio, "sleep", early_wakeup)
    asyncio.run(clock.sleep_until(4))
    assert delays == pytest.approx([2.4, 0.4])


@pytest.mark.parametrize("rates", [(0.93,), (1.07,), (1.04, 0.94), (0.94, 1.04)])
@pytest.mark.parametrize("due", [0.001, 0.005, 15.995670995, 60.0])
def test_adjusted_clock_rate_does_not_spread_a_burst(monkeypatch, rates, due):
    now = 0.0
    delays = []

    async def elapse(seconds):
        nonlocal now
        assert 0 < seconds <= due - now and len(delays) < 16
        rate = rates[len(delays) % len(rates)]
        delays.append(seconds)
        # Simulate a finite timer resolution on a differently paced clock.
        now += max(0.000001, seconds / rate)

    monkeypatch.setattr(clock, "monotonic", lambda: now)
    monkeypatch.setattr(clock.asyncio, "sleep", elapse)
    asyncio.run(clock.sleep_until(due))
    assert due <= now < due + 0.0004


def test_cancel_during_recheck_propagates(monkeypatch):
    async def cancel():
        task = asyncio.create_task(clock.sleep_until(60))
        await asyncio.sleep(0)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

    monkeypatch.setattr(clock, "monotonic", lambda: 0)
    asyncio.run(cancel())


def test_late_operations_still_yield_to_other_lanes(monkeypatch):
    delays = []

    async def yield_once(seconds):
        delays.append(seconds)

    monkeypatch.setattr(clock, "monotonic", lambda: 12)
    monkeypatch.setattr(clock.asyncio, "sleep", yield_once)
    asyncio.run(clock.sleep_until(5))
    assert delays == [0]
