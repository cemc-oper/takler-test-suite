import asyncio

from takler_test_suite.replay import clock


def test_early_loop_wakeups_keep_the_absolute_replay_deadline(monkeypatch):
    delays = []
    readings = iter([1, 3.5, 3.5, 4])

    async def early_wakeup(seconds):
        delays.append(seconds)

    monkeypatch.setattr(clock, "monotonic", lambda: next(readings))
    monkeypatch.setattr(clock.asyncio, "sleep", early_wakeup)
    asyncio.run(clock.sleep_until(4))
    assert delays == [3, 0.5]


def test_late_operations_still_yield_to_other_lanes(monkeypatch):
    delays = []

    async def yield_once(seconds):
        delays.append(seconds)

    monkeypatch.setattr(clock, "monotonic", lambda: 12)
    monkeypatch.setattr(clock.asyncio, "sleep", yield_once)
    asyncio.run(clock.sleep_until(5))
    assert delays == [0]
