import asyncio
import os
from time import monotonic

from takler_test_suite.replay.driver import Operation, schedule, session


def test_absolute_schedule_keeps_each_actor_in_order():
    async def run():
        zero = monotonic()
        release = asyncio.Event()
        starts = []

        async def send(op, due):
            starts.append((op.id, due))
            if op.id == "a":
                await asyncio.wait_for(release.wait(), 1)
            if op.id == "c":
                release.set()

        await schedule(
            [
                Operation("a", 0, 1, "init"),
                Operation("b", 0, 1, "done"),
                Operation("c", 0.01, 2, "init"),
            ],
            zero,
            send,
        )
        assert starts == [("a", zero), ("c", zero + 0.01), ("b", zero)]

    asyncio.run(run())


def test_loopback_server_has_its_own_process(tmp_path):
    async def run():
        async with session(tmp_path) as driver:
            assert driver.ready["pid"] != os.getpid()
            assert len(driver.ready["paths"]) == 6
            await driver.ping()

    asyncio.run(run())
