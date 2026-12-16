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


def test_carry_in_and_live_attempts_are_separate(tmp_path):
    from takler_test_suite.replay.driver import operations
    from takler_test_suite.replay.tree import SMOKE

    async def run():
        async with session(tmp_path) as driver:
            prep = await driver.prepare(SMOKE)
            assert len(prep) == 6 and set(driver.attempts) == {0, 1, 3, 5}
            assert all(r["id"].startswith("prepare-") for r in prep)
            live = []

            async def command(op, due):
                result = await driver.call(op)
                assert result["attempt"] == driver.attempts[op.actor]
                assert result["path"] == driver.ready["paths"][op.actor]
                assert not result["flag"]
                live.append(op.id)

            await schedule(
                [op for op in operations(SMOKE) if op.kind != "alter_add_variable"],
                monotonic(),
                command,
            )
            assert len(live) == 8 and len(driver.attempts) == 6

    asyncio.run(run())
