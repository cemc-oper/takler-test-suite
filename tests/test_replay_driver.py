import asyncio
import os

from takler_test_suite.replay.clock import monotonic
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


def test_fixture_publishes_each_marker_at_its_own_offset(tmp_path):
    from takler_test_suite.replay.driver import operations
    from takler_test_suite.replay.samples import WRITE
    from takler_test_suite.replay.tree import SMOKE

    async def run():
        async with session(tmp_path) as driver:
            await driver.prepare(SMOKE)
            zero = monotonic()
            evidence = {}

            async def send(op, due):
                result = await driver.call(op)
                assert result["flag"] == 0
                evidence[op.id] = (due - zero, result)

            await schedule(operations(SMOKE), zero, send)
            assert evidence["step-4"][0] < evidence["step-6"][0]
            for i, actor in [(4, 2), (5, 4)]:
                row = evidence[f"step-{i}"][1]
                assert row["version"] > row["previous_version"]
                assert row["value"] == f"value-{actor}-0"
                assert row["service_started"] <= row["service_finished"]
                assert row["attempt"] == driver.attempts[actor]
                assert "bytes" not in row
            repeated = await driver.call(Operation("repeat", 0, 4, WRITE, 1))
            assert repeated["version"] > evidence["step-5"][1]["version"]
            assert repeated["value"] == "value-4-1"

    asyncio.run(run())


def test_interrupted_driver_closes_owned_resources(tmp_path):
    import json

    import pytest

    async def run():
        with pytest.raises(asyncio.CancelledError):
            async with session(tmp_path):
                asyncio.current_task().cancel()
                await asyncio.sleep(0)

    asyncio.run(run())
    cleanup = json.loads((tmp_path / "replay-cleanup.json").read_bytes())
    assert cleanup["returncode"] == 0 and not cleanup["forced"]
    assert cleanup["port_free"] and cleanup["fixture_closed"]
    with pytest.raises(ProcessLookupError):
        os.kill(cleanup["pid"], 0)


def test_early_service_exit_interrupts_the_client(tmp_path):
    import json
    import signal

    import pytest

    async def run():
        with pytest.raises(ExceptionGroup) as error:
            async with session(tmp_path) as driver:
                os.kill(driver.ready["pid"], signal.SIGKILL)
                await asyncio.wait_for(asyncio.Event().wait(), 3)
        assert isinstance(error.value.exceptions[0], ConnectionError)

    asyncio.run(run())
    cleanup = json.loads((tmp_path / "replay-cleanup.json").read_bytes())
    assert cleanup["returncode"] == -signal.SIGKILL and cleanup["port_free"]
    assert cleanup["fixture_closed"]


def test_startup_timeout_reaps_the_child(tmp_path):
    import json

    import pytest

    async def run():
        with pytest.raises(TimeoutError):
            async with session(tmp_path, startup=0):
                pytest.fail("unexpected startup")

    asyncio.run(run())
    cleanup = json.loads((tmp_path / "replay-cleanup.json").read_bytes())
    assert cleanup["returncode"] is not None and cleanup["fixture_closed"]
    with pytest.raises(ProcessLookupError):
        os.kill(cleanup["pid"], 0)
