import asyncio

import pytest

from takler_test_suite.replay.clock import monotonic
from takler_test_suite.replay.driver import Operation
from takler_test_suite.replay.ledger import Ledger, replay


def test_delayed_reply_keeps_other_deadlines_and_shows_both_waits():
    steps = [
        Operation("a", 0, 1, "init"),
        Operation("b", 0.005, 1, "done"),
        Operation("c", 0.01, 2, "init"),
    ]

    class Slow:
        attempts = {1: "x", 2: "y"}

        async def call(self, op):
            if op.id == "a":
                await asyncio.sleep(0.05)
            return {"flag": 0}

    ledger = Ledger(steps, monotonic())
    asyncio.run(replay(Slow(), {"seconds": 0.02}, steps, ledger))
    a, b, c = ledger.rows.values()
    assert c["sent"] < a["finished"] <= b["sent"]
    assert b["due"] == ledger.zero + 0.005 and c["due"] == ledger.zero + 0.01
    stats = ledger.summary()["channels"]["child"]
    assert stats["before_send_ms"]["max"] >= 40 and stats["after_send_ms"]["max"] >= 45


def test_cutoff_keeps_unsent_and_cancelled_calls():
    steps = [Operation("first", 0, 1, "init"), Operation("second", 0.001, 1, "done")]

    class Hung:
        attempts = {1: "x"}

        async def call(self, op):
            await asyncio.Event().wait()

    ledger = Ledger(steps, monotonic() + 0.01)
    asyncio.run(replay(Hung(), {"seconds": 0.02}, steps, ledger, drain=0.01))
    stats = ledger.summary()["channels"]["child"]
    assert stats["planned"] == 2 and stats["sent"] == 1
    assert stats["outcomes"] == {"unknown": 1, "unsent": 1}
    assert ledger.rows["second"]["reason"] == "cutoff"


def test_failure_classes_and_retry_accounting():
    steps = [Operation(str(i), 0, i, "init") for i in range(3)]

    async def run():
        async def call(op):
            if op.actor == 0:
                raise TimeoutError
            if op.actor == 1:
                raise ConnectionError
            return {"flag": 5}

        ledger = Ledger(steps, monotonic())
        for op in steps:
            await ledger.issue(op, call)
        await ledger.issue(steps[0], call, retry=True)
        assert ledger.summary()["channels"]["child"]["outcomes"] == {
            "unknown": 1,
            "timeout": 1,
            "rejected": 1,
        }
        assert ledger.retries[0]["retry_of"] == "0"
        assert ledger.summary()["retries"]["sent"] == 1
        with pytest.raises(ValueError, match="Already sent"):
            await ledger.issue(steps[1], call)

    asyncio.run(run())


def test_query_deadline_is_distinct_from_application_refusal():
    op = Operation("read", 0, None, "sync")
    ledger = Ledger([op], monotonic())

    async def timeout(op):
        return dict(
            flag=1, outcome="timeout", rpcs=[dict(start_ns=int(monotonic() * 1e9))]
        )

    asyncio.run(ledger.issue(op, timeout))
    row = ledger.rows["read"]
    assert row["outcome"] == "timeout"
    assert row["dispatch"] <= row["sent"] <= row["finished"]
