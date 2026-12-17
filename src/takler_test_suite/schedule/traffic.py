"""Independent absolute-time input lanes for contention and service health."""

import asyncio
import time

from takler.server.protocol import takler_pb2 as pb

from ..replay.clock import monotonic_ns, sleep_until
from ..replay.driver import Operation
from ..replay.query import Workload
from ..replay.samples import WRITE


async def wall_time(due):
    # Recheck the actual wall clock. The adjusted event-loop clock can move
    # ahead of CLOCK_MONOTONIC_RAW or the service's local calendar.
    while (left := due - time.time_ns()) > 0:
        await asyncio.sleep(min(left / 1e9, 0.1))
    return monotonic_ns() - (time.time_ns() - due)


def extra_plan(plan):
    if "withdraw" in plan:
        spec = plan["withdraw"]
        for kind in ("set", "clear"):
            yield kind, 0, spec["actor"], spec[kind + "_ns"]
    if "load" in plan:
        spec = plan["load"]
        base = 2 * len(plan["rows"])
        for kind, count, offset in (
            ("meter", spec["meters"], base),
            (WRITE, spec["writes"], base + spec["meters"]),
        ):
            for i in range(count):
                yield kind, i, offset + i, spec["at_ns"] + spec["width_ns"] * i // count
        for i in range(spec["reads"]):
            yield "ping", i, None, i * 100_000_000
            yield "query", i, None, i * 100_000_000


class Traffic:
    def __init__(self, driver, plan):
        self.driver = driver
        self.steps = [step for step in extra_plan(plan) if step[0] != "ping"]
        self.rows = []
        self.readers = None
        self.locks = [asyncio.Lock() for _ in range(8)]

    async def prepare(self):
        if not any(k == "query" for k, *_ in self.steps):
            return
        ready = self.driver.ready
        self.readers = Workload({**ready, "paths": [ready["paths"][-1]]})
        probes = [Operation(str(i), 0, None, "query", i) for i in range(8)]
        await asyncio.to_thread(self.readers.prepare, probes, [], {})

    def close(self):
        if self.readers:
            self.readers.close()

    async def send(self, zero, kind, index, actor, offset):
        due = zero + offset
        await sleep_until(due / 1e9)
        sent = monotonic_ns()
        driver = self.driver
        op = Operation(str(index), 0, actor, kind)
        if kind == "query":
            lane = index % 8
            async with self.locks[lane]:
                reply = await asyncio.to_thread(
                    self.readers.read, Operation(str(index), 0, None, "query", lane)
                )
                sent = reply["rpcs"][0]["start_ns"]
        elif kind in ("set", "clear"):
            path = driver.ready["paths"][actor]
            state = pb.ForceCommand.set if kind == "set" else pb.ForceCommand.clear
            res = await driver.stub.RunCommandForce(
                pb.ForceCommand(path=[path + ":ready"], state=state), timeout=20
            )
            (item,) = res.results
            reply = dict(
                path=path,
                flag=res.flag or item.flag,
                target=item.target,
                effect=item.effect,
            )
        else:
            reply = await driver.call(op)
        self.rows.append(
            dict(
                kind=kind,
                index=index,
                actor=actor,
                planned=due,
                sent=sent,
                ack=monotonic_ns(),
                **reply,
            )
        )


def ping_rows(source, zero):
    for i, row in enumerate(source["operations"]):
        if row["outcome"] != "ok":
            raise ValueError("unexpected Ping result")
        yield dict(
            kind="ping",
            index=i,
            actor=None,
            flag=row["receipt"]["flag"],
            planned=zero + i * 100_000_000,
            sent=round(row["sent"] * 1e9),
            ack=round(row["finished"] * 1e9),
        )
