"""Measure each boundary on both sides of the inherited fixture channel."""

import asyncio
from hashlib import sha256
from pathlib import Path
import time

from takler_core_native import takler_core_native as native

from ..replay.clock import CLOCK_NAME, monotonic_ns
from ..replay.environment import environment as replay_environment, source_digest


def environment():
    return dict(
        replay_environment(), schedule_sha256=source_digest(Path(__file__).parent)
    )


def identity(level):
    return dict(
        api=native.SERVICE_API,
        binary=sha256(Path(native.__file__).read_bytes()).hexdigest(),
        clock=CLOCK_NAME,
        level=level,
        schedule=source_digest(Path(__file__).parent),
    )


def stamp():
    return dict(
        ns=monotonic_ns(), utc_ns=time.time_ns(), loop=asyncio.get_running_loop().time()
    )


class Boundary:
    def __init__(self, driver, evidence):
        self.request = driver.fixtures.request
        self.monitor = getattr(driver, "monitor", None)
        self.evidence = evidence
        self.times = {}

    async def record(self, name, **fields):
        if self.monitor and name == "start":
            await self.monitor.before_start()
        before = stamp()
        reply = await self.request(name, None, **fields)
        after = stamp()
        self.times[name] = dict(before=before, after=after)
        self.evidence.write_json("boundaries.json", self.times)
        if self.monitor and name == "start":
            self.monitor.start(reply["ns"])
        return reply
