"""Keep CAP-005 on the same unadjusted Linux clock in every process."""

import asyncio
from time import CLOCK_MONOTONIC_RAW, clock_gettime_ns

CLOCK_NAME = "CLOCK_MONOTONIC_RAW"


def monotonic_ns():
    return clock_gettime_ns(CLOCK_MONOTONIC_RAW)


def monotonic():
    return monotonic_ns() / 1e9


async def sleep_until(due):
    """An asyncio timer can wake early if its adjusted clock runs faster."""
    while True:
        await asyncio.sleep(max(0, due - monotonic()))
        if monotonic() >= due:
            return
