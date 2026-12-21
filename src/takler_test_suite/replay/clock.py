"""Keep CAP-005 on the same unadjusted Linux clock in every process."""

import asyncio
from time import CLOCK_MONOTONIC_RAW, clock_gettime_ns

CLOCK_NAME = "CLOCK_MONOTONIC_RAW"


def monotonic_ns():
    return clock_gettime_ns(CLOCK_MONOTONIC_RAW)


def monotonic():
    return monotonic_ns() / 1e9


async def sleep_until(due):
    """Wait for a raw deadline even when the loop clock runs fast or slow."""
    remaining = due - monotonic()
    while True:
        # Leave headroom for a slow adjusted clock. Geometric rechecks keep
        # long waits cheap. Only the final few milliseconds use a full wait.
        delay = remaining * 0.8 if remaining > 0.005 else max(0, remaining)
        await asyncio.sleep(delay)
        remaining = due - monotonic()
        if remaining <= 0:
            return
