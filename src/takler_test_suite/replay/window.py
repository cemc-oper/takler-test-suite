"""Orchestrate one fresh replay and preserve evidence on interruption."""

import asyncio
from datetime import datetime, timezone
from time import monotonic

from .audit import audit_operations
from .driver import operations, session
from .ledger import Ledger, replay


async def run_window(evidence, window, plan):
    steps = operations(plan)
    async with session(evidence.directory, window) as driver:
        async with asyncio.timeout(90):
            prepared = await driver.prepare(plan)
        evidence.write_json(
            "preparation.json", dict(service=driver.ready, receipts=prepared)
        )
        zero = monotonic() + 0.2
        ledger = Ledger(steps, zero)
        evidence.record(
            "replay",
            window=window,
            zero=zero,
            seconds=plan["seconds"],
            arrival="same_second",
            utc=datetime.now(timezone.utc).isoformat(),
            monotonic=monotonic(),
        )
        try:
            await replay(driver, plan, steps, ledger)
        finally:
            evidence.write_json("operations.json", ledger.export())
        results = audit_operations(plan, ledger, driver.ready["paths"], driver.attempts)
        results["uncovered"] = {"label": plan["labels"], "read": len(plan["reads"])}
        results["summary"] = ledger.summary()
        evidence.write_json("reconciliation.json", results)
    return results
