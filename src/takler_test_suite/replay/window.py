"""Orchestrate one fresh replay and preserve evidence on interruption."""

import asyncio
import json
from datetime import datetime, timezone
from time import monotonic

from .audit import audit_operations, audit_reads, audit_state, flash_peak
from .driver import Operation, operations, session, read_operations
from .probe import monitor, finish_probe, ping_plan
from .query import observe
from .faults import retire_attempt
from .ledger import Ledger, replay


def interference(window, variant):
    if variant == "requeue" and window in ("smoke", "post-flash"):
        peak = 15 if window == "post-flash" else 0.06
        return [Operation("requeue", peak - 0.05, None, "requeue")]
    if variant != "base":
        raise ValueError("Unsupported interference")
    return []


async def run_window(evidence, window, plan, *, fault=None, variant="base"):

    if fault and window != "smoke":
        raise ValueError("Faults require the small tree")
    steps = operations(plan) + read_operations(plan) + interference(window, variant)
    async with session(evidence.directory, window) as driver:
        async with asyncio.timeout(90):
            retired = await retire_attempt(driver) if fault == "stale" else None
            prepared = await driver.prepare(plan)
            await asyncio.to_thread(driver.readers.prepare, steps)
        evidence.write_json(
            "preparation.json",
            dict(
                service=driver.ready,
                receipts=prepared,
                readers=driver.readers.warmup,
                retired=retired,
                fault=fault,
            ),
        )
        async with monitor(
            evidence.directory, driver.ready["port"], window in ("post-flash", "smoke")
        ) as process:
            zero = monotonic() + 0.2
            ledger = Ledger(steps, zero)
            evidence.record(
                "replay",
                window=window,
                variant=variant,
                zero=zero,
                seconds=plan["seconds"],
                arrival="same_second",
                utc=datetime.now(timezone.utc).isoformat(),
                monotonic=monotonic(),
            )
            if process:
                process.stdin.write(
                    json.dumps([zero, plan["seconds"]]).encode() + b"\n"
                )
                await asyncio.wait_for(process.stdin.drain(), 2)
            try:
                await replay(driver, plan, steps, ledger, fault=fault, retired=retired)
                ping = await finish_probe(process, evidence.directory)
            finally:
                evidence.write_json("operations.json", ledger.export())
        results = audit_operations(plan, ledger, driver.ready["paths"], driver.attempts)
        results["uncovered"] = {"label": plan["labels"]}
        audit_reads(plan, ledger, results)
        results["summary"] = ledger.summary()
        if ping:
            results["ping"] = ping
            if ping["outcomes"] != {"ok": len(ping_plan(plan["seconds"]))}:
                results["differences"].append(dict(id="ping", actual=ping["outcomes"]))
        if variant == "requeue":
            row = ledger.rows["requeue"]
            results["requeue"] = row
            if row["outcome"] != "ok":
                results["differences"].append(
                    dict(id="requeue", expected="ok", actual=row["outcome"])
                )
        if window == "post-flash":
            peak = results["peak"] = flash_peak(ledger)
            if peak["planned"] != 201 or peak["outcomes"] != {"ok": 201}:
                results["differences"].append(
                    {"id": "peak-15", "expected": 201, "actual": peak}
                )
        try:
            view = await asyncio.wait_for(asyncio.to_thread(observe, driver.ready), 120)
        except Exception as error:
            results["observation"] = "interrupted"
            results["differences"].append(
                dict(id="observation", error=type(error).__name__)
            )
            evidence.write_json("reconciliation.json", results)
            raise
        evidence.write_json("observed.json", view)
        results["observation"] = "complete"
        audit_state(plan, driver.ready, driver.attempts, view, results)
        evidence.write_json("reconciliation.json", results)
    return results
