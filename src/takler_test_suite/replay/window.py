"""Orchestrate one fresh replay and preserve evidence on interruption."""

import asyncio
import json
from datetime import datetime, timezone

from .audit import audit_operations, audit_reads, audit_state, flash_peak, force_effects
from .checkpoint import overlaps, validate_saved
from .clock import CLOCK_NAME, monotonic
from .driver import Operation, operations, read_operations, schedule, session
from .environment import sample_resources
from .faults import retire_attempt
from .ledger import Ledger, replay
from .probe import finish_probe, monitor, ping_plan
from .query import observe


def interference(window, variant):
    if variant == "checkpoint" and window in ("smoke", "post-busy"):
        return [
            Operation(
                "checkpoint",
                34.95 if window == "post-busy" else 0.015,
                None,
                "checkpoint",
            )
        ]
    if variant == "requeue" and window in ("smoke", "post-flash"):
        peak = 15 if window == "post-flash" else 0.06
        return [Operation("requeue", peak - 0.05, None, "requeue")]
    if variant != "base":
        raise ValueError("Unsupported interference")
    return []


async def run_window(
    evidence, window, plan, *, fault=None, variant="base", level="INFO", observer=None
):

    if fault and window != "smoke":
        raise ValueError("Faults require the small tree")
    controls = interference(window, variant)
    steps = operations(plan) + read_operations(plan)
    saving = variant == "checkpoint"
    options = (
        observer.session_options if observer else dict(shutdown=135 if saving else 10)
    )
    async with session(evidence.directory, window, level, **options) as driver:
        async with asyncio.timeout(90):
            retired = await retire_attempt(driver) if fault == "stale" else None
            prepared = await driver.prepare(plan)
            await asyncio.to_thread(
                driver.readers.prepare, steps, plan["phases"], driver.attempts
            )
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
        if observer:
            await observer.prepare(driver)
            await observer.before_start()
        async with monitor(
            evidence.directory, driver.ready["port"], window in ("post-flash", "smoke")
        ) as process:
            zero = monotonic() + 0.2
            if observer:
                observer.start(round(zero * 1e9))
            ledger = Ledger(steps + controls, zero)
            evidence.record(
                "replay",
                window=window,
                variant=variant,
                zero=zero,
                clock=CLOCK_NAME,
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
            stop = asyncio.Event()
            sampling = asyncio.create_task(
                sample_resources(evidence.directory, driver.ready["pid"], stop)
            )
            try:
                # A background save can outlast the request drain budget.
                async with asyncio.TaskGroup() as tasks:
                    if saving:
                        tasks.create_task(
                            schedule(
                                controls,
                                zero,
                                lambda op, due: ledger.issue(op, driver.call),
                            )
                        )
                    await replay(
                        driver,
                        plan,
                        steps if saving else steps + controls,
                        ledger,
                        fault=fault,
                        retired=retired,
                    )
                    elapsed = monotonic() - zero
                    timing = dict(
                        clock=CLOCK_NAME,
                        planned_s=plan["seconds"],
                        elapsed_s=elapsed,
                        drain_s=max(0, elapsed - plan["seconds"]),
                    )
                    evidence.record("replay_drained", **timing)
                try:
                    ping = await finish_probe(
                        process, evidence.directory, zero, plan["seconds"]
                    )
                except (
                    OSError,
                    ValueError,
                    KeyError,
                    RuntimeError,
                    TimeoutError,
                ) as error:
                    ping = {
                        "outcomes": {"interrupted": 1},
                        "error": type(error).__name__,
                    }
            finally:
                stop.set()
                evidence.write_json("operations.json", ledger.export())
                await asyncio.wait_for(sampling, 5)
        if observer:
            await observer.finish()
        results = audit_operations(plan, ledger, driver.ready["paths"], driver.attempts)
        results["timing"] = timing
        results["uncovered"] = {"label": plan["labels"]}
        audit_reads(plan, ledger, results)
        results["summary"] = ledger.summary()
        if ping:
            results["ping"] = ping
            if ping["outcomes"] != {"ok": len(ping_plan(plan["seconds"]))}:
                results["differences"].append(dict(id="ping", actual=ping["outcomes"]))
        if saving:
            row = ledger.rows["checkpoint"]
            if row["outcome"] == "ok":
                save = row["receipt"]
                results["checkpoint"] = dict(
                    **save,
                    window_offsets_s={
                        "planned": row["offset"],
                        "sent": row["sent"] - zero,
                        **{k: save[k] - zero for k in ("start", "pinned", "end")},
                    },
                    groups=overlaps(ledger.rows.values(), save),
                )
            else:
                results["differences"].append(
                    dict(id="checkpoint", expected="ok", actual=row["outcome"])
                )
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
        if "force" in results["summary"]["channels"]:
            effects = results["force"] = force_effects(ledger, driver.ready, view)
            planned = results["summary"]["channels"]["force"]["planned"]
            if effects["targets"] != planned:
                results["differences"].append(
                    dict(
                        id="force-targets", expected=planned, actual=effects["targets"]
                    )
                )
        evidence.write_json("reconciliation.json", results)
    if "checkpoint" in results:
        try:
            results["checkpoint"].update(
                validate_saved(evidence.directory, ledger, prepared)
            )
        except Exception as error:
            results["differences"].append(
                dict(id="checkpoint-restore", error=type(error).__name__)
            )
            evidence.write_json("reconciliation.json", results)
            raise
        evidence.write_json("reconciliation.json", results)
    return results
