"""Absolute-time driver and independent mock executor for CAP-006."""

import asyncio
import json
import time

from ..replay.clock import monotonic_ns, sleep_until
from .provenance import Boundary
from ..replay.driver import Operation, session
from ..replay.environment import sample_resources
from .audit import audit
from .plan import fingerprint
from .traffic import Traffic, wall_time, ping_rows
from ..replay.probe import monitor as probe, finish_probe


async def play(evidence, driver, plan, measure, ping):
    ready = driver.ready
    if (
        ready["plan"] != fingerprint(plan)
        or ready["nodes"] != plan["leaves"] + plan["ancestors"]
    ):
        raise ValueError("peer graph mismatch")
    evidence.write_json("ready.json", ready)
    if "fault" in plan:
        from .faults import play_faults

        return await play_faults(evidence, driver, plan, measure)
    if "burst" in plan:
        from .burst import play_burst

        return await play_burst(evidence, driver, plan, measure)
    rows = plan["rows"]
    n = len(rows)
    driver.attempts.update(enumerate(ready["attempts"]))
    driver.attempts.update(enumerate(ready["extra_attempts"], 2 * n))
    targets = {path: i + n for i, path in enumerate(ready["paths"][n : 2 * n])}
    traffic = Traffic(driver, plan)
    await traffic.prepare()
    operations, receipts, reports = [], [], []
    complete = asyncio.Event()
    if not n:
        complete.set()
    boundary = Boundary(driver, evidence)
    start = await boundary.record("start", measure=measure)
    zero = start["ns"]
    if ping is not None:
        ping.stdin.write(json.dumps([zero / 1e9, plan["seconds"]]).encode() + b"\n")
        await ping.stdin.drain()
    wall = ready["due_wall_ns"]
    if wall and wall - start["utc_ns"] < 10 * 10**9:
        raise RuntimeError("insufficient time before the selected minute")

    async def send(row):
        if wall:
            planned = await wall_time(wall + row["offset_ns"])
        else:
            planned = zero + row["offset_ns"]
            await sleep_until(planned / 1e9)
        sent = monotonic_ns()
        utc_sent = time.time_ns()
        op = Operation(str(row["id"]), 0, row["id"], row["kind"])
        reply = await driver.call(op)
        operations.append(
            dict(
                id=row["id"],
                planned=planned,
                sent=sent,
                utc_sent=utc_sent,
                ack=monotonic_ns(),
                **reply,
            )
        )

    async def report(receipt):
        actor = targets[receipt["path"]]
        planned = receipt["accepted"]
        for kind in ("init", "done"):
            if kind == "done" and (hold := rows[actor - n].get("hold_ns")):
                planned = max(planned, receipt["accepted"] + hold)
                await sleep_until(planned / 1e9)
            sent = monotonic_ns()
            reply = await driver.call(
                Operation(kind, 0, actor, kind), attempt_override=receipt["attempt"]
            )
            reports.append(
                dict(kind=kind, planned=planned, sent=sent, ack=monotonic_ns(), **reply)
            )
            planned = reports[-1]["ack"]
        if len(reports) >= 2 * n:
            complete.set()

    async def accept():
        async with asyncio.TaskGroup() as tasks:
            while True:
                item = await driver.fixtures.submissions.get()
                receipt = dict(item, accepted=monotonic_ns())
                receipts.append(receipt)
                if receipt["path"] in targets:
                    tasks.create_task(report(receipt))

    try:
        async with asyncio.TaskGroup() as tasks:
            executor = tasks.create_task(accept())
            for row in rows:
                tasks.create_task(send(row))
            background = [
                tasks.create_task(traffic.send(zero, *step)) for step in traffic.steps
            ]
            if wall:
                await wall_time(wall + plan["seconds"] * 10**9)
            else:
                await sleep_until(zero / 1e9 + plan["seconds"])
            try:
                async with asyncio.timeout(plan["drain_seconds"]):
                    await complete.wait()
                    await asyncio.gather(*background)
                    if ping is not None:
                        await finish_probe(
                            ping, evidence.directory, zero / 1e9, plan["seconds"]
                        )
                        source = json.loads(
                            (evidence.directory / "ping.json").read_bytes()
                        )
                        traffic.rows.extend(ping_rows(source, zero))
            except TimeoutError:
                evidence.record("drain_timeout")
            await boundary.record("finish")
            executor.cancel()
    finally:
        traffic.close()
        evidence.write_json("traffic.json", traffic.rows)
        evidence.write_json("operations.json", operations)
        evidence.write_json("receipts.json", receipts)
        evidence.write_json("reports.json", reports)


async def run(evidence, plan, *, measure=True):
    evidence.write_json("plan.json", plan)
    async with session(
        evidence.directory,
        plan["window"],
        startup=240,
        shutdown=40,
        peer="takler_test_suite.schedule.peer",
    ) as driver:
        stop = asyncio.Event()
        monitor = asyncio.create_task(
            sample_resources(evidence.directory, driver.ready["pid"], stop)
        )
        try:
            async with probe(
                evidence.directory, driver.ready["port"], "load" in plan
            ) as ping:
                await play(evidence, driver, plan, measure, ping)
        finally:
            stop.set()
            await monitor

    if "fault" in plan:
        from .recovery import restart

        await asyncio.to_thread(
            restart, evidence.directory, plan["fault"]["recovery_seconds"]
        )

    def read(name):
        return json.loads((evidence.directory / f"{name}.json").read_text())

    service = read("service")
    latency = audit(evidence, measure)
    details = {}
    if "fault" in plan and measure:
        from .fault_audit import outcomes
        from .audit import read as load_evidence

        details["faults"] = outcomes(load_evidence(evidence.directory))
    return dict(
        **details,
        latency_ms=latency,
        mode=read("ready")["mode"],
        plan=fingerprint(plan),
        measured=measure,
        calls=service["calls"],
        received=len(read("receipts")),
        authorized=service["counts"].get("authorized", 0),
        dropped=service["dropped"],
    )
