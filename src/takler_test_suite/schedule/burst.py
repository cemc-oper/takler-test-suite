"""Fan out through two real Events and acknowledge commands out of process."""

import asyncio

from ..replay.clock import monotonic_ns, sleep_until
from .provenance import Boundary
from ..replay.driver import Operation


async def play_burst(evidence, driver, plan, measure, *, background=None):
    ready = driver.ready
    spec = plan["burst"]
    size = spec["size"]
    n = len(plan["rows"])
    base = len(plan["gates"])
    ids = {path: i for i, path in enumerate(ready["paths"][base:], base)}
    driver.attempts.update(enumerate(ready["attempts"]))
    request = driver.fixtures.request
    boundary = Boundary(driver, evidence)
    operations, receipts, reports, barriers = [], [], [], {}
    first = asyncio.Event()
    ordinary = asyncio.Event()
    complete = asyncio.Event()
    waiting = asyncio.Queue()
    callbacks = asyncio.Queue()

    async def fire(actor, planned):
        await sleep_until(planned / 1e9)
        sent = monotonic_ns()
        reply = await driver.call(Operation(f"gate-{actor}", 0, actor, "event"))
        operations.append(
            dict(id=actor, planned=planned, sent=sent, ack=monotonic_ns(), **reply)
        )
        if reply["flag"]:
            raise ValueError("gate not applied")

    async def receive(item, batch=None):
        actor = ids[item["path"]]
        rec = dict(item, accepted=monotonic_ns(), batch=batch)
        receipts.append(rec)
        if "rendered" in item:
            rec["released"] = await request("accept", actor, attempt=item["attempt"])
        callbacks.put_nowait((actor, item))

    async def report():
        # Each job reports in order. The executor can still receive new work
        # when all callback lanes are busy on the single gRPC connection.
        while True:
            actor, item = await callbacks.get()
            for kind in ("init", "done"):
                sent = monotonic_ns()
                reply = await driver.call(
                    Operation(kind, 0, actor, kind), attempt_override=item["attempt"]
                )
                reports.append(dict(kind=kind, sent=sent, ack=monotonic_ns(), **reply))
                if reply["flag"]:
                    raise ValueError("unexpected child reply")
            if "rendered" not in item:
                ordinary.set()
            if len(reports) == 2 * n:
                complete.set()

    async def listen(group):
        while True:
            item = await driver.fixtures.submissions.get()
            if "rendered" in item:
                first.set()
                if spec["slow"]:
                    waiting.put_nowait(item)
                    continue
            group.create_task(receive(item))

    async def plateau(name, extra):
        pending = min(size + extra, spec["pending"])
        while True:
            state = await request("capacity", None)
            if (
                state["pending"] == pending
                and state["running"] == spec["running"]
                and state["open_commands"] == spec["running"]
                and (size <= pending or "f001" in state["tails"])
                and (not extra or size + extra <= pending or "f002" in state["tails"])
            ):
                barriers[name] = await request("capacity", None, snapshot=True)
                return
            await asyncio.sleep(0.01)

    async def release(group):
        batch = 0
        while True:
            item = await waiting.get()
            batch += 1
            await sleep_until((monotonic_ns() + spec["batch_ns"]) / 1e9)
            group.create_task(receive(item, batch))
            for _ in range(min(waiting.qsize(), spec["running"] - 1)):
                group.create_task(receive(waiting.get_nowait(), batch))

    try:
        start = await boundary.record("start", measure=measure)
        async with asyncio.TaskGroup() as group:
            if background is not None:
                group.create_task(background(start["ns"] + spec["gate_ns"]))
            listener = group.create_task(listen(group))
            workers = [group.create_task(report()) for _ in range(spec["report_lanes"])]
            async with asyncio.timeout(spec["barrier_seconds"]):
                await fire(0, start["ns"] + spec["gate_ns"])
                await first.wait()
                if spec["slow"]:
                    await ordinary.wait()
                    await plateau("large", 0)
                await fire(1, monotonic_ns())
                if spec["slow"]:
                    await plateau("joined", 3)
            barriers["open"] = monotonic_ns()
            pump = group.create_task(release(group)) if spec["slow"] else None
            async with asyncio.timeout(plan["drain_seconds"]):
                await complete.wait()
                while True:
                    state = await request("capacity", None)
                    if not state["pending"] and not state["flows"]:
                        barriers["drained"] = state
                        break
                    await asyncio.sleep(0.01)
            if pump:
                pump.cancel()
            listener.cancel()
            for worker in workers:
                worker.cancel()
        await boundary.record("finish")
    finally:
        evidence.write_json("barriers.json", barriers)
        evidence.write_json("operations.json", operations)
        evidence.write_json("receipts.json", receipts)
        evidence.write_json("reports.json", reports)
