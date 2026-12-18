"""CAP-007 admission test during the first 106,300-leaf transfer."""

import asyncio
import json

from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns, sleep_until
from ..replay.driver import session
from ..schedule.audit import audit
from ..schedule.burst import play_burst
from ..schedule.plan import inputs
from ..schedule.provenance import environment
from .reference import verify
from .window import change, independent


async def cross(driver, revision):
    async with asyncio.timeout(50):
        while True:
            sample = await driver.fixtures.request("monitor-clock", None)
            if sample["revision"] - revision > 1024:
                return sample
            await asyncio.sleep(0.01)


async def update(evidence, driver, trigger):
    meters = []
    try:
        for i in range(600):
            due = trigger + i * 100_000_000
            await sleep_until(due / 1e9)
            meters.append(dict(planned=due, **await change(driver, i + 1)))
        await sleep_until((trigger + 60_000_000_000) / 1e9)
    finally:
        evidence.write_json("meters.json", meters)


async def read(channel, driver, control, evidence):
    revision = control["base"]["revision"]
    if control["held"]:
        await channel.expect("held")
        control["release"] = await cross(driver, revision)
        channel.process.stdin.write(b"release\n")
        await channel.process.stdin.drain()
    await channel.expect("installed")
    await channel.send("read", phase="W")
    await channel.expect("installed")
    await asyncio.sleep(0.25)
    await channel.send("read", phase="X")
    await channel.expect("installed")
    control["crossed"] = await cross(driver, revision)
    control["reset"] = await driver.fixtures.request("monitor-history", None)
    evidence.write_json("history.json", control)


def validate(directory, held):
    def load(name):
        return json.loads((directory / f"{name}.json").read_text())

    log = load("reader")
    reports = [r for r in log if r["kind"] == "installed"]
    require([r["phase"] for r in reports] == ["V", "W", "X", "end"], "wrong targets")
    base, w, x, end = reports
    pins = verify(directory, reports)
    history = load("history")
    revision = history["base"]["revision"]
    reset = history["reset"]
    require(
        revision == base["target"][0] and history["held"] is held,
        "wrong initial revision",
    )
    require(
        reset["revision"] > revision + 1024
        and reset["kind"] == "reset"
        and reset["reason"] == "history_expired"
        and reset["lost"],
        "history not crossed",
    )
    require(base["first"] < base["last"] and base["pages"] > 1, "single page")
    if held:
        barrier = [r for r in log if r["kind"] == "held"]
        release = history["release"]
        require(
            len(barrier) == 1
            and base["first"] <= barrier[0]["ns"] <= release["ns"] < base["last"]
            and release["revision"] > revision + 1024,
            "missing barrier",
        )
    require(
        base["nodes"] == 112643 and all(p["nodes"] == base["nodes"] for p in pins),
        "incomplete tree",
    )
    operations = load("operations")
    require(
        len(operations) == 2
        and all(
            base["first"] < o["sent"] <= o["ack"] < base["last"] for o in operations
        ),
        "event outside download",
    )
    publications = load("published")
    point = base["target"]
    before = pins[0]["ns"]
    targets = {}
    for row in publications:
        target = row["target"]
        require(
            target[0] == point[0] + int(row["tree"])
            and point[1] <= target[1] <= point[1] + 1
            and target != point
            and row["ns"] >= before,
            "publication gap",
        )
        point = target
        before = row["ns"]
        targets[tuple(target)] = before
    for p in pins[1:]:
        require(targets[tuple(p["target"])] <= p["ns"], "unpublished pin")
    meters = load("meters")
    commits = [r for r in publications if r["meter"] is not None]
    require(len(meters) == len(commits) == 600, "missing meter")
    for i, (command, commit) in enumerate(zip(meters, commits, strict=True)):
        require(
            command["flag"] == 0
            and command["value"] == commit["meter"] == i + 1
            and commit["tree"]
            and operations[0]["planned"] + i * 100_000_000
            == command["planned"]
            <= command["sent"]
            <= commit["ns"]
            <= command["ack"],
            "meter mismatch",
        )
    require(
        base["confirmed"] <= w["begin"]
        and w["confirmed"] <= x["begin"]
        and x["confirmed"] < commits[-1]["ns"] < end["begin"]
        and end["target"] == point,
        "not caught up during writes",
    )
    require(
        any(pins[1]["ns"] < c["ns"] <= pins[2]["ns"] < x["installed"] for c in commits),
        "no W-X write",
    )
    during = [
        r
        for r in publications
        if r["tree"] and base["first"] <= r["ns"] <= base["last"]
    ]
    extra = sum(r["meter"] is not None for r in during)
    require(not held or len(during) > 1024, "held transfer did not cross history")
    require(
        len(load("receipts")) == 516 and len(load("reports")) == 1032,
        "incomplete executor",
    )
    return dict(
        mode="held" if held else "burst",
        pages=base["pages"],
        nodes=base["nodes"],
        compared=len(pins),
        receipts=516,
        callbacks=1032,
        meter_writes=len(commits),
        old_reset=reset["reason"],
        revisions=len(during),
        scheduler=len(during) - extra,
        meter=extra,
        crossed=len(during) > 1024,
        positions=[p["target"] for p in pins],
        installed_ms=[
            round((r["installed"] - base["begin"]) / 1e6, 3) for r in reports
        ],
        confirmed_ms=[
            round((r["confirmed"] - base["begin"]) / 1e6, 3) for r in reports
        ],
        last_write_ms=round((commits[-1]["ns"] - base["begin"]) / 1e6, 3),
    )


async def run_burst(evidence, size):
    plan = inputs("burst-512-fast")
    directory = evidence.directory
    evidence.write_json("environment.json", environment())
    evidence.write_json("plan.json", plan)
    held = size == "held"
    async with session(
        directory,
        plan["window"],
        startup=240,
        shutdown=120,
        peer="takler_test_suite.full_monitor.peer",
    ) as driver:
        evidence.write_json("ready.json", driver.ready)
        async with independent(evidence, driver) as channel:
            control = dict(
                held=held, base=await driver.fixtures.request("monitor-base", None)
            )
            await channel.send("read", phase="V", hold=2 if held else 0)
            first = await channel.expect("first")
            require(
                first["more"] and first["target"][0] == control["base"]["revision"],
                "first page",
            )

            async def background(trigger):
                async with asyncio.TaskGroup() as group:
                    group.create_task(update(evidence, driver, trigger))
                    group.create_task(read(channel, driver, control, evidence))
                await channel.send("read", phase="end")
                await channel.expect("installed")
                # Stop collecting before shutdown publishes the service transition.
                await channel.close()
                control["finish"] = monotonic_ns()
                evidence.write_json("history.json", control)

            await play_burst(evidence, driver, plan, True, background=background)
    require(audit(evidence)["n"] == 516, "missing scheduling evidence")
    return validate(directory, held)
