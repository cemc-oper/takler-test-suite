"""Send real child reports and point reads during long Shell controls.

This is an extra diagnostic. The original CAP-006/007 plans issue the reports
after each control returns. Those windows retain their original denominators.
"""

import argparse
import asyncio
import json
from pathlib import Path

from takler.server.protocol import takler_pb2 as pb

from ..harness.runtime import require
from ..replay.clock import monotonic_ns as now
from ..replay.driver import Operation, session
from ..replay.query import Reader
from ..schedule.batch import persist
from ..schedule.faults import replacement
from ..schedule.plan import fingerprint, inputs
from .inputs import private_root

PEER = "takler_test_suite.schedule.peer"


def read_node(reader, path):
    sent = now()
    view = reader.client.read_snapshot(scope_path=path, depth=0)
    node = view.get(path)
    require(len(view.nodes) == 1 and node is not None, "Missing public leaf")
    return dict(
        sent=sent,
        ack=now(),
        status=node.status,
        attempt=node.attempt_id,
        generation=view.flow_generations["/" + path.split("/", 2)[1]],
        path=path,
    )


def verify(trial):
    command = trial["command"]
    require(command in ("requeue", "replace"), "Unknown control")
    control, child, overlap = (trial[key] for key in ("control", "child", "read"))
    require(
        not control["flag"]
        and not child["flag"]
        and all(
            control["sent"] < op["sent"] < control["ack"] and op["sent"] < op["ack"]
            for op in (child, overlap)
        ),
        "Missing concurrent report or read",
    )
    first = trial["before"]
    last = trial["after"]
    origin, updated = first["target"], last["target"]
    old, active = first["holder"], last["holder"]
    require(
        old["attempt"] == active["attempt"] == child["attempt"]
        and old["attempt"]
        and old["path"] == active["path"] == child["path"] != origin["path"]
        and old["generation"] == active["generation"]
        and origin["path"] == overlap["path"] == updated["path"] == control["path"]
        and origin["attempt"]
        and max(v["ack"] for v in first.values()) < control["sent"]
        and max(op["ack"] for op in (child, control, overlap))
        < min(v["sent"] for v in last.values())
        and all(r["ack"] > r["sent"] for r in (*first.values(), *last.values())),
        "Wrong holder or observation order",
    )
    keys = ("status", "generation", "attempt")
    states = {"before": origin, "after": updated}
    if command == "requeue":
        # Requeue clears the old attempt. A later scheduler pass submits
        # the next one, so a coherent read may see the queued task.
        states["queued"] = dict(origin, status="queued", attempt=None)
    seen = [s for s, row in states.items() if all(overlap[k] == row[k] for k in keys)]
    require(len(seen) == 1, "Public query saw a mixed control state")
    if command == "requeue":
        require(
            child["kind"] == "init"
            and [old["status"], active["status"]] == ["submitted", "active"]
            and origin["status"] == updated["status"] == "submitted"
            and origin["generation"] == updated["generation"]
            and origin["attempt"] != updated["attempt"]
            and updated["attempt"],
            "Requeue did not supersede the queued attempt",
        )
    else:
        require(
            child["kind"] == "done"
            and [old["status"], active["status"]] == ["active", "complete"]
            and origin["status"] == "complete"
            and updated["status"] == "queued"
            and origin["generation"] != updated["generation"]
            and not updated["attempt"],
            "Replacement changed another attempt or retained the old generation",
        )

    def ms(value):
        return round(value / 1e6, 3)

    return dict(
        command=command,
        control_ms=ms(control["ack"] - control["sent"]),
        report_ms=ms(child["ack"] - child["sent"]),
        read_ms=ms(overlap["ack"] - overlap["sent"]),
        read_phase=seen[0],
        report_visible_ms=ms(active["ack"] - child["sent"]),
        target_visible_ms=ms(updated["ack"] - control["sent"]),
    )


async def concurrent(driver, reader, command, target, holder, report, wait_for_stage):
    async def view():
        return dict(
            target=await asyncio.to_thread(read_node, reader, target),
            holder=await asyncio.to_thread(read_node, reader, holder),
        )

    before = await view()

    async def control():
        if command == "requeue":
            message = pb.RequeueCommand(node_path=[target])
            start = now()
            result = await driver.stub.RunCommandRequeue(message, timeout=20)
            end = now()
            (part,) = result.results
            require(part.target == target and not part.flag, "Wrong control target")
        else:
            message = pb.ReplaceCommand(target_path="/f011", flow=replacement())
            start = now()
            result = await driver.stub.RunCommandReplace(message, timeout=90)
            end = now()
        return dict(sent=start, ack=end, flag=result.flag, path=target)

    async def during():
        await asyncio.sleep(0.25)
        return await asyncio.gather(
            report(), asyncio.to_thread(read_node, reader, target)
        )

    op, (child, observed) = await asyncio.gather(control(), during())
    if command == "requeue":
        await wait_for_stage("requeued")
    after = await view()
    return dict(
        command=command,
        before=before,
        after=after,
        control=op,
        child=child,
        read=observed,
    )


STAGES = {
    "waiting": (18, 16),
    "requeued": (19, 16),
    "drained": (0, 0),
    "replacing": (1, 1),
    "finished": (0, 0),
}


def at_stage(state, stage):
    pending, running = STAGES[stage]
    return (
        state["pending"] == pending
        and state["running"] == state["open_commands"] == running
        and state["queued"] == pending - running
        and state["permits"] == 16 - running
    )


async def exercise(driver, reader, root):
    plan = inputs("faults")
    ready = driver.ready
    require(
        ready["plan"] == fingerprint(plan)
        and ready["nodes"] == plan["leaves"] + plan["ancestors"],
        "Wrong graph",
    )
    persist(root / "ready.json", ready)
    driver.attempts.update(enumerate(ready["attempts"]))
    base = len(plan["gates"])
    paths = ready["paths"][base:]
    fixtures = driver.fixtures
    received = {}
    reports = []

    async def call(i, kind, attempt=None, *, stale=False):
        start = now()
        reply = await driver.call(Operation(kind, 0, i, kind), attempt_override=attempt)
        row = dict(kind=kind, sent=start, ack=now(), **reply)
        reports.append(row)
        require(reply["flag"] == (32 if stale else 0), "Unexpected reply")
        return row

    async def fire(gate):
        await call(gate, "event")
        await call(gate, "done")

    async def receive(expected):
        remaining = set(expected)
        while remaining:
            item = await asyncio.wait_for(fixtures.submissions.get(), 15)
            i = paths.index(item["path"])
            require(i in remaining and i not in received, "Unexpected submission")
            received[i] = item
            remaining.remove(i)

    async def release(i, outcome="ok"):
        await fixtures.request(
            "accept", base + i, attempt=received[i]["attempt"], outcome=outcome
        )

    async def suspend(path):
        result = await driver.stub.RunCommandSuspend(
            pb.SuspendCommand(node_path=[path]), timeout=20
        )
        (item,) = result.results
        require(
            not result.flag and not item.flag and item.target == path, "Suspend failed"
        )

    stages = {}

    async def wait_for_stage(stage):
        async with asyncio.timeout(15):
            while True:
                state = await fixtures.request("capacity", None)
                stages[stage] = state
                if at_stage(state, stage):
                    return
                await asyncio.sleep(0.01)

    trials = []

    async def overlap(command, kind, index):
        trial = await concurrent(
            driver,
            reader,
            command,
            paths[index],
            paths[2],
            lambda: call(base + 2, kind, received[2]["attempt"]),
            wait_for_stage,
        )
        trials.append(trial)
        persist(root / "observations.json", trials)
        return trial

    await fixtures.request("start", None, measure=True)
    try:
        await fire(2)
        await receive(range(2, 18))
        await wait_for_stage("waiting")
        await suspend(paths[18])
        queued = await overlap("requeue", "init", 19)
        await call(base + 19, "done", queued["before"]["target"]["attempt"], stale=True)
        for i in range(2, 18):
            await release(i)
        await receive([19])
        require(
            received[19]["attempt"] == queued["after"]["target"]["attempt"],
            "Wrong retry",
        )
        await release(19)
        for i in [*range(3, 18), 19]:
            await call(base + i, "init", received[i]["attempt"])
            await call(base + i, "done", received[i]["attempt"])
        await wait_for_stage("drained")
        await fire(3)
        await receive([20])
        attempt = received[20]["attempt"]
        await call(base + 20, "init", attempt)
        await call(base + 20, "done", attempt)
        await suspend("/f011")
        await wait_for_stage("replacing")
        await overlap("replace", "done", 20)
        await release(20, "late")
        await call(base + 20, "done", attempt, stale=True)
        await wait_for_stage("finished")
        await fixtures.request("finish", None)
        require(fixtures.submissions.empty(), "Unexpected launch")
    finally:
        persist(
            root / "driver.json",
            dict(received=received, reports=reports, stages=stages),
        )


async def run(root):
    async with session(root, "faults", peer=PEER) as driver:
        reader = Reader(driver.ready["port"])
        try:
            async with asyncio.timeout(180):
                await exercise(driver, reader, root)
        finally:
            reader.channel.close()


def verify_jobs(ready, actions, final, observations):
    """Reconstruct all gate, child and stale calls from the actual submissions."""
    queued, replace = observations
    reports = actions["reports"]
    plan = inputs("faults")
    base = len(plan["gates"])
    require(
        ready["plan"] == fingerprint(plan)
        and ready["nodes"] == plan["leaves"] + plan["ancestors"],
        "Different fault graph",
    )
    receipts = actions["received"]
    expected = []
    for gate in (2, 3):
        path = ready["paths"][gate]
        attempt = ready["attempts"][gate]
        for kind in ("event", "done"):
            expected.append((path, attempt, kind, 0))
        indices = [*range(2, 18), 19] if gate == 2 else [20]
        for i in indices:
            job = receipts[str(i)]
            path = ready["paths"][base + i]
            state = final[path]
            require(
                job["path"] == path
                and job["generation"] == ready["generations"][base + i]
                and job["tries"] == 1
                and job["attempt"],
                "Unmatched receipt",
            )
            if i != 20:
                require(
                    state["status"] == "complete"
                    and all(
                        job[k] == state[k] for k in ("attempt", "generation", "tries")
                    ),
                    "Wrong final job",
                )
            expected.append((path, job["attempt"], "init", 0))
            if i == 2:
                stale = queued["before"]["target"]
                expected.append((stale["path"], stale["attempt"], "done", 32))
            else:
                expected.append((path, job["attempt"], "done", 0))
    holder = receipts["2"]
    stale = replace["before"]["target"]
    expected.extend(
        [
            (holder["path"], holder["attempt"], "done", 0),
            (stale["path"], stale["attempt"], "done", 32),
        ]
    )
    retry = final[ready["paths"][base + 18]]
    replaced = final[stale["path"]]
    require(
        retry["suspended"]
        and retry["status"] == "aborted"
        and replaced["status"] == "queued"
        and not replaced["attempt"]
        and replaced["generation"] == replace["after"]["target"]["generation"]
        and [(r["path"], r["attempt"], r["kind"], r["flag"]) for r in reports]
        == expected
        and all(r["sent"] < r["ack"] for r in reports)
        and all(a["ack"] < b["sent"] for a, b in zip(reports, reports[1:])),
        "Wrong callback order, result or final state",
    )


def review(root):
    def read(key):
        return json.loads((root / (key + ".json")).read_bytes())

    observations = read("observations")
    queued, replace = observations
    actions = read("driver")
    cleanup = read("replay-cleanup")
    final = read("service")["final"]["tasks"]
    holder = queued["after"]["holder"]
    receipts = actions["received"]
    stages = actions["stages"]
    require(
        [x["command"] for x in observations] == ["requeue", "replace"]
        and set(stages) == set(STAGES)
        and all(at_stage(stages[stage], stage) for stage in STAGES)
        and stages["waiting"]["ns"]
        < queued["control"]["sent"]
        < queued["control"]["ack"]
        < stages["requeued"]["ns"]
        < queued["after"]["target"]["sent"]
        < stages["drained"]["ns"]
        < stages["replacing"]["ns"]
        < replace["control"]["sent"]
        < replace["control"]["ack"]
        < stages["finished"]["ns"]
        and receipts["19"]["attempt"] == queued["after"]["target"]["attempt"]
        and receipts["20"]["attempt"] == replace["before"]["target"]["attempt"]
        and cleanup["cleanup_verified"]
        and not cleanup["returncode"]
        and cleanup["port_free"]
        and not cleanup["forced"]
        and cleanup["fixture_closed"]
        and set(map(int, receipts)) == set(range(2, 18)) | {19, 20}
        and len({r["attempt"] for r in receipts.values()}) == 18
        and holder["attempt"]
        == replace["before"]["holder"]["attempt"]
        == receipts["2"]["attempt"]
        and all(actions["reports"].count(x["child"]) == 1 for x in observations),
        "Incomplete diagnostic",
    )
    verify_jobs(read("ready"), actions, final, observations)
    return [verify(x) for x in observations]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    if args.execute:
        require(not args.root.exists(), "Refuse to replace a diagnostic")
        asyncio.run(run(private_root(args.root)))
    print(json.dumps(review(args.root)))


if __name__ == "__main__":
    main()
