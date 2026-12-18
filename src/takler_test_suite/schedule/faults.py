"""Drive faults with child and operator RPCs while submit wrappers are live."""

import asyncio

from takler.core import Flow
from takler.serialization import export_definition
from takler.server.protocol import takler_pb2 as pb

from ..replay.clock import monotonic_ns
from .provenance import Boundary
from ..replay.driver import Operation
from ..replay.samples import load
from .audit import ranks


def replacement():
    """Keep the four original leaf names but install a fresh generation."""
    flow = Flow("f011")
    group = flow.add_container("g0000")
    for path in ranks(load()[1])[-4:]:
        group.add_task(path.rsplit("/", 1)[1])
    return export_definition(flow).model_dump_json().encode()


async def play_faults(evidence, driver, plan, measure):
    ready = driver.ready
    base = len(plan["gates"])
    paths = ready["paths"][base:]
    driver.attempts.update(enumerate(ready["attempts"]))
    request = driver.fixtures.request
    boundary = Boundary(driver, evidence)
    actions, commands, receipts, reports, stages = [], [], [], [], {}

    async def fire(gate):
        for kind in ("event", "done"):
            sent = monotonic_ns()
            reply = await driver.call(Operation(kind, 0, gate, kind))
            actions.append(
                dict(kind=kind, actor=gate, sent=sent, ack=monotonic_ns(), **reply)
            )
            if reply["flag"]:
                raise ValueError("unexpected gate reply")

    async def operator(kind, path):
        sent = monotonic_ns()
        if kind == "replace":
            result = await driver.stub.RunCommandReplace(
                pb.ReplaceCommand(target_path=path, flow=replacement()), timeout=90
            )
            flag = result.flag
        else:
            call = getattr(driver.stub, "RunCommand" + kind.title())
            command = getattr(pb, kind.title() + "Command")
            result = await call(command(node_path=[path]), timeout=20)
            (item,) = result.results
            flag = result.flag or item.flag or int(item.target != path)
        actions.append(
            dict(kind=kind, path=path, flag=flag, sent=sent, ack=monotonic_ns())
        )
        if flag:
            raise ValueError("operator command failed: " + kind)

    async def report(i, attempt, stale=False):
        for kind in ("done",) if stale else ("init", "done"):
            sent = monotonic_ns()
            result = await driver.call(
                Operation(kind, 0, base + i, kind), attempt_override=attempt
            )
            reports.append(
                dict(
                    id=i,
                    kind=kind,
                    stale=stale,
                    sent=sent,
                    ack=monotonic_ns(),
                    **result,
                )
            )
            if result["flag"] != (32 if stale else 0):
                raise ValueError("unexpected report result")

    async def receive(indices, outcome="ok"):
        pending = set(indices)
        group = []
        while pending:
            item = await driver.fixtures.submissions.get()
            i = paths.index(item["path"])
            if i not in pending:
                raise ValueError("unexpected external command")
            pending.remove(i)
            item.update(id=i, outcome=outcome, arrived=monotonic_ns())
            commands.append(item)
            group.append(item)
            if outcome != "reject":
                receipts.append(
                    dict(
                        id=i,
                        accepted=monotonic_ns(),
                        **{
                            k: item[k]
                            for k in ("path", "attempt", "generation", "tries")
                        },
                    )
                )
        return group

    async def answer(group):
        for item in group:
            item["released"] = await request(
                "accept",
                base + item["id"],
                attempt=item["attempt"],
                outcome=item["outcome"],
            )

    async def snapshot(label, pending, running):
        while True:
            state = await request("capacity", None)
            if state["pending"] == pending and state["running"] == running:
                break
            await asyncio.sleep(0.01)
        stages[label] = dict(capacity=state, **(await request("state", None)))
        if boundary.monitor and label in (
            "waiting",
            "requeued",
            "before_replace",
            "replaced",
            "stopping",
            "drained",
        ):
            await boundary.monitor.boundary(label)
        return stages[label]["tasks"]

    try:
        await boundary.record("start", measure=measure)
        async with asyncio.timeout(plan["fault"]["deadline"]):
            for i, outcome in enumerate(("reject", "lost")):
                await fire(i)
                await answer(await receive([i], outcome))
                await snapshot(outcome, 0, 0)

            # The last two commands are waiting for a process, already authorized.
            await fire(2)
            holders = await receive(range(2, 18))
            before = await snapshot("waiting", 18, 16)
            await operator("suspend", paths[18])
            await operator("requeue", paths[19])
            await snapshot("requeued", 19, 16)
            await report(19, before[paths[19]]["attempt"], stale=True)
            await answer(holders)
            retry = await receive([19])
            await answer(retry)
            for item in holders + retry:
                await report(item["id"], item["attempt"])
            await snapshot("resumed", 0, 0)

            # The job finishes before its wrapper. Neither a stale failure
            # callback nor an old Complete may change the replacement task.
            await fire(3)
            (old,) = await receive([20], "late")
            await report(20, old["attempt"])
            await operator("suspend", "/f011")
            await snapshot("before_replace", 1, 1)
            await operator("replace", "/f011")
            await answer([old])
            await report(20, old["attempt"], stale=True)
            await snapshot("replaced", 0, 0)

            # Stop with sixteen accepted jobs and a definite non-start. The
            # wrappers return after the service closes its launch gate.
            await fire(4)
            in_flight = await receive(range(21, 37))
            await snapshot("stopping", 17, 16)
            stages["stop"] = await request("shutdown", None)
            await snapshot("stopped", 16, 16)
            await answer(in_flight)
            await snapshot("drained", 0, 0)
            stages["save"] = await request("checkpoint", None)
            await boundary.record("finish")
            if stages["save"]["flag"] or not driver.fixtures.submissions.empty():
                raise ValueError("checkpoint failed or unexpected launch")
    finally:
        for name, items in (
            ("operations", actions),
            ("commands", commands),
            ("receipts", receipts),
            ("reports", reports),
            ("stages", stages),
        ):
            evidence.write_json(name + ".json", items)
