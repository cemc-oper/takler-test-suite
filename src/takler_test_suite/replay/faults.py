"""Optional negative controls for the small plan. Keep the oracle unchanged."""

from dataclasses import replace

from takler.server.protocol import takler_pb2 as pb

from .driver import Operation

FAULTS = {
    "omit": "step-0",
    "duplicate": "step-0",
    "wrong_value": "step-4",
    "stale": "step-0",
    "wrong_target": "step-4",
}


async def retire_attempt(driver):
    receipt = await driver.call(Operation("retire", 0, 0, "submit"))
    path = receipt["path"]
    reply = await driver.stub.RunCommandRequeue(
        pb.RequeueCommand(node_path=[path]), timeout=5
    )
    if (
        reply.flag
        or len(reply.results) != 1
        or reply.results[0].flag
        or reply.results[0].target != path
    ):
        raise RuntimeError("Cannot retire the old attempt")
    return driver.attempts.pop(0)


async def inject(ledger, driver, op, fault, retired):
    if fault == "omit":
        ledger.rows[op.id]["reason"] = "injected_omission"
    elif fault == "duplicate":
        await ledger.issue(op, driver.call)
        await ledger.issue(op, driver.call, retry=True)
    elif fault == "wrong_target":
        await ledger.issue(
            replace(op, actor=4),
            lambda item: driver.call(item, value=f"value-{op.actor}-{op.index}"),
        )
    elif fault == "wrong_value":
        await ledger.issue(op, lambda item: driver.call(item, value="wrong"))
    elif fault == "stale":
        if not retired or retired == driver.attempts[op.actor]:
            raise ValueError("Missing stale attempt")
        await ledger.issue(op, lambda item: driver.call(item, attempt_override=retired))
    else:
        raise ValueError(fault)
