"""Retain the original plan even if the client stops before the last send."""

import asyncio
import math
from collections import Counter
from dataclasses import asdict

import grpc

from .clock import monotonic, sleep_until
from .driver import schedule
from .faults import FAULTS, inject
from .samples import CHILD, WRITE


def channel(kind):
    if kind in CHILD or kind == "meter":
        return "child"
    if kind == "submit":
        return "admission"
    if kind == WRITE:
        return "local_write"
    return kind


def quantiles(samples):
    values = sorted(samples)
    if not values:
        return {"n": 0}
    return {
        "n": len(values),
        **{
            name: round(values[math.ceil(q * len(values)) - 1], 3)
            for name, q in (("p50", 0.5), ("p95", 0.95), ("p99", 0.99), ("max", 1))
        },
    }


def latency(rows):
    sent = [r for r in rows if r["sent"] is not None]
    finished = [r for r in sent if r["finished"] is not None]
    return dict(
        planned=len(rows),
        sent=len(sent),
        outcomes=dict(Counter(r["outcome"] for r in rows)),
        before_send_ms=quantiles(1000 * (r["sent"] - r["due"]) for r in sent),
        after_send_ms=quantiles(1000 * (r["finished"] - r["sent"]) for r in finished),
        total_ms=quantiles(1000 * (r["finished"] - r["due"]) for r in finished),
        service_ms=quantiles(
            1000 * (r["receipt"]["service_finished"] - r["receipt"]["service_started"])
            for r in finished
            if "service_finished" in r.get("receipt", {})
        ),
        over_one_second=sum(r["finished"] - r["due"] > 1 for r in finished),
    )


class Ledger:
    def __init__(self, steps, zero):
        self.zero = zero
        self.rows = {}
        self.retries = []
        for op in steps:
            if op.id in self.rows:
                raise ValueError(f"Duplicate operation {op.id}")
            self.rows[op.id] = dict(
                **asdict(op),
                channel=channel(op.kind),
                due=zero + op.offset,
                sent=None,
                finished=None,
                outcome="unsent",
            )

    async def issue(self, op, call, *, retry=False):
        row = self.rows[op.id]
        if retry:
            if row["sent"] is None:
                raise ValueError("Cannot retry an unsent operation")
            row = dict(
                row, retry_of=op.id, id=f"retry-{len(self.retries)}", finished=None
            )
            row.pop("receipt", None)
            row.pop("error", None)
            self.retries.append(row)
        elif row["sent"] is not None:
            raise ValueError(f"Already sent {op.id}")
        row.update(sent=monotonic(), outcome="pending")
        try:
            receipt = await call(op)
            if receipt.get("rpcs"):
                # Worker hand-off can precede the actual first query RPC.
                row["dispatch"] = row["sent"]
                row["sent"] = receipt["rpcs"][0]["start_ns"] / 1e9
            row.update(
                receipt=receipt,
                outcome="ok"
                if receipt["flag"] == 0
                else receipt.get("outcome", "rejected"),
            )
        except grpc.aio.AioRpcError as error:
            code = error.code()
            if code == grpc.StatusCode.DEADLINE_EXCEEDED:
                outcome = "timeout"
            elif code in (
                grpc.StatusCode.INVALID_ARGUMENT,
                grpc.StatusCode.PERMISSION_DENIED,
                grpc.StatusCode.UNAUTHENTICATED,
            ):
                outcome = "rejected"
            else:
                outcome = "unknown"
            row.update(outcome=outcome, error=code.name)
        except TimeoutError:
            row.update(outcome="timeout")
        except ConnectionError as error:
            row.update(outcome="unknown", error=type(error).__name__)
        finally:
            row["finished"] = monotonic()
            if row["outcome"] == "pending":
                row["outcome"] = "unknown"

    def summary(self):
        rows = list(self.rows.values())
        return {
            "channels": {
                name: latency([r for r in rows if r["channel"] == name])
                for name in sorted({r["channel"] for r in rows})
            },
            "retries": latency(self.retries),
        }

    def export(self):
        return dict(
            zero=self.zero,
            operations=list(self.rows.values()),
            retries=self.retries,
            summary=self.summary(),
        )


class _DrainExpired(Exception):
    """The replay clock reached the fixed end of the drain interval."""


async def replay(driver, plan, steps, ledger, *, drain=30, fault=None, retired=None):
    deadline = ledger.zero + plan["seconds"] + drain

    async def send(op, due):
        row = ledger.rows[op.id]
        if monotonic() >= deadline:
            row["reason"] = "cutoff"
        elif op.id == FAULTS.get(fault):
            await inject(ledger, driver, op, fault, retired)
        elif row["channel"] == "child" and op.actor not in driver.attempts:
            row["reason"] = "no_attempt"
        else:
            await ledger.issue(op, driver.call)

    async def cutoff():
        await sleep_until(deadline)
        raise _DrainExpired

    try:
        async with asyncio.TaskGroup() as tasks:
            timer = tasks.create_task(cutoff())
            await schedule(steps, ledger.zero, send)
            await sleep_until(ledger.zero + plan["seconds"])
            timer.cancel()
    except* _DrainExpired:
        for row in ledger.rows.values():
            if row["outcome"] == "unsent":
                row["reason"] = "cutoff"
