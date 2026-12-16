"""Compare each response with the original operation and submission identity."""

from collections import Counter

from .driver import operations
from .samples import WRITE


def audit_operations(plan, ledger, paths, attempts):
    differences = []
    counts = Counter()
    for op in operations(plan):
        actor = op.actor
        row = ledger.rows[op.id]
        receipt = row.get("receipt", {})
        expected = dict(
            outcome="ok",
            kind=op.kind,
            actor=actor,
            path=paths[actor],
            attempt=attempts.get(actor),
        )
        actual = dict(
            outcome=row["outcome"],
            kind=row["kind"],
            actor=row["actor"],
            path=receipt.get("path"),
            attempt=receipt.get("attempt"),
        )
        if op.kind == WRITE:
            expected.update(value=f"value-{actor}-{op.index}", published=True)
            actual.update(
                value=receipt.get("value"),
                published=receipt.get("version", -1)
                > receipt.get("previous_version", 0),
            )
        if expected != actual or not expected["attempt"]:
            differences.append(
                dict(id=op.id, actor=actor, expected=expected, actual=actual)
            )
        else:
            counts[op.kind] += 1
    return dict(matched=dict(counts), differences=differences)


def flash_peak(ledger):
    """Select by scheduled second, retaining unsent work and delayed replies."""
    from .ledger import latency

    peak = [
        r
        for r in ledger.rows.values()
        if r["channel"] == "child" and 15 <= r["offset"] < 16
    ]
    return dict(source_time="16:32:58", offset=15, **latency(peak))
