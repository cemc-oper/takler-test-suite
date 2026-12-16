"""Compare each response with the original operation and submission identity."""

from collections import Counter

from .driver import operations, read_operations
from .ledger import latency
from .samples import WRITE
from .tree import MARKER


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
        if op.kind == "init":
            expected["task_id"] = f"local{actor}"
            actual["task_id"] = receipt.get("task_id")
        if op.kind == "event":
            expected["event"] = f"e{op.index}"
            actual["event"] = receipt.get("event")
        if op.kind == "meter":
            expected["progress"] = op.index + 1
            actual["progress"] = receipt.get("progress")
        if op.kind == "force":
            expected.update(target=paths[actor] + ":ready", effect="applied")
            actual.update(target=receipt.get("target"), effect=receipt.get("effect"))
        if op.kind == WRITE:
            expected.update(value=f"value-{actor}-{op.index}", published=True)
            actual.update(
                value=receipt.get("value"),
                published=receipt.get("version", -1)
                > receipt.get("previous_version", 0),
            )
        if expected != actual or (
            plan["after"][actor] != "new" and not expected["attempt"]
        ):
            actual.update(
                flag=receipt.get("flag"),
                reason=row.get("reason", row.get("error", receipt.get("error"))),
            )
            differences.append(
                dict(id=op.id, actor=actor, expected=expected, actual=actual)
            )
        else:
            counts[op.kind] += 1
    for row in ledger.retries:
        differences.append(
            dict(
                id=row["retry_of"],
                actor=row["actor"],
                path=paths[row["actor"]],
                expected="single send",
                actual=row["id"],
            )
        )
    return dict(matched=dict(counts), differences=differences)


def flash_peak(ledger):
    """Select by scheduled second, retaining unsent work and delayed replies."""

    peak = [
        r
        for r in ledger.rows.values()
        if r["channel"] == "child" and 15 <= r["offset"] < 16
    ]
    return dict(
        source_time="16:32:58",
        offset=15,
        sent_in_second=sum(
            r["sent"] is not None and ledger.zero + 15 <= r["sent"] < ledger.zero + 16
            for r in peak
        ),
        finished_in_second=sum(
            r["finished"] is not None
            and ledger.zero + 15 <= r["finished"] < ledger.zero + 16
            for r in peak
        ),
        **latency(peak),
    )


def force_effects(ledger, ready, view):
    """Compare each distinct named target with the public view, even after a timeout."""
    targets = set()
    counts = Counter()
    by_outcome = {}
    for row in ledger.rows.values():
        if row["kind"] != "force":
            continue
        path = ready["paths"][row["actor"]]
        targets.add(path)
        node = view["selected"].get(path) or {}
        value = node.get("events", {}).get("ready")
        state = "missing"
        if isinstance(value, bool):
            state = "set" if value else "clear"
        counts[state] += 1
        by_outcome.setdefault(row["outcome"], Counter())[state] += 1
    return dict(targets=len(targets), states=dict(counts), by_outcome=by_outcome)


def field_differences(wanted, actual):
    if actual is None:
        yield "node", "present", "missing"
        return
    for field, value in wanted.items():
        observed = actual.get(field)
        if field == "attempt" and wanted["tries"] and not value:
            yield field, "live attempt", observed
        elif isinstance(value, dict) and isinstance(observed, dict):
            for name in sorted(value.keys() | observed.keys()):
                if value.get(name) != observed.get(name):
                    yield f"{field}.{name}", value.get(name), observed.get(name)
        elif value != observed:
            yield field, value, observed


def audit_state(plan, ready, attempts, view, results):
    differences = results["differences"]
    expected = {}
    sources = {}
    actor_by_path = {path: i for i, path in enumerate(ready["paths"])}
    for actor, (path, phase) in enumerate(
        zip(ready["paths"], plan["after"], strict=True)
    ):
        expected[path] = dict(
            status={"done": "complete", "new": "queued"}.get(phase, phase),
            attempt=attempts.get(actor),
            tries=int(phase != "new"),
            events={},
            meters={},
            parameters={},
        )
    for actor in plan.get("meter_paths", []):
        expected[ready["paths"][actor]]["meters"]["progress"] = 0
    for op in operations(plan):
        path = ready["paths"][op.actor]
        row = expected[path]
        if op.kind in ("submit", "init", "done"):
            sources[path, "status"] = op.id
        if op.kind == "submit":
            sources[path, "tries"] = sources[path, "attempt"] = op.id
        if op.kind == "force":
            sources[path, "events.ready"] = op.id
            row["events"]["ready"] = True
        if op.kind == "meter":
            sources[path, "meters.progress"] = op.id
            row["meters"]["progress"] = op.index + 1
        if op.kind == "event":
            sources[path, f"events.e{op.index}"] = op.id
            row["events"][f"e{op.index}"] = True
        if op.kind == WRITE:
            sources[path, f"parameters.{MARKER}"] = op.id
            row["parameters"][MARKER] = f"value-{op.actor}-{op.index}"
    expected[ready["idle"]] = dict(
        status="queued", attempt=None, tries=0, events={}, meters={}, parameters={}
    )
    states = Counter()
    owners = {}
    for path, wanted in expected.items():
        actual = view["selected"].get(path)
        # A later Complete cannot be the source of an earlier marker or event.
        for field, expected_value, actual_value in field_differences(wanted, actual):
            differences.append(
                dict(
                    id=sources.get((path, field), "boundary"),
                    stage="public_state",
                    actor=actor_by_path.get(path),
                    path=path,
                    field=field,
                    expected=expected_value,
                    actual=actual_value,
                )
            )
        if actual and path != ready["idle"]:
            states[actual["status"]] += 1
            if attempt := actual.get("attempt"):
                actor = actor_by_path[path]
                first = owners.setdefault(attempt, actor)
                if first != actor:
                    differences.append(
                        dict(
                            id=sources.get((path, "attempt"), "boundary"),
                            stage="public_state",
                            actor=actor,
                            field="attempt",
                            expected="distinct execution identity",
                            actual={"also_used_by": first},
                        )
                    )
    if view["nodes"] != ready["nodes"] + 1:
        differences.append(
            dict(id="tree-size", expected=ready["nodes"] + 1, actual=view["nodes"])
        )
    incoming = sum(p in ("active", "submitted") for p in plan["phases"])
    new = results["matched"].get("submit", 0)
    outgoing = states["active"] + states["submitted"]
    results["balance"] = dict(
        incoming=incoming,
        new=new,
        complete=states["complete"],
        outgoing=outgoing,
        states=dict(states),
        distinct_attempts=len(owners),
    )
    if incoming + new != outgoing + states["complete"]:
        differences.append(
            dict(
                id="balance",
                expected=incoming + new,
                actual=outgoing + states["complete"],
            )
        )


def audit_reads(plan, ledger, results):
    rows = []
    traffic = {}
    for op in read_operations(plan):
        row = ledger.rows[op.id]
        receipt = row.get("receipt", {})
        rows.append(receipt)
        kind = traffic.setdefault(op.kind, Counter())
        kind.update(
            succeeded=int(row["outcome"] == "ok"),
            rpc_calls=receipt.get("rpc_calls", 0),
            reply_bytes=receipt.get("reply_bytes", 0),
            retries=receipt.get("retries", 0),
            resets=int("reset" in receipt),
        )
        if (
            row["outcome"] != "ok"
            or not receipt.get("rpc_calls")
            or not receipt.get("reply_bytes")
        ):
            results["differences"].append(
                dict(
                    id=op.id,
                    expected=op.kind,
                    actual=row["outcome"],
                    error=receipt.get("error"),
                )
            )
    results["reads"] = dict(
        planned=len(rows),
        by_kind=dict(Counter(k for _, k in plan["reads"])),
        traffic_by_kind=traffic,
        succeeded=sum(r.get("flag") == 0 for r in rows),
        rpc_calls=sum(r.get("rpc_calls", 0) for r in rows),
        reply_bytes=sum(r.get("reply_bytes", 0) for r in rows),
        resets=sum("reset" in r for r in rows),
    )
