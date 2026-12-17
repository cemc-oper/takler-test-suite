"""Offline accounting from frozen ranks, RPCs, service samples and receipts."""

from collections import defaultdict
from hashlib import blake2s
import json
from math import ceil
from random import Random

from ..replay.samples import SEED, load
from ..replay.tree import SMALL
from .plan import fingerprint, inputs


def token(value):
    return blake2s(value.encode(), digest_size=16).hexdigest()


def ranks(shape):
    """Derive leaf paths from the histogram without any Takler objects."""
    rng = Random(SEED)
    parents = [f"/f{i:03d}" for i in range(shape["ancestor_counts_by_depth"]["1"])]
    names = []
    for d in range(1, len(shape["group_hist"]) + 1):
        pairs = [(g, t) for g, t, n in shape["group_hist"][str(d)] for _ in range(n)]
        rng.shuffle(pairs)
        lengths = [
            int(size)
            for size, n in sorted(shape["byte_hist_by_depth"][str(d + 1)].items())
            for _ in range(n)
        ]
        rng.shuffle(lengths)
        children = []
        for parent, (groups, tasks) in zip(parents, pairs, strict=True):
            children.extend(f"{parent}/g{i:04d}" for i in range(groups))
            for i in range(tasks):
                names.append(f"{parent}/t{i:03d}".ljust(lengths.pop(), "x"))
        parents = children
    # All containers precede task siblings. Sorting complete paths gives preorder.
    return sorted(names)


def distribution(values):
    ordered = sorted(values)
    return {
        "n": len(ordered),
        **(
            {
                f"p{p}": ordered[ceil(len(ordered) * p / 100) - 1]
                for p in (50, 95, 99, 100)
            }
            if ordered
            else {}
        ),
    }


class Difference(ValueError):
    def __init__(self, item, reason):
        self.item, self.reason = item, reason
        super().__init__(f"{item}: {reason}")


def require(condition, item, reason):
    if not condition:
        raise Difference(item, reason)


def one(items, item, reason):
    require(len(items) == 1, item, f"{reason} count {len(items)}")
    return items[0]


def reconcile(data, measure=True):
    plan, ready, service = (data[k] for k in ("plan", "ready", "service"))
    rows = plan["rows"]
    require(
        plan == inputs(plan["window"]) and ready["plan"] == fingerprint(plan),
        "plan",
        "input mismatch",
    )
    paths = ranks(SMALL if plan["window"] == "smoke" else load()[1])
    expected = [paths[r[k]] for k in ("source", "target") for r in rows]
    require(ready["paths"] == expected, "graph", "rank mismatch")
    require(
        len(paths) == plan["leaves"]
        and service["final"]["count"]
        == ready["nodes"] + 1
        == plan["ancestors"] + plan["leaves"] + 1,
        "graph",
        "node count",
    )
    require(not service["dropped"], "timing", "lost records")
    samples = defaultdict(list)
    operations = defaultdict(list)
    receipts = defaultdict(list)
    reports = defaultdict(list)
    for sample in service["samples"]:
        ns, kind, node, *_ = sample
        require(
            type(ns) is int
            and service["start"]["ns"] <= ns <= service["end"]["ns"] + 1_000_000_000,
            kind,
            "timestamp",
        )
        samples[node, kind].append(sample)
    for op in data["operations"]:
        operations[op["id"]].append(op)
    for rec in data["receipts"]:
        receipts[rec["path"]].append(rec)
    for report in data["reports"]:
        reports[report["path"], report["kind"]].append(report)
    results = []
    attempts = set(ready["attempts"])
    final = service["final"]["tasks"]
    for r in rows:
        i = r["id"]
        src, dst = paths[r["source"]], paths[r["target"]]
        op = one(operations[i], i, "input")
        require(not op["flag"] and op["path"] == src, i, "input target or response")
        if r["kind"] == "force":
            require(op["target"] == src + ":ready", i, "force target")
        else:
            require(op["attempt"] == ready["attempts"][i], i, "source attempt")
        require(
            op["planned"] == service["start"]["ns"] + r["offset_ns"]
            and op["planned"] <= op["sent"] <= op["ack"],
            i,
            "input clock",
        )
        source = final[src]
        require(
            source["status"] == ("complete" if r["kind"] == "done" else "active")
            and source["attempt"] == ready["attempts"][i],
            i,
            "source identity or state",
        )
        if r["kind"] == "meter":
            require(
                [(v["name"], v["value"]) for v in source["meters"]]
                == [("progress", 1)],
                i,
                "meter",
            )
        if r["kind"] in ("event", "force"):
            name = "ready" if r["kind"] == "force" else "e0"
            require(source["events"] == [dict(name=name, value=True)], i, "event")
        rec = one(receipts[dst], i, "receipt")
        generation = ready["generations"][i + len(rows)]
        attempt = rec["attempt"]
        require(rec["generation"] == generation, i, "receipt generation")
        require(
            attempt and attempt not in attempts and rec["tries"] == 1,
            i,
            "receipt attempt",
        )
        attempts.add(attempt)
        target = final[dst]
        require(
            target["attempt"] == attempt
            and target["generation"] == generation
            and target["tries"] == 1
            and target["status"] == "complete",
            i,
            "public final state",
        )
        previous = rec["accepted"]
        for kind in ("init", "done"):
            report = one(reports[dst, kind], i, kind)
            require(
                report["attempt"] == attempt
                and not report["flag"]
                and previous <= report["sent"] <= report["ack"],
                i,
                kind + " result",
            )
            previous = report["ack"]
        if not measure:
            continue
        applied = one(
            [
                s
                for s in samples[token(src), "applied"]
                if op["sent"] <= s[0] <= op["ack"]
            ],
            i,
            "effective write",
        )[0]
        checked = one(samples[token(dst), "checked"], i, "checked")[0]
        times = {}
        for kind in ("authorized", "submitted", "init", "complete"):
            ns, _, _, a, g, value = one(samples[token(dst), kind], i, kind)
            require(
                (a, g) == (token(attempt), token(generation)), i, kind + " identity"
            )
            if kind == "authorized":
                require(value == 1, i, "authorization try")
            times[kind] = ns
        auth = times["authorized"]
        require(
            applied
            <= checked
            <= auth
            <= times["submitted"]
            <= rec["accepted"]
            <= times["init"]
            <= times["complete"]
            <= previous,
            i,
            "causal order",
        )
        results.append(
            dict(
                id=i,
                kind=r["kind"],
                position=r["position"],
                ready=applied,
                checked=checked,
                **times,
                phase=(applied - service["start"]["ns"]) // 10**9 % 10,
                accepted=rec["accepted"],
                latency_ms=(auth - applied) / 1e6,
                response_ms=(op["ack"] - op["planned"]) / 1e6,
            )
        )
    n = len(rows)
    require(
        len(data["operations"]) == len(data["receipts"]) == n
        and len(data["reports"]) == 2 * n,
        "totals",
        "unexpected traffic",
    )
    if measure:
        require(
            sum(len(v) for (_, kind), v in samples.items() if kind == "authorized")
            == n,
            "totals",
            "unexpected authorization",
        )
    return results


def read(directory):
    return {
        name: json.loads((directory / f"{name}.json").read_text())
        for name in ("plan", "ready", "operations", "receipts", "reports", "service")
    }


def audit(evidence, measure=True):
    try:
        rows = reconcile(read(evidence.directory), measure)
    except Difference as error:
        evidence.write_json(
            "difference.json", dict(item=error.item, reason=error.reason)
        )
        raise
    evidence.write_json("matched.json", rows)
    return distribution(r["latency_ms"] for r in rows)
