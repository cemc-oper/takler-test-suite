"""Offline accounting from frozen ranks, RPCs, service samples and receipts."""

from bisect import bisect_left
from collections import defaultdict
from hashlib import blake2s
import json
from math import ceil
from random import Random

from ..replay.samples import SEED, WRITE, load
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
    sources = plan["gates"] if "gates" in plan else [r["source"] for r in rows]
    expected = [paths[i] for i in sources] + [paths[r["target"]] for r in rows]
    if "load" in plan:
        load_spec = plan["load"]
        first = load_spec["first"]
        expected += paths[first : first + load_spec["meters"] + load_spec["writes"] + 1]
    require(ready["paths"] == expected, "graph", "rank mismatch")
    require(len(set(expected)) == len(expected), "graph", "overlap")
    if ready["mode"] == "candidate":
        require(
            ready["references"] == sum(not r.get("time_only", False) for r in rows)
            and ready["interval"] == plan["interval"],
            "graph",
            "references or interval",
        )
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
    if "fault" in plan:
        from .fault_audit import verify

        return verify(data, samples, measure)
    for op in data["operations"]:
        operations[op["id"]].append(op)
    for rec in data["receipts"]:
        receipts[rec["path"]].append(rec)
    for report in data["reports"]:
        reports[report["path"], report["kind"]].append(report)
    notified = samples["", "notified"]
    picked = samples["", "picked"]
    results = []
    due = clock_boundary(service, ready) if plan["window"] == "clock" else None
    attempts = set(ready["attempts"] + ready.get("extra_attempts", []))
    require(
        len(attempts) == len(ready["attempts"]) + len(ready.get("extra_attempts", [])),
        "graph",
        "actor identity",
    )
    final = service["final"]["tasks"]
    for r in rows:
        i = r["id"]
        src, dst = paths[r["source"]], paths[r["target"]]
        actor = r.get("actor", i)
        op = one(operations[actor], i, "input")
        require(not op["flag"] and op["path"] == src, i, "input target or response")
        if r["kind"] == "force":
            require(op["target"] == src + ":ready", i, "force target")
        else:
            require(op["attempt"] == ready["attempts"][actor], i, "source attempt")
        if due:
            utc_due = ready["due_wall_ns"] + r["offset_ns"]
            require(
                op["utc_sent"] >= utc_due
                and abs(op["utc_sent"] - utc_due - (op["sent"] - op["planned"]))
                < 10_000_000,
                i,
                "wall input clock",
            )
        elif "burst" in plan:
            if not actor:
                require(
                    op["planned"] == service["start"]["ns"] + plan["burst"]["gate_ns"],
                    i,
                    "gate clock",
                )
        else:
            require(
                op["planned"] == service["start"]["ns"] + r["offset_ns"],
                i,
                "input clock",
            )
        require(
            op["planned"] <= op["sent"] <= op["ack"],
            i,
            "input clock",
        )
        source = final[src]
        require(
            source["status"] == ("complete" if r["kind"] == "done" else "active")
            and source["attempt"] == ready["attempts"][actor]
            and source["generation"] == ready["generations"][actor],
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
        generation = ready["generations"][i + len(sources)]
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
        checks = samples[token(dst), "checked"]
        if "burst" in plan:
            require(checks, i, "missing check")
            checked = checks[0][0]
        else:
            checked = one(checks, i, "checked")[0]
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
        eligible = applied
        flow = "/" + dst.split("/")[1]
        previous_ticks = [s[0] for s in samples[token(flow), "tick"] if s[0] <= applied]
        details = dict(
            observed_phase_ms=(applied - previous_ticks[-1]) / 1e6
            if previous_ticks
            else None,
            cross_flow=src.split("/")[1] != dst.split("/")[1],
        )
        if ready["mode"] == "candidate":
            # The service serializes writers. Pair the write with its first
            # notification and the batch that consumes that sequence. A cursor
            # already in progress may check the target before this batch.
            j = bisect_left(notified, applied, key=lambda s: s[0])
            require(
                j < len(notified) and notified[j][0] <= op["ack"],
                i,
                "missing notification",
            )
            notice = notified[j]
            k = bisect_left(picked, notice[5], key=lambda s: s[5])
            details.update(
                notified=notice[0], picked=picked[k][0] if k < len(picked) else None
            )
        if due:
            ticks = [
                s
                for s in samples[token(flow), "tick"]
                if s[5] * 1000 >= ready["due_wall_ns"]
            ]
            require(ticks and ticks[0][0] <= auth, i, "due tick before authorization")
            require((applied < due) == r["time_only"], i, "wrong side of minute")
            eligible = due if r["time_only"] else max(applied, due)
            details.update(
                due=due,
                tick=ticks[0][0],
                tick_ms=(ticks[0][5] * 1000 - ready["due_wall_ns"]) / 1e6,
                time_only=r["time_only"],
            )
        require(
            eligible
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
                ready=eligible,
                applied=applied,
                **details,
                checked=checked,
                **times,
                phase=(applied - service["start"]["ns"]) // 10**9 % 10,
                accepted=rec["accepted"],
                latency_ms=(auth - eligible) / 1e6,
                response_ms=(op["ack"] - op["planned"]) / 1e6,
            )
        )
    n = len(rows)
    require(
        len(data["operations"]) == len(sources)
        and len(data["receipts"]) == n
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
    if "burst" in plan:
        from .burst_audit import verify

        verify(data, results, samples, measure)
    if "load" in plan or "withdraw" in plan:
        check_traffic(data, samples, measure)
    if "withdraw" in plan and measure:
        limit_intervals(data, results)
    return results


def read(directory):
    names = ["plan", "ready", "operations", "receipts", "reports", "service"]
    for key in ("traffic", "barriers", "commands", "stages", "recovered"):
        if (directory / f"{key}.json").exists():
            names.append(key)
    return {
        name: json.loads((directory / f"{name}.json").read_text()) for name in names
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


def clock_boundary(service, ready):
    """Interpolate two measurements bracketing the minute on the service."""
    due = ready["due_wall_ns"]
    require(
        due % 60_000_000_000 == 0
        and due - service["start"]["utc_ns"] >= 10_000_000_000,
        "clock",
        "minute or lead",
    )
    clocks = service["clocks"]
    crossings = [(a, b) for a, b in zip(clocks, clocks[1:]) if a[1] < due <= b[1]]
    a, b = one(crossings, "clock", "wall crossing")
    require(
        0 < b[0] - a[0] < 100_000_000 and 0 < b[1] - a[1] < 100_000_000,
        "clock",
        "uncertain wall alignment",
    )
    return a[0] + (due - a[1]) * (b[0] - a[0]) // (b[1] - a[1])


def check_traffic(data, samples, measure):
    plan = data["plan"]
    ready = data["ready"]
    final = data["service"]["final"]["tasks"]
    start = data["service"]["start"]["ns"]
    seen = {}
    for row in data.get("traffic", []):
        key = (row["kind"], row["index"])
        require(key not in seen, key, "duplicate traffic")
        seen[key] = row

    def check(kind, i, actor, offset):
        key = kind, i
        row = seen.pop(key, None)
        require(row is not None, key, "missing traffic")
        require(
            row["actor"] == actor
            and row["planned"] == start + offset
            and row["planned"] <= row["sent"] <= row["ack"]
            and row["flag"] == 0,
            key,
            "traffic result or clock",
        )
        if kind == "ping":
            return row
        path = ready["paths"][-1 if actor is None else actor]
        require(row["path"] == path, key, "traffic destination")
        if kind == "query":
            require(
                row["meter"] == 0
                and final[path]["meters"]
                == [dict(name="progress", min_value=0, max_value=100, value=0)],
                key,
                "point read",
            )
        elif kind in ("set", "clear"):
            require(
                row["target"] == path + ":ready" and row["effect"] == "applied",
                key,
                "withdrawal",
            )
        elif kind == WRITE:
            require(
                row["previous_version"] < row["version"]
                and row["value"] == final[path]["marker"] == f"value-{actor}-0"
                and not final[path]["tries"],
                key,
                "marker version or value",
            )
        else:
            require(
                row["attempt"] == ready["extra_attempts"][i] == final[path]["attempt"]
                and final[path]["meters"]
                == [dict(name="progress", min_value=0, max_value=100, value=1)]
                and final[path]["status"] == "active",
                key,
                "background report",
            )
        if measure and kind != "query":
            one(
                [
                    s
                    for s in samples[token(path), "applied"]
                    if row["sent"] <= s[0] <= row["ack"]
                ],
                key,
                "effective traffic",
            )
        return row

    if "load" in plan:
        counts = plan["load"]
        base = len(plan["rows"]) * 2
        for kind, n, first in (
            ("meter", counts["meters"], base),
            (WRITE, counts["writes"], base + counts["meters"]),
        ):
            for i in range(n):
                check(kind, i, first + i, counts["at_ns"] + counts["width_ns"] * i // n)
        for i in range(counts["reads"]):
            for kind in ("ping", "query"):
                check(kind, i, None, i * 100_000_000)
    if "withdraw" in plan:
        w = plan["withdraw"]
        first = check("set", 0, w["actor"], w["set_ns"])
        last = check("clear", 0, w["actor"], w["clear_ns"])
        require(first["ack"] <= last["sent"], "limit", "withdraw order")
    require(not seen, "totals", "extra traffic")


def limit_intervals(data, rows):
    service = data["service"]
    pools = service["final"]["limits"]
    require(
        {k: v for k, v in pools.items() if v}
        == {
            "f000": [dict(name="shared", value=0, limit=1)],
            "f002": [dict(name="independent", value=0, limit=1)],
        },
        "limit",
        "pool not released",
    )
    releases = [s[0] for s in service["samples"] if s[1] == "limit_free"]
    require(len(releases) == len(rows), "limit", "release count")
    by_pool = defaultdict(list)
    for r in rows:
        by_pool[r["position"]].append(r)
        hold = data["plan"]["rows"][r["id"]]["hold_ns"]
        require(r["complete"] >= r["accepted"] + hold, r["id"], "short hold")
    for pool, entries in by_pool.items():
        previous = 0
        intervals = []
        for rank, r in enumerate(sorted(entries, key=lambda r: r["authorized"])):
            require(previous <= r["authorized"], r["id"], "overlapping limit holders")
            free = next((time for time in releases if time >= r["complete"]), None)
            require(free is not None, r["id"], "missing release")
            releases.remove(free)
            r.update(
                order=rank,
                limit_free=free,
                limit_wait_ms=sum(
                    max(0, end - max(start, r["ready"])) for start, end in intervals
                )
                / 1e6,
                after_limit_ms=(r["authorized"] - max(previous, r["ready"])) / 1e6,
            )
            intervals.append((r["authorized"], free))
            previous = free
    changes = {r["kind"]: r for r in data["traffic"]}
    source = data["ready"]["paths"][data["plan"]["withdraw"]["actor"]]

    def effective(op):
        return one(
            [
                s[0]
                for s in service["samples"]
                if s[1:3] == ["applied", token(source)]
                and op["sent"] <= s[0] <= op["ack"]
            ],
            "limit",
            "withdrawal write",
        )

    first, last = effective(changes["set"]), effective(changes["clear"])
    require(
        rows[0]["authorized"] <= first < last <= rows[0]["complete"] < rows[1]["ready"],
        "limit",
        "not withdrawn under contention",
    )
    rows[1].update(withdrawn_ms=(last - first) / 1e6)
    require(
        rows[0]["order"] == 0 and rows[2]["order"] == 1 and rows[1]["order"] > 1,
        "limit",
        "withdrawn head or cross-flow handoff",
    )
    require(
        rows[0]["authorized"] <= rows[6]["authorized"] < rows[0]["complete"],
        "limit",
        "independent pool blocked",
    )
    require(
        {r["id"] for r in rows if r["limit_wait_ms"] > 0} >= {2, 7},
        "limit",
        "missing contention",
    )
