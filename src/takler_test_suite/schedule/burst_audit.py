"""Reconstruct both command budgets independently from entry and exit times."""

from bisect import bisect_right
from collections import Counter

from .audit import one, require, token


def capacity(samples, spec):
    """Time spent at the pending limit, including reservations before authorize."""
    levels = dict(pending=0, running=0)
    changes = {
        "reserved": ("pending", 1),
        "slot_free": ("pending", -1),
        "spawned": ("running", 1),
        "exited": ("running", -1),
    }
    times, total = [0], [0]
    saturated = False
    previous = 0
    for ns, kind, _, _, _, value in samples:
        require(ns >= previous, kind, "sample order")
        previous = ns
        if kind not in changes:
            continue
        name, step = changes[kind]
        levels[name] += step
        require(
            0 <= levels[name] == value <= spec[name]
            and levels["running"] <= levels["pending"],
            kind,
            "capacity or occupancy mismatch",
        )
        if name == "pending":
            total.append(total[-1] + (ns - times[-1] if saturated else 0))
            times.append(ns)
            saturated = value == spec[name]
    require(not any(levels.values()), "capacity", "unreturned slot")

    def cumulative(ns):
        i = bisect_right(times, ns) - 1
        if i + 1 < len(total) and total[i + 1] > total[i]:
            return total[i] + ns - times[i]
        return total[i]

    return cumulative


def check_barriers(data, spec):
    checkpoints = data["barriers"]
    size = spec["size"]
    end = checkpoints["drained"]
    require(
        not any(
            end[k]
            for k in (
                "pending",
                "running",
                "open_commands",
                "queued",
                "listeners",
                "cached",
                "flows",
                "overflow",
            )
        )
        and end["permits"] == spec["running"]
        and checkpoints["open"] <= end["ns"] <= data["service"]["end"]["ns"],
        "capacity",
        "queue or listener leak",
    )
    for key in ("pending", "running", "cache"):
        require(end[key + "_limit"] == spec[key], "capacity", "unexpected budget")
    if not spec["slow"]:
        return
    for name, extra in (("large", 0), ("joined", 3)):
        state = checkpoints[name]
        pending = min(size + extra, spec["pending"])
        blocked = size + extra - pending
        require(
            state["pending"] == pending
            and state["running"] == state["open_commands"] == spec["running"]
            and not state["permits"]
            and state["queued"] == pending - spec["running"]
            and state["untouched"] == list(range(pending, size + 3))
            and state["cached"] == min(blocked, spec["cache"])
            and state["overflow"] == (blocked > spec["cache"])
            and state["listeners"] == int(blocked > 0),
            name,
            "plateau or pre-attempt state",
        )
    late = one([op for op in data["operations"] if op["id"] == 1], "small", "gate")
    require(
        checkpoints["large"]["ns"]
        <= late["sent"]
        <= late["ack"]
        <= checkpoints["joined"]["ns"]
        <= checkpoints["open"],
        "small",
        "late gate order",
    )
    receipts = [r for r in data["receipts"] if "rendered" in r]
    batches = Counter(r["batch"] for r in receipts)
    require(
        len(receipts) == size + 3
        and set(batches) == set(range(1, len(batches) + 1))
        and max(batches.values()) <= spec["running"]
        and min(r["accepted"] for r in receipts)
        >= checkpoints["open"] + spec["batch_ns"],
        "capacity",
        "early or oversized release",
    )


def verify(data, rows, samples, measure):
    spec = data["plan"]["burst"]
    check_barriers(data, spec)
    if not measure:
        return
    service = data["service"]
    cumulative = capacity(service["samples"], spec)
    size = spec["size"]
    pending = spec["pending"]
    receipts = {r["path"]: r for r in data["receipts"]}
    kinds = ("reserved", "enqueued", "spawned", "exited", "slot_free")
    counts = Counter(s[1] for s in service["samples"])
    for kind in kinds:
        require(counts[kind] == size + 3, kind, "unexpected command count")
    require(counts["waiting"] == counts["retry"], "capacity", "unmatched wait")
    for row, path in zip(rows, data["ready"]["paths"][2:], strict=True):
        i, key, rec = row["id"], token(path), receipts[path]
        if row["position"] == "ordinary":
            require("rendered" not in rec, i, "unexpected shell")
            if spec["slow"]:
                require(
                    row["complete"] <= data["barriers"]["large"]["ns"],
                    i,
                    "ordinary task blocked",
                )
            continue
        for kind in kinds:
            ns, _, _, a, g, _ = one(samples[key, kind], i, kind)
            if kind in ("enqueued", "spawned", "exited"):
                require(
                    (a, g) == (token(rec["attempt"]), token(rec["generation"])),
                    i,
                    kind + " identity",
                )
            row[kind] = ns
        require(
            row["checked"]
            <= row["reserved"]
            <= row["authorized"]
            <= row["enqueued"]
            <= row["submitted"]
            <= row["spawned"]
            <= rec["rendered"]
            <= rec["accepted"]
            <= rec["released"]
            <= row["exited"]
            <= row["slot_free"]
            and rec["released"] <= row["init"],
            i,
            "submit timeline",
        )
        if samples[key, "waiting"] or samples[key, "retry"]:
            waiting = one(samples[key, "waiting"], i, "wait")[0]
            retry = one(samples[key, "retry"], i, "retry")[0]
            require(
                row["checked"] <= waiting <= retry <= row["reserved"], i, "retry order"
            )
            row.update(waiting=waiting, retry=retry)
        blocked = cumulative(row["reserved"]) - cumulative(row["ready"])
        row.update(
            capacity_wait_ms=blocked / 1e6,
            other_wait_ms=(row["authorized"] - row["ready"] - blocked) / 1e6,
            queue_ms=(row["spawned"] - row["enqueued"]) / 1e6,
            submit_ms=(row["accepted"] - row["spawned"]) / 1e6,
        )
    shells = sorted(rows[:-1], key=lambda r: r["authorized"])
    for order, row in enumerate(shells):
        row["order"] = order
    for group in (rows[:size], rows[size:-1]):
        orders = [r["order"] for r in group]
        require(orders == sorted(orders), "capacity", "out of order within a Flow")
    if spec["slow"]:
        for name, extra in (("large", 0), ("joined", 3)):
            at = data["barriers"][name]["ns"]
            require(
                sum(r["reserved"] <= at < r["slot_free"] for r in shells)
                == min(size + extra, pending)
                and sum(r["spawned"] <= at < r["exited"] for r in shells)
                == spec["running"]
                and sum(r.get("waiting", at + 1) <= at for r in shells)
                == max(0, size + extra - pending),
                name,
                "recorded occupancy differs from barrier",
            )
        require(
            all(("waiting" in r) == (r["order"] >= pending) for r in shells),
            "capacity",
            "pre-admission wait",
        )
        expected = [min(size, pending + i + 1) + i for i in range(3)]
        require(
            [r["order"] for r in rows[size:-1]] == expected, "small", "missed rotation"
        )
        if size + 3 - pending > spec["cache"]:
            require(
                service["counts"]["overflow_checks"] > 0
                and service["counts"]["max_cached"] == spec["cache"],
                "capacity",
                "missing overflow reconciliation",
            )
