"""Join raw requests to service commits, including replies crossing a fixed root."""

from collections import Counter, defaultdict

from ..harness.monitoring.evidence import require
from ..harness.monitoring.matrix_traffic import read
from ..replay.samples import WRITE
from ..replay.tree import MARKER
from .ledger import reconstruct


def changes(ledger):
    current = dict(ledger["initial"])
    delta = defaultdict(list)
    for i, commit in enumerate(ledger["commits"], 1):
        for path, value in commit["values"].items():
            old = current[path]
            if old["state"]["status"] != value["state"]["status"]:
                delta[path, "status", ""].append(
                    (value["state"]["status"], i, commit, value)
                )
            for kind in ("event_values", "meter_values", "parameters"):
                for key, item in value[kind].items():
                    if item != old[kind].get(key):
                        delta[path, kind, key].append((item, i, commit, value))
            current[path] = value
    return delta


def operations(root):
    """All 1,872 writes, plus each independently observed submission acceptance."""
    plan = read(root, "plan")
    paths = {p: i for i, p in enumerate(read(root, "ready")["paths"][480:960])}
    for r in read(root, "operations"):
        i = r["id"]
        kind = plan["rows"][i]["kind"]
        yield f"s/{i}", "source_" + kind, kind, r
    for r in read(root, "receipts"):
        yield (
            f"a/{paths[r['path']]}",
            "submission",
            "submit",
            dict(r, ack=r["accepted"], flag=0),
        )
    for r in read(root, "reports"):
        kind = r["kind"]
        yield f"e/{paths[r['path']]}/{kind}", "executor_" + kind, kind, r
    for r in read(root, "traffic"):
        kind = r["kind"]
        if kind in ("meter", WRITE):
            yield f"t/{kind}/{r['index']}", kind, kind, r


def field(kind, r):
    if kind in ("init", "done", "submit"):
        return ("status", ""), dict(init=5, done=2, submit=4)[kind]
    if kind in ("force", "event"):
        return ("event_values", "ready" if kind == "force" else r["event"]), True
    if kind == "meter":
        return ("meter_values", "progress"), r["progress"]
    require(kind == WRITE, "unknown write")
    return ("parameters", MARKER), r["value"]


def match(root, ledger):
    diff = changes(ledger)
    rows = {}
    used = set()
    for key, category, kind, r in operations(root):
        column, expected = field(kind, r)
        k = (r["path"], *column)
        require(key not in rows and not r["flag"], "duplicate or failed write")
        candidates = [
            v
            for v in diff[k]
            if v[0] == expected
            and (k, v[1]) not in used
            and (kind == "submit" or r["sent"] <= v[2]["ns"])
            and v[2]["ns"] <= r["ack"]
        ]
        require(len(candidates) == 1, "missing or ambiguous " + category + " commit")
        _, index, commit, state = candidates[0]
        used.add((k, index))
        if r.get("attempt"):
            require(r["attempt"] == state["attempt_id"], "different committed attempt")
        if kind == "init":
            require(state["task_id"] == r["task_id"], "different executor")
        if kind == "submit":
            require(
                state["definition_generation"] == r["generation"]
                and state["try_no"] == r["tries"],
                "changed submission",
            )
        if kind == WRITE:
            require(
                r["previous_version"] < r["version"] == commit["revision"],
                "variable version",
            )
        rows[key] = dict(
            id=key,
            category=category,
            field=k,
            sent=r.get("sent", commit["ns"]),
            ack=r["ack"],
            index=index,
            revision=commit["revision"],
            commit=commit["ns"],
            serial=commit["serial"],
        )
    require(
        len(rows) == 2352 and sum(len(v) for v in diff.values()) == len(used),
        "unmatched service commit",
    )
    return sorted(rows.values(), key=lambda x: (x["index"], x["id"]))


def exposure(operations, point, fault):
    """Count acknowledged actions, preserving every receipt and last covered effect."""
    require(fault >= point["ns"], "file newer than interruption")
    total = Counter()
    missing = []
    unknown = []
    last = {}
    crossed = 0
    ids = set()
    for op in operations:
        key = op["id"]
        require(key not in ids, "duplicate write")
        ids.add(key)
        sent, ack = op.get("sent"), op.get("ack")
        if sent is None or sent > fault:
            require(ack is None or ack > fault, "impossible acknowledgement")
            total["unsent"] += 1
            continue
        require(ack is None or sent <= ack, "acknowledgement before dispatch")
        commit = op.get("commit")
        if commit is not None:
            require(
                commit >= sent and (ack is None or commit <= ack), "reply before commit"
            )
        if ack is None or ack > fault:
            total["unknown_replies"] += 1
            unknown.append(key)
            continue
        if op.get("failed"):
            total["rejected"] += 1
            continue
        total["confirmed"] += 1
        if commit is None or op.get("index") is None or op.get("revision") is None:
            total["unknown_coverage"] += 1
            unknown.append(key)
            continue
        covered = op["index"] <= point["through"]
        require(
            covered == (op["revision"] <= point["version"]) == (commit <= point["ns"]),
            "conflicting cut evidence",
        )
        if covered:
            total["covered"] += 1
            crossed += int(ack > point["ns"])
            column = tuple(op["field"])
            if column in last:
                total["superseded"] += 1
            last[column] = key
        else:
            total["uncovered"] += 1
            missing.append(
                dict(id=key, category=op["category"], ack=ack, revision=op["revision"])
            )
    missing.sort(key=lambda x: x["ack"])
    oldest = missing[0]["ack"] if missing else None
    elapsed = (fault - oldest) / 1e6 if oldest is not None else 0
    fields = "confirmed covered superseded uncovered unknown_replies unknown_coverage rejected unsent"
    return dict(
        **{k: total[k] for k in fields.split()},
        reply_after_cut=crossed,
        unresolved=unknown,
        exposure_ms=None if total["unknown_coverage"] else elapsed,
        lower_ms=elapsed,
        earliest=oldest,
        age_ms=(fault - point["ns"]) / 1e6,
        by_kind=dict(Counter(v["category"] for v in missing)),
        missing=missing,
    )


def summary(root):
    ledger = read(root, "commits")
    c = read(root, "checkpoint")
    rows = match(root, ledger)
    results = {}
    for point in ledger["saves"]:
        reconstruct(ledger, point)
        mode = "primary" if point == ledger["saves"][-1] else "backup"
        results[mode] = exposure(rows, point, c["stop"]["end"])
    return dict(
        fault=c["stop"]["end"],
        gap_ms=(ledger["saves"][-1]["ns"] - ledger["saves"][0]["ns"]) / 1e6
        if len(ledger["saves"]) > 1
        else None,
        files=results,
    )
