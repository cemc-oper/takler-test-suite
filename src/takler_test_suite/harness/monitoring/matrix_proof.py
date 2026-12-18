"""Check product installations against raw service batches, ACKs and public changes."""

from collections import Counter, defaultdict
import json

from ...full_monitor.view import position, SELECTION
from .evidence import require, freshness, Sample, Version
from .matrix_traffic import series
from .qualification import CONFIG

LIMIT = CONFIG["resources"]
SECONDS = CONFIG["seconds"]


def events(path):
    data = path.read_bytes()
    require(data and data.endswith(b"\n"), "missing or truncated events")
    return [json.loads(x) for x in data.split(b"\n")[:-1]]


def only(rows, label):
    matches = list(rows)
    require(len(matches) == 1, label)
    return matches[0]


def history(trace, ready, driver, *, recovered=False):
    controls = trace["controls"]
    start = controls["monitor-begin"]
    stop = controls["monitor-close"]
    require(
        start["ns"] < stop["ns"]
        and stop == driver["closed"]
        and not stop["readers"]
        and not stop["retained"],
        "monitor cleanup",
    )
    publications = trace["published"]
    if not recovered:
        require(
            start["ns"] <= driver["zero"] < driver["end"]["ns"] < stop["ns"]
            and driver["end"] == controls["monitor-end"]
            and publications[-2]["target"] == driver["end"]["target"]
            and publications[-2]["ns"] <= driver["end"]["ns"] < publications[-1]["ns"]
            and publications[-1]["target"]
            == controls["monitor-next"]["target"]
            == stop["target"]
            and publications[-1]["target"][0] > publications[-2]["target"][0],
            "missing end or independent next marker",
        )
    else:
        require(
            len(publications) == 1
            and publications[0]["target"] == start["target"] == stop["target"],
            "unexpected recovery change",
        )
    previous = None
    for p in publications:
        Version(*p["target"])
        require(
            p["start"] <= p["ns"] <= stop["ns"]
            and 0 <= p["pending"] <= LIMIT["all_pending_bytes"]
            and 0 <= p["largest"] <= LIMIT["pending_keys"],
            "invalid publication",
        )
        if previous:
            require(
                p["ns"] >= previous["ns"]
                and p["target"] > previous["target"]
                and p["target"][1] >= previous["target"][1],
                "publication order",
            )
        previous = p
    require(publications[0]["target"] == start["target"], "wrong starting position")
    rows = trace["resources"]
    require(
        rows and all(a[0] <= b[0] for a, b in zip(rows, rows[1:])),
        "missing monitor samples",
    )
    for _, retained, jobs, readers in rows:
        require(
            0 <= retained <= LIMIT["retained_bytes"]
            and 0 <= jobs <= LIMIT["builders"] + LIMIT["queued_builders"]
            and len(readers) <= LIMIT["sessions"],
            "monitor capacity",
        )
        for _, keys, size, reserved, _ in readers:
            require(
                0 <= keys <= LIMIT["pending_keys"]
                and 0 <= size <= LIMIT["pending_bytes"]
                and 0 <= reserved <= LIMIT["batch_bytes"],
                "reader exceeded capacity",
            )
    charges = defaultdict(list)
    batches = defaultdict(list)
    seen = set()
    for b in trace["batches"]:
        require(
            b["batch_id"] not in seen
            and b["selection_hash"] == SELECTION
            and b["session_id"] == ready["session_id"],
            "misidentified batch",
        )
        seen.add(b["batch_id"])
        batches[b["monitor_id"]].append(b)
    caps = 0
    for r in trace["requests"]:
        require(
            start["ns"] <= r["begin"] <= r["end"] <= stop["ns"]
            and r["request"] > 0
            and r.get("result") != "error"
            and (r["reply"] > 0 or (r["reply"] == 0 and r.get("result") == "cancelled"))
            and r["reply"] <= LIMIT["page_bytes"],
            "unexpected response",
        )
        if r["op"] == "capabilities":
            require(r["result"] == "supported", "capability probe failed")
            caps += 1
        else:
            charges[r["monitor_id"]].append(r)
    require(
        charges.keys() == batches.keys()
        and caps == len(batches) == len(driver["processes"]),
        "missing reader or extra monitor session",
    )
    require(
        max(Counter(v[0]["owner"] for v in batches.values()).values(), default=0)
        <= CONFIG["readers_per_identity"],
        "identity quota",
    )
    return batches, charges


def transactions(chain, calls, cancelled):
    """Require one continuous chain. Detect loss even when the final view matches."""
    grouped = defaultdict(list)
    cursor = None
    for q in calls:
        op = q["op"]
        if op == "close":
            require(q.get("result") == "closed", "close failed")
            continue
        if q.get("result") == "unchanged":
            require(op == "poll" and q["reply"], "unexpected unchanged")
            continue
        require(q["batch_id"] is not None, "unattributed request")
        grouped[q["batch_id"]].append(q)
    require(
        len(grouped) == len(chain)
        and calls[0]["op"] == "open"
        and calls[-1]["op"] == "close"
        and sum(q["op"] == "close" for q in calls) == 1,
        "request lifecycle",
    )
    last = None
    for b in chain:
        rows = grouped[b["batch_id"]]
        require(
            rows
            and rows[0]["op"] == ("open" if cursor is None else "poll")
            and rows[0]["result"] == "batch",
            "missing header",
        )
        require(
            b["source"] == cursor
            and rows[0]["begin"] <= b["ns"] <= rows[0]["end"]
            and (cursor is None or cursor < b["target"] and cursor[1] <= b["target"][1])
            and (last is None or last["end"] <= rows[0]["begin"]),
            "broken batch chain",
        )
        cursor = b["target"]
        require(
            all(a["end"] <= c["begin"] for a, c in zip(rows, rows[1:])),
            "overlapping page requests",
        )
        proof = b["proof"]
        pages = b["page_rows"]
        require(
            0 < proof["size"] <= b["reserved"] <= LIMIT["batch_bytes"]
            and len(proof["sha256"]) == 64
            and all(c in "0123456789abcdef" for c in proof["sha256"])
            and len(rows) >= 3
            and rows[1]["begin"] <= b["first_ready"] <= rows[1]["end"]
            and all(
                i == index
                and 0 < count <= LIMIT["page_nodes"]
                and final == (i == b["pages"] - 1)
                for i, (index, count, final) in enumerate(pages)
            ),
            "page order, size or completion proof",
        )
        if "build_start" in b:
            require(
                rows[1]["begin"]
                <= b["build_start"]
                <= b["build_end"]
                <= b["first_ready"]
                and b["worker_cpu"] >= 0,
                "builder clock",
            )
        else:
            require(b.get("reused_from") and not b["source"], "missing encoder")
        if cancelled:
            require(
                len(chain) == 1
                and len(rows) == 3
                and len(pages) == 2
                and b["pages"] > 2
                and rows[1]["op"] == rows[2]["op"] == "page"
                and rows[1]["reply"] > 0
                and rows[2]["result"] == "cancelled"
                and rows[2]["reply"] == 0
                and "last_ready" not in b,
                "incomplete cancellation",
            )
            continue
        last = rows[-1]
        require(
            last["op"] == "ack"
            and last["result"] == "acked"
            and last["position"] == cursor
            and last["proof"] == proof
            and b["first_ready"] <= b["last_ready"] <= last["begin"]
            and rows[-2]["begin"] <= b["last_ready"] <= rows[-2]["end"]
            and len(pages) == b["pages"] == len(rows) - 2
            and sum(item[1] for item in pages) == proof["count"]
            and all(q["op"] == "page" and q["reply"] > 0 for q in rows[1:-1]),
            "missing payload or mismatched acknowledgement",
        )
    return grouped


def lifecycle(records, process):
    opened = only((q for q in records if q["event"] == "open"), "reader opened twice")
    closed = records[-1]
    require(
        all(
            q["ok"]
            and not q.get("rebuilds")
            and not q.get("reconnects")
            and not q.get("legacy")
            for q in records
        )
        and closed == process["close"]
        and closed["event"] == "closed"
        and process["launch"] <= opened["ns"] <= closed["start_ns"] <= closed["ns"],
        "reader did not close cleanly",
    )
    updates = [q for q in records if q["event"] == "update"]
    require(
        updates
        and all(
            q["state"] in ("receiving", "confirming", "current")
            and opened["ns"] <= q["ns"] <= closed["ns"]
            and (q["ns"] <= closed["start_ns"] or q["state"] == "current")
            for q in updates
        )
        and all(
            a["ns"] <= b["ns"] and a["sequence"] < b["sequence"]
            for a, b in zip(updates, updates[1:])
        ),
        "update sequence or unexpected error",
    )
    return opened, closed, updates


def installations(updates, chain, grouped, count):
    installed = [r for r in updates if r["state"] == "confirming"]
    require(len(installed) == len(chain) > 0, "missing reader installation")
    by_index = defaultdict(list)
    received = defaultdict(list)
    for r in updates:
        if r["state"] == "receiving" and r["pages"] == 1:
            received[r["index"] + 1].append(r)
        if r["state"] == "current":
            by_index[r["index"]].append(r)
    require(
        set(by_index) == set(received) == set(range(1, len(chain) + 1)),
        "incomplete receiving or confirmed view",
    )
    for index, (q, b) in enumerate(zip(installed, chain, strict=True), 1):
        page = only(received[index], "missing first validated page")
        rows = grouped[b["batch_id"]]
        proof = b["proof"]
        require(
            page["ns"] >= rows[1]["end"]
            and page["ns"] <= q["ns"]
            and position(page["target"]) == tuple(b["target"])
            and q["session_id"] == b["session_id"]
            and q["monitor_id"] == b["monitor_id"]
            and q["selection_hash"] == b["selection_hash"]
            and q["index"] == index
            and q["nodes"] == count
            and not q["stale"]
            and q["as_of"] == b["as_of"]
            and position(q["position"]) == tuple(b["target"])
            and q["pages"] == b["pages"]
            and q["records"] == proof["count"]
            and q["bytes"] == proof["size"]
            and q.get("proof", proof["sha256"]) == proof["sha256"]
            and rows[-2]["end"] <= q["ns"] <= rows[-1]["begin"]
            and rows[-1]["end"] <= by_index[index][0]["ns"]
            and all(
                position(item["position"]) == tuple(b["target"]) and not item["stale"]
                for item in by_index[index]
            ),
            "unproved or premature installation",
        )
    return installed, received[1][0]


def progress(name, chain, installed, timeline, zero):
    b = chain[0]

    def sample(target, ns):
        return Sample(
            b["session_id"], b["selection_hash"], Version(*target), ns, reader=name
        )

    base = sample(b["target"], b["ns"])
    changes = [sample(q["target"], q["ns"]) for q in timeline if q["ns"] > base.ns]
    result = freshness(
        base,
        changes,
        [sample(position(q["position"]), q["ns"]) for q in installed],
        steady_from=zero,
    )
    values = result["lags"]
    steady = series(v / 1e6 for v in values) if values else None
    require(result["backlog"] + len(values) == len(changes), "lost public changes")
    if steady and len(values) < 100:
        steady["over_one_second"] = [i for i, v in enumerate(values) if v > 10**9]
    return dict(
        changes=len(changes),
        backlog=result["backlog"],
        catch_up_ms=result["catch_up_ns"] / 1e6,
        oldest_ms=result["oldest_ns"] / 1e6
        if result["oldest_ns"] is not None
        else None,
        steady=steady,
        tree_changes=sum(
            p.version.tree != q.version.tree for p, q in zip([base, *changes], changes)
        ),
    )
