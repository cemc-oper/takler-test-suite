"""Calculate one denominator per reader, including interrupted and recovered readers."""

from collections import Counter

from ...full_monitor.view import position
from . import matrix_proof as proof
from .evidence import require
from .matrix_traffic import read, series
from .matrix_views import samples, terminal
from .qualification import CONFIG

LIMIT = CONFIG["resources"]
SECONDS = CONFIG["seconds"]


def cancellation(driver, trace, records, calls, closed):
    info = driver["cancel"]
    barrier = info["barrier"]
    before, after = info["before"], info["after"]
    slow = trace["slow"]
    identity = barrier["monitor_id"]
    require(
        barrier in records
        and barrier["pages"] == 1
        and barrier["stale"]
        and all(
            x.get("index", 0) == 0 and not x.get("nodes") and not x.get("position")
            for x in records
        )
        and slow["monitor_id"]
        == identity
        == before["monitor_id"]
        == after["monitor_id"]
        and before["page"] == 1
        and before["active"]
        and before["readers"] == 4
        and after["readers"] == 3
        and not after["active"]
        and after["released"]
        and before["begin"] == after["begin"] == slow["begin"]
        and before["ns"] - slow["begin"] >= 2 * 10**9
        and barrier["ns"]
        <= slow["begin"]
        <= before["ns"]
        <= closed["start_ns"]
        <= slow["cancelled"]
        <= after["ns"]
        and slow["cancelled"] == after["cancelled"]
        and any(
            q["op"] == "page"
            and q["batch_id"] == slow["batch_id"]
            and q["begin"] <= slow["begin"] < slow["cancelled"] <= q["end"]
            and q.get("result") == "cancelled"
            for q in calls
        ),
        "second page was not held and cancelled",
    )
    return dict(
        cancelled=True,
        installations=0,
        incomplete=True,
        hold_ms=(slow["cancelled"] - slow["begin"]) / 1e6,
        release_ms=(after["ns"] - closed["start_ns"]) / 1e6,
    )


def measured(
    name, chain, grouped, updates, count, opened, trace, driver, cell, recovered
):
    installed, page = proof.installations(updates, chain, grouped, count)
    first = installed[0]
    base = chain[0]
    head = grouped[base["batch_id"]][0]
    require(
        opened["ns"] <= head["begin"] <= base["ns"] and base["source"] is None,
        "open clock",
    )
    zero = driver.get("zero")
    if not recovered:
        require(driver["release"] <= opened["ns"], "early opening")
        if cell["start"] == "steady":
            require(first["ns"] <= driver["ready"] <= zero, "late baseline")
        if cell["start"] == "cold":
            require(driver["release"] < zero, "late cold release")
        timeline = trace["published"][:-1]
        require(
            len(installed) >= 2
            and position(installed[-2]["position"]) == tuple(driver["end"]["target"])
            and position(installed[-1]["position"])
            == tuple(driver["closed"]["target"]),
            "missing end installation",
        )
        last = installed[-2]
        drain = (last["ns"] - timeline[-1]["ns"]) / 1e9
        require(0 <= drain <= SECONDS["end"], "end not reached by deadline")
    else:
        require(len(installed) == 1, "recovery identity changed")
        timeline = trace["published"]
        last = installed[0]
    prior = [e for e in timeline if e["ns"] <= base["ns"]]
    require(prior and prior[-1]["target"] == base["target"], "wrong pin")
    stats = proof.progress(
        name,
        chain,
        installed if recovered else installed[:-1],
        timeline,
        zero if cell["start"] == "steady" else None,
    )
    first_write = next((x for x in timeline if x["ns"] > base["ns"]), None)
    result = dict(
        **stats,
        cancelled=False,
        installations=len(installed),
        open_to_request_ms=(head["begin"] - opened["ns"]) / 1e6,
        pin_ms=(base["ns"] - opened["ns"]) / 1e6,
        first_page_ms=(page["ns"] - opened["ns"]) / 1e6,
        last_page_ready_ms=(base["last_ready"] - opened["ns"]) / 1e6,
        first_ms=(first["ns"] - opened["ns"]) / 1e6,
        first_validated_to_install_ms=(first["ns"] - page["ns"]) / 1e6,
        last_ready_to_install_ms=(first["ns"] - base["last_ready"]) / 1e6,
        end_lag_ms=(last["ns"] - timeline[-1]["ns"]) / 1e6,
        first_change_ms=(first_write["ns"] - opened["ns"]) / 1e6
        if first_write
        else None,
        overlap=bool(
            first_write
            and base["ns"] <= first_write["ns"] < base["last_ready"] <= first["ns"]
        ),
        baseline=base["target"],
        end=timeline[-1]["target"],
        first_pages=base["pages"],
        first_bytes=base["proof"]["size"],
        first_records=base["proof"]["count"],
        record_bytes=sum(x["proof"]["size"] for x in chain),
    )
    if not recovered:
        result["lead_ms"] = (zero + read_gate(cell) - opened["ns"]) / 1e6
        if cell["start"] == "cold":
            require(
                result["lead_ms"] > 0, "reader did not start before the planned input"
            )
    return installed, result


def read_gate(cell):
    # CAP-006 has a delay before the first Event. Other plans use zero.
    if cell["workload"].startswith("burst"):
        from ...schedule.plan import inputs

        return inputs(cell["workload"])["burst"]["gate_ns"]
    return 0


def performance(row, number, *, fault=False):
    if (
        row["release_ms"] > 1000 * SECONDS["release"]
        or row["peak_bytes"] > LIMIT["max_reader_bytes"]
    ):
        return False
    if row["cancelled"]:
        return True
    limit = SECONDS["first_four" if number == 4 else "first"]
    if (
        row["first_ms"] > limit * 1000
        or row["catch_up_ms"] > SECONDS["catch_up"] * 1000
    ):
        return False
    steady = row["steady"]
    if (
        not fault
        and steady
        and any(
            steady[k] > SECONDS[bound] * 1000
            for k, bound in (
                ("p95", "steady_p95"),
                ("p99", "steady_p99"),
                ("p100", "steady_max"),
            )
        )
    ):
        return False
    return row.get("draw", {}).get("performance", True)


def builders(chain, grouped):
    built = [b for b in chain if "build_start" in b]

    def queue(b):
        return (b["build_start"] - grouped[b["batch_id"]][1]["begin"]) / 1e6

    return dict(
        builds=len(built),
        reuse=sum(bool(b.get("reused_from")) for b in chain),
        shared=sum(b["shared_pin"] for b in chain),
        worker_ms=sum(b["worker_cpu"] for b in built) / 1e6,
        max_pin=max(b["pin_bytes"] + b["fact_bytes"] for b in chain),
        max_encoded=max(b["reserved"] for b in chain),
        first_wait_ms=queue(chain[0]) if chain[0] in built else None,
        queue_ms=series(queue(b) for b in built) if built else None,
        build_ms=series((b["build_end"] - b["build_start"]) / 1e6 for b in built)
        if built
        else None,
    )


def readers(root, cell, ready, trace, driver, processes, *, recovered=False):
    chains, requests = proof.history(trace, ready, driver, recovered=recovered)
    expected = [
        f"{kind}-{i + 1}" for kind in ("python", "go", "tui") for i in range(cell[kind])
    ]
    require(
        set(expected) == driver["processes"].keys()
        and len(set(q["pid"] for q in driver["processes"].values())) == len(expected),
        "wrong participant list",
    )
    owners = {}
    seen = set()
    views = {}
    results = {}
    for n, name in enumerate(expected):
        proc = driver["processes"][name]
        records = proof.events(root / name / "events.jsonl")
        opened, closed, updates = proof.lifecycle(records, proc)
        cancelled = cell["id"] == "M22" and name == "python-2"
        identity = next((r["monitor_id"] for r in records if r.get("monitor_id")), None)
        require(
            identity in chains and identity not in seen, "unknown or duplicate client"
        )
        seen.add(identity)
        chain, calls = chains[identity], requests[identity]
        owner = owners.setdefault(proc["owner"], chain[0]["owner"])
        require(
            all(b["owner"] == owner for b in chain)
            and proc["owner"] == n // CONFIG["readers_per_identity"]
            and len(owners) == len(set(owners.values())),
            "reader credential split",
        )
        require(
            opened["ns"] <= calls[0]["begin"]
            and calls[-1]["end"] <= closed["ns"]
            and calls[-1]["released"],
            "unreleased reader",
        )
        grouped = proof.transactions(chain, calls, cancelled)
        live = processes[proc["pid"]]
        require(live and len({e["start_ticks"] for e in live}) == 1, "unsampled client")
        result = dict(
            pid_samples=len(live),
            cpu_ticks=live[-1]["cpu_ticks"],
            peak_fds=max(e["fds"] for e in live),
            peak_threads=max(e["threads"] for e in live),
            peak_bytes=max(
                closed["peak_kib"] * 1024, max(e["rss_bytes"] for e in live)
            ),
            rusage_bytes=closed.get("rusage_kib", closed["peak_kib"]) * 1024,
            launch_ms=(opened["ns"] - proc["launch"]) / 1e6,
            release_ms=(closed["ns"] - closed["start_ns"]) / 1e6,
            requests=len(calls),
            operations=dict(Counter(q["op"] for q in calls)),
            request_bytes=sum(r["request"] for r in calls),
            reply_bytes=sum(r["reply"] for r in calls),
            server_ms=series(
                (r["end"] - r["begin"]) / 1e6
                for r in calls
                if r.get("result") != "cancelled"
            ),
            cancelled_calls=sum(r.get("result") == "cancelled" for r in calls),
            retries=0,
            reconnects=0,
            rebuilds=0,
            **builders(chain, grouped),
        )
        require(result["cancelled_calls"] == int(cancelled), "cancellation denominator")
        if cancelled:
            result.update(cancellation(driver, trace, records, calls, closed))
        else:
            count = (
                ready["nodes"] + 1
                if not recovered
                else read(root.parent, "recovered")["final"]["count"]
            )
            installed, metrics = measured(
                name,
                chain,
                grouped,
                updates,
                count,
                opened,
                trace,
                driver,
                cell,
                recovered,
            )
            view = views[identity] = dict(
                name=name,
                base=chain[0],
                installed=installed,
                events=records,
                opened=opened,
            )
            result.update(metrics)
            if name.startswith("tui-"):
                result["draw"] = terminal(root, ready, trace, driver, view)
        result["performance"] = performance(
            result, len(expected), fault=cell["workload"] == "faults"
        )
        results[name] = result
    require(seen == chains.keys(), "unattributed client")
    summary = samples(root, cell, ready, trace, driver, views, recovered=recovered)
    return results, summary, views
