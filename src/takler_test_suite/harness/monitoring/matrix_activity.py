"""Identify host overlap without omitting anything from the primary latency results."""

from collections import Counter
from datetime import datetime

from .evidence import require
from .matrix_traffic import read, series


def activity(first, last):
    seconds = (last["ns"] - first["ns"]) / 1e9
    a, b = first["activity"], last["activity"]
    ticks = [y - x for x, y in zip(a["cpu_ticks"], b["cpu_ticks"], strict=True)]
    # Linux guest iowait can decrease across samples. Never infer negative work.
    elapsed = sum(ticks)
    require(seconds > 0 and elapsed > 0 and len(ticks) == 8, "invalid guest counter")
    utc = (
        datetime.fromisoformat(last["utc"]) - datetime.fromisoformat(first["utc"])
    ).total_seconds()
    result = dict(
        gap_ms=seconds * 1000,
        utc_skew_ms=(utc - seconds) * 1000,
        busy_pct=100 * (elapsed - ticks[3] - ticks[4]) / elapsed,
        iowait_pct=100 * max(0, ticks[4]) / elapsed,
        load_one=last["load"][0],
        swapped_pages=b["pswpout"] - a["pswpout"],
        read_kib=b["pgpgin"] - a["pgpgin"],
        written_kib=b["pgpgout"] - a["pgpgout"],
    )
    for kind in ("cpu", "memory", "io"):
        key = kind + "_stall_us"
        if key in b and key in a:
            result[kind + "_stall_pct"] = (b[key] - a[key]) / (seconds * 10000)
    return result


def flags(values):
    # Diagnostic marks only. These thresholds never change the pass criteria.
    tests = dict(
        gap=values["gap_ms"] > 2000,
        wall=abs(values["utc_skew_ms"]) > 500,
        cpu=values["busy_pct"] >= 80,
        io=values["iowait_pct"] >= 20 or values.get("io_stall_pct", 0) >= 20,
        memory=values["swapped_pages"] > 0 or values.get("memory_stall_pct", 0) >= 10,
    )
    return [key for key, triggered in tests.items() if triggered]


def requests(root, workload):
    if workload == "eps-reads":
        for row in read(root, "operations")["operations"]:
            yield row["kind"], round(row["due"] * 1e9), round(row["finished"] * 1e9)
    else:
        for filename in ("operations", "reports", "traffic"):
            if not (root / (filename + ".json")).exists():
                continue
            for row in read(root, filename):
                yield filename, row.get("planned", row["sent"]), row["ack"]
    for row in read(root, "monitor-service")["requests"]:
        yield "monitor", row["begin"], row["end"]


def summarize(samples, root, workload):
    observed = []
    marked = []
    groups = Counter()
    zero = read(root, "monitor-driver")["zero"]
    for a, b in zip(samples, samples[1:]):
        values = activity(a, b)
        observed.append(values)
        labels = flags(values)
        if labels:
            groups.update(labels)
            marked.append(
                dict(
                    start_ms=(a["ns"] - zero) / 1e6,
                    end_ms=(b["ns"] - zero) / 1e6,
                    flags=labels,
                    **values,
                )
            )
    clean = {}
    totals = Counter()
    for name, start, end in requests(root, workload):
        totals[name] += 1
        bucket = clean.setdefault(name, [])
        if not any(
            (end - zero) / 1e6 >= row["start_ms"]
            and (start - zero) / 1e6 < row["end_ms"]
            for row in marked
        ):
            bucket.append((end - start) / 1e6)
    lanes = {
        name: dict(
            total=totals[name],
            affected=totals[name] - len(items),
            unmarked=series(items) if items else None,
        )
        for name, items in clean.items()
    }
    return dict(
        intervals=len(observed),
        flagged=len(marked),
        by_cause=dict(groups),
        max_busy_pct=max(r["busy_pct"] for r in observed),
        max_iowait_pct=max(r["iowait_pct"] for r in observed),
        max_abs_utc_skew_ms=max(abs(r["utc_skew_ms"]) for r in observed),
        max_load_one=max(r["load_one"] for r in observed),
        swapped_pages=sum(r["swapped_pages"] for r in observed),
        read_kib=sum(r["read_kib"] for r in observed),
        written_kib=sum(r["written_kib"] for r in observed),
        lanes=lanes,
        marked=marked,
    )
