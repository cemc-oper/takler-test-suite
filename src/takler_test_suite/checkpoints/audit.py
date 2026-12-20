"""Recompute a window from the raw service, process, reader and caller clocks."""

from collections import Counter, defaultdict
from hashlib import sha256
import json

from ..harness.monitoring import (
    matrix_audit,
    matrix_machine,
    matrix_proof,
    matrix_activity,
)
from ..harness.monitoring.evidence import require
from ..harness.monitoring.matrix_traffic import lane, read
from ..replay.samples import WRITE
from .peer import identify
from . import exposure, readback
from .plan import cells, workload

COMMON = "request reserved pin pinned"
WORKER = "admitted queue slot process_pool process_submit pack packed unpack unpacked"
PREPARE = "prepare stream definitions runtime cross_check validated encode_definitions encode_runtime encode_secrets flush file_sync file_synced prepared"
PUBLISH = "publish_wait publish_locked primary_replace directory_sync published outcome returned"


def check_sequence(events, seq, row, final, *, cold=True):
    rows = [r for r in events if r["sequence"] == seq]
    names = [r["stage"] for r in rows]
    points = {r["stage"]: r for r in rows}
    expected = [COMMON, "inline" if final else WORKER, PREPARE]
    if not final:
        expected.append("process_result ready_to_publish")
    if seq > 1:
        expected.append(
            PUBLISH.replace("primary_replace", "backup backup_replace primary_replace")
        )
    else:
        expected.append(PUBLISH)
    last = -1
    for stage in " ".join(expected).split():
        require(names.count(stage) == 1, "missing or duplicate stage")
        last = names.index(stage, last + 1)
    clocks = [r["raw_ns"] for r in rows]
    start = points["request"]
    pin = points["pinned"]
    result = points["outcome"]
    require(
        row["ok"] is True
        and start["final"] is final
        and all(r["entry"] == ("sync" if final else "async") for r in rows)
        and clocks == sorted(clocks)
        and row["begin"] <= clocks[0] < clocks[-1] <= row["end"]
        and result["success"]
        and result["published"]
        and points["returned"]["success"]
        and result["last_success"] == result["last_outcome"] == seq
        and pin["state_version"] == pin["public_revision"]
        and points["flush"]["output_bytes"] == row["file"]["size"] > 0,
        "unverified publication",
    )
    if not final:
        require(
            points["process_pool"]["cold"] is cold
            and points["packed"]["compressed_bytes"] > 0
            and points["pack"]["pid"]
            == start["pid"]
            == points["published"]["pid"]
            != points["prepare"]["pid"]
            and points["pack"]["tid"] != start["tid"] != points["published"]["tid"],
            "wrong worker",
        )
    return dict(
        begin=row["begin"],
        end=row["end"],
        sequence=seq,
        version=pin["state_version"],
        serial=pin["core_serial"],
        pid=start["pid"],
        fixed=pin["raw_ns"],
        published=points["published"]["raw_ns"],
        size=row["file"]["size"],
        ms=(row["end"] - row["begin"]) / 1e6,
        stages_ms={
            k: (v["raw_ns"] - row["begin"]) / 1e6
            for k, v in points.items()
            if k != "loop"
        },
        gap_ms=max((r.get("gap_ns", 0) for r in rows), default=0) / 1e6
        if not final
        else None,
    )


def check_writes(root, offset, zero, end):
    data = read(root, "checkpoint")
    trace = data["trace"]
    events = trace["events"]
    number = 1 + int(offset is not None)
    stop = data["stop"]
    require(
        trace["run"] == root.name
        and trace["clock"] == "monotonic_ns"
        and not trace["dropped"]
        and all(e["run"] == root.name for e in events)
        and {e["sequence"] for e in events} == set(range(1, number + 1))
        and data["zero"] == zero
        and data["offset"] == offset
        and zero < end < stop["begin"]
        and stop["file"] == identify(root / "state.check"),
        "mixed clocks, extra write or missing stop",
    )
    final = check_sequence(events, number, stop, True)
    w = data["window"]
    backup = root / "state.check.b"
    if offset is None:
        require(
            w is None
            and "backup" not in data
            and not backup.exists()
            and not backup.is_symlink(),
            "unexpected save in control",
        )
        return dict(stop=final)
    require(
        w
        and zero + round(offset * 1e9) == w.get("due") <= w["begin"] < w["end"] <= end
        and data["backup"] == w["file"] == identify(backup)
        and w["file"]["inode"] != stop["file"]["inode"],
        "missing window or backup",
    )
    saved = check_sequence(events, 1, w, False)
    require(
        saved["pid"] == final["pid"] and saved["version"] <= final["version"],
        "writer changed or regressed",
    )
    return dict(**saved, stop=final, late_ms=(w["begin"] - w["due"]) / 1e6)


def overlaps(begin, end, save):
    return begin < save["end"] and end > save["begin"]


def reader_overlap(root, cell, save, zero, end):
    if cell["cell"] != "D":
        return {}
    trace = read(root, "monitor-service")
    result = {}
    for name, process in read(root, "monitor-driver")["processes"].items():
        events = matrix_proof.events(root / name / "events.jsonl")
        _, _, updates = matrix_proof.lifecycle(events, process)
        installed = [r for r in updates if r["state"] == "confirming"]
        key = installed[0]["monitor_id"]
        chain = [r for r in trace["batches"] if r["monitor_id"] == key]
        counts = []
        for b in chain[:2]:
            calls = [
                q
                for q in trace["requests"]
                if q["batch_id"] == b["batch_id"] and q["op"] == "page"
            ]
            counts.append(sum(overlaps(q["begin"], q["end"], save) for q in calls))
        middle = [r for r in installed[1:] if zero < r["ns"] < end]
        require(
            len(counts) == 2
            and (sum(counts) > 0 if cell["start"] == "cold" else middle),
            "missing actual reader overlap",
        )
        result[name] = dict(
            first_pages=counts[0],
            catch_up_pages=counts[1],
            middle=len(middle),
            during=sum(save["begin"] < r["ns"] < save["end"] for r in middle),
        )
    require(
        len(result) == sum(cell[k] for k in ("python", "go", "tui")), "missing reader"
    )
    return result


def requests(root, plan):
    paths = {p: i for i, p in enumerate(read(root, "ready")["paths"][480:960])}
    rows = {}

    def add(key, kind, r):
        require(key not in rows, "duplicate operation")
        rows[key] = dict(
            kind=kind, **{k: r.get(k) for k in ("planned", "sent", "ack", "flag")}
        )

    for r in read(root, "operations"):
        i = r["id"]
        add(f"s/{i}", "source_" + plan["rows"][i]["kind"], r)
    for r in read(root, "reports"):
        add(f"e/{paths[r['path']]}/{r['kind']}", "executor_" + r["kind"], r)
    for r in read(root, "traffic"):
        add(f"t/{r['kind']}/{r['index']}", r["kind"], r)
    counts = {"source_" + kind: 120 for kind in ("meter", "event", "done", "force")}
    counts.update(executor_init=480, executor_done=480, meter=201, ping=600, query=600)
    counts[WRITE] = 231
    require(Counter(r["kind"] for r in rows.values()) == counts, "request plan changed")
    return rows


def classify(rows, save):
    buckets = dict(during=[], outside=[], unsent=[], unfinished=[])
    for key, r in sorted(rows.items()):
        if r["sent"] is None:
            require(r["ack"] is None, "reply without send")
            label = "unsent"
        elif r["ack"] is None:
            label = "unfinished"
        else:
            require(r["planned"] <= r["sent"] <= r["ack"], "invalid caller clock")
            label = "during" if overlaps(r["sent"], r["ack"], save) else "outside"
        buckets[label].append(key)
    return buckets


def counts(buckets):
    return {name: len(keys) for name, keys in buckets.items()}


def compare_requests(sample, control, save, reported):
    require(
        sample.keys() == control.keys()
        and all(a["kind"] == control[k]["kind"] for k, a in sample.items()),
        "different operations",
    )
    buckets = classify(sample, save)
    require(
        buckets["during"]
        and buckets["outside"]
        and not buckets["unfinished"]
        and not buckets["unsent"]
        and counts(buckets) == reported,
        "missing or forged intersection",
    )
    result = {}
    for name, keys in buckets.items():
        values = defaultdict(list)
        for k in keys:
            kind = sample[k]["kind"]
            values[kind].append(k)
            if (
                kind.startswith(("executor_", "source_"))
                and kind != "source_force"
                or kind == "meter"
            ):
                values["children"].append(k)
            values["all"].append(k)
        result[name] = {}
        for kind, ids in sorted(values.items()):
            stats = [
                lane([side[i] for i in ids], len(ids)) for side in (sample, control)
            ]
            result[name][kind] = dict(
                saved=stats[0],
                control=stats[1],
                ids_sha256=sha256(json.dumps(ids).encode()).hexdigest(),
            )
    return result


def assess(directory, item, environment):
    root = matrix_proof.only(directory.glob("cap-008-*"), "one CAP-008 run required")
    cell, plan = cells()[item["id"]], workload()
    ready = read(root, "ready")
    matrix_machine.peer(ready, environment, item)
    result = matrix_audit.verify_trial(directory, root, cell, plan, "CAP-008")
    driver = read(root, "monitor-driver")
    zero, end = driver["zero"], read(root, "service")["end"]["ns"]
    save = check_writes(root, cell["offset"], zero, end)
    stop = save["stop"]
    require(
        ready["pid"] == stop["pid"]
        and driver["closed"]["ns"] < stop["begin"]
        and driver["final"]
        == dict(success=True, saves=stop["sequence"], stop=stop["begin"]),
        "wrong server or stop",
    )
    if cell["offset"] is not None:
        part = counts(classify(requests(root, plan), save))
        require(
            part["during"]
            and part["outside"]
            and not part["unsent"]
            and not part["unfinished"],
            "incomplete overlap",
        )
        save["intersections"] = part
        save["readers"] = reader_overlap(root, cell, save, zero, end)
    budget = read(root, "command-budget")
    require(
        len(budget) == result["service"]["monitor_samples"]
        and budget[-1][1:] == [0, 0, 0]
        and all(
            0 <= running <= min(16, pending) and pending <= 128 and 0 <= cached <= 256
            for _, pending, running, cached in budget
        ),
        "missing or overfull command samples",
    )
    result["commands"] = dict(
        zip(
            ("pending", "running", "cached"),
            (max(x) for x in list(zip(*budget))[1:]),
            strict=True,
        )
    )
    samples = matrix_proof.events(directory / "resources.jsonl")
    result["activity"] = matrix_activity.summarize(samples, root, "mixed")
    result["readback"] = readback.audit(root)
    result["coverage"] = exposure.summary(root)
    result["save"] = save
    return root, result
