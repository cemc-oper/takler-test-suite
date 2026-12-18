"""Independently tie sampled views to the pinned source, job state and real terminal."""

from hashlib import sha256
from itertools import zip_longest
import json
import re

from ...full_monitor.reference import compare_record
from ...full_monitor.view import parse, position
from .evidence import require
from .matrix_proof import events, only, SECONDS
from .matrix_traffic import read

FAULT_POINTS = (
    "waiting",
    "requeued",
    "before_replace",
    "replaced",
    "stopping",
    "drained",
)


def layout(cell, recovered=False):
    if recovered:
        return ("V",)
    workload = cell["workload"]
    middle = (
        FAULT_POINTS
        if workload == "faults"
        else ("W",)
        if workload.startswith("burst")
        else ("t20", "t40")
    )
    return ("V", *middle, "end", "next")


def same_bytes(reference, actual, expected):
    with actual.open("rb") as stream:
        digest = sha256()
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    if digest.hexdigest() == expected:
        return
    with reference.open("rb") as left, actual.open("rb") as right:
        for n, (a, b) in enumerate(zip_longest(left, right)):
            if a != b:
                require(a and b, "missing view record")
                compare_record(parse(a), parse(b))
                raise ValueError(f"different encoding at record {n}")
    raise ValueError("reference digest mismatch")


def extract(path, digest, count, paths):
    # Match only the synthetic paths. Never trust credentials or client-side merges.
    found = {}
    keys = {json.dumps(p).encode(): p for p in paths}
    h = sha256()
    with path.open("rb") as stream:
        header = stream.readline()
        h.update(header)
        context = parse(header)
        require(
            context[0] == "context" and context[1] == [] and context[2]["flag"] == 0,
            "service context",
        )
        i = 0
        for i, line in enumerate(stream, 1):
            h.update(line)
            if keys:
                name = keys.get(line[8 : line.find(b",", 8)])
                if name is not None:
                    record = parse(line)
                    require(
                        record[0] == "put"
                        and record[1][0] == name
                        and name not in found,
                        "duplicate path",
                    )
                    found[name] = record[1]
    require(
        i == count and found.keys() == set(paths) and h.hexdigest() == digest,
        "missing or changed reference",
    )
    return context, found


def check_task(row, actual):
    summary = row[3]
    runtime = row[4][2]
    require(
        summary[3:]
        == [
            actual["status"],
            actual["suspended"],
            actual["generation"],
            actual["attempt"],
        ]
        and runtime[3] == actual["tries"]
        and runtime[4] == actual["attempt"]
        and bool(runtime[9]) == actual["unknown"],
        "job identity, try count, submission or state mismatch",
    )


def samples(root, cell, ready, trace, driver, views, *, recovered=False):
    labels = layout(cell, recovered)
    refs = read(root, "reference")
    count = (
        ready.get("nodes", 0) + 1
        if not recovered
        else read(root.parent, "recovered")["final"]["count"]
    )
    lookup = {}
    cancelled = driver.get("cancel", {}).get("barrier", {}).get("monitor_id")
    for row in trace["samples"]:
        key = row["monitor_id"], row["label"]
        require(
            key not in lookup and 0 <= row["ref"] < len(refs),
            "invalid or duplicate sample",
        )
        lookup[key] = row
    required = {(k, label) for k in views or [None] for label in labels}
    if cancelled:
        required.add((cancelled, "V"))
    require(
        lookup.keys() == required, "missing reference for a required reader or stage"
    )
    require(
        {s["ref"] for s in lookup.values()} == set(range(len(refs))),
        "unknown reference",
    )
    if not recovered:
        snapshots = driver["snapshots"]
        require(
            set(snapshots) == set(labels) - {"V", "W"}, "missing observation boundary"
        )
        for label, snap in snapshots.items():
            require(
                snap["service"] == trace["controls"][label]
                and snap["begin"] <= snap["service"]["ns"] <= snap["end"]
                and set(snap["readers"]) == {v["name"] for v in views.values()},
                "incomplete driver snapshot",
            )
            require(
                all(
                    snap["begin"] <= q["ns"] <= snap["end"]
                    for q in snap["readers"].values()
                ),
                "capture outside recorded interval",
            )
            if label in ("t20", "t40"):
                require(
                    snap["begin"] >= driver["zero"] + int(label[1:]) * 10**9
                    and snap["end"] < driver["zero"] + 60 * 10**9,
                    "sample outside traffic",
                )
        for identity in views or [None]:
            targets = [lookup[identity, label]["target"] for label in labels]
            require(
                targets[-2:] == [driver["end"]["target"], driver["closed"]["target"]],
                "end sample mismatch",
            )
            if "t20" in labels:
                require(
                    all(a < b for a, b in zip(targets, targets[1:]))
                    and any(
                        p["target"] > targets[2]
                        and p["ns"] > snapshots["t40"]["end"]
                        and p["ns"] < driver["end"]["ns"]
                        for p in trace["published"]
                    ),
                    "no distinct intermediate samples during writes",
                )
            if "W" in labels:
                require(
                    targets[0] < targets[1] <= targets[-2], "no post-baseline update"
                )
    fault = cell["workload"] == "faults"
    selected = [*ready["paths"], ready["marker"]] if fault else [ready["marker"]]
    inspected = []
    for index, ref in enumerate(refs):
        require(
            ref["session_id"] == ready["session_id"] and ref["nodes"] == count,
            "wrong reference session or node count",
        )
        inspected.append(
            extract(root / f"reference-{index}.ndjson", ref["sha256"], count, selected)
        )
    if recovered:
        require(inspected[0][0][-1] == "recovery_halt", "recovery not halted")
        stages = {"V": read(root.parent, "recovered")["final"]}
    elif fault:
        stages = {**read(root, "stages"), "end": read(root, "service")["final"]}
    else:
        stages = {}
    for (identity, label), s in lookup.items():
        ref = refs[s["ref"]]
        require(
            s["target"] == ref["target"] and ref["ns"] <= s["ns"], "wrong pin version"
        )
        if label in stages:
            stage = stages[label]
            for name, actual in stage["tasks"].items():
                check_task(inspected[s["ref"]][1][name], actual)
        if cancelled is not None and identity == cancelled:
            head = only(
                (b for b in trace["batches"] if b["monitor_id"] == identity),
                "missing cancelled baseline",
            )
            require(
                head["target"] == ref["target"]
                and head["proof"]["sha256"] == ref["sha256"],
                "wrong cancelled baseline",
            )
            continue
        if identity is None:
            require(
                (
                    label == "W"
                    and any(x["target"] == s["target"] for x in trace["published"])
                )
                or (
                    label != "W"
                    and s["target"]
                    == trace["controls"]["monitor-begin" if label == "V" else label][
                        "target"
                    ]
                ),
                "wrong control reference",
            )
            continue
        view = views[identity]
        name = view["name"]
        if label in ("V", "W"):
            index = 1 if label == "V" else 2
            recorded = only(
                (
                    e
                    for e in view["events"]
                    if e["event"] == "saved" and e["index"] == index
                ),
                "missing first or second saved view",
            )
        else:
            recorded = driver["snapshots"][label]["readers"][name]
            require(
                recorded["event"] == "dump" and recorded in view["events"],
                "reader dump not witnessed",
            )
            index = recorded["index"]
        require(1 <= index <= len(view["installed"]), "unknown installation")
        install = view["installed"][index - 1]
        require(
            not recorded["stale"]
            and recorded["ns"] >= install["ns"]
            and recorded["monitor_id"] == identity
            and position(recorded["position"])
            == position(install["position"])
            == tuple(ref["target"]),
            "different sampled version",
        )
        if label == "V":
            require(
                view["base"]["proof"]["sha256"] == ref["sha256"],
                "baseline proof does not match reference",
            )
        same_bytes(
            root / f"reference-{s['ref']}.ndjson",
            root / name / f"installed-{index:06d}.ndjson",
            ref["sha256"],
        )
    if not recovered:
        for identity in views or [None]:
            old, new = [lookup[identity, k] for k in ("end", "next")]
            a, b = [inspected[item["ref"]][1][ready["marker"]] for item in (old, new)]
            require(
                a[3][4] != b[3][4]
                and a[3][5:] == b[3][5:]
                and a[4][2][3] == b[4][2][3] == 0,
                "marker did not change independently",
            )
    return dict(refs=len(refs), samples=len(lookup), verified=len(views) * len(labels))


def terminal(root, ready, trace, driver, view):
    directory = root / view["name"]
    detail = driver["terminal"]
    path = detail["path"]
    actor = detail["actor"]
    require(path == ready["paths"][480 + actor], "selected wrong job")
    done = only(
        (q for q in read(root, "reports") if q["path"] == path and q["kind"] == "done"),
        "missing selected Complete",
    )
    receipt = only(
        (q for q in read(root, "receipts") if q["path"] == path),
        "missing selected acceptance",
    )
    finish = only(
        (row["complete"] for row in read(root, "matched") if row["id"] == actor),
        "missing effective Complete",
    )
    require(
        done["sent"] <= finish <= done["ack"] and receipt["attempt"] == done["attempt"],
        "terminal target not complete",
    )
    # The first public tree covering the effective native change must occur
    # within the same RPC. Other UI status changes are not the completion.
    changed = next(
        (
            p
            for p in trace["published"]
            if finish <= p["ns"] <= done["ack"] and p["keys"]
        ),
        None,
    )
    require(changed, "selected completion never published")
    frames = events(directory / "frames.jsonl")
    require(
        [q["label"] for q in frames] == ["paint", "search", "selected", "changed"],
        "missing terminal screen",
    )
    first = view["installed"][0]
    before = next(
        (
            r
            for r in view["installed"]
            if position(r["position"]) >= tuple(changed["target"])
        ),
        None,
    )
    require(before and changed["ns"] <= before["ns"], "missing visible update")
    ui = events(directory / "ui.jsonl")
    require(
        any(
            q["selected"] == q["detail"] == path
            and q["node_state"] == "queued"
            and q["attempt"] is None
            and q["ns"] < finish
            for q in ui
        ),
        "wrong queued detail",
    )
    require(
        any(
            q["selected"] == q["detail"] == path
            and q["node_state"] == "complete"
            and q["attempt"] == receipt["attempt"]
            and q["ns"] >= finish
            for q in ui
        ),
        "wrong completed attempt",
    )
    require(
        detail["selected"]["ns"]
        < detail["planned"]
        <= finish
        <= detail["changed"]["ns"],
        "selection not present at transition",
    )
    for row in frames:
        kind = row["label"]
        text = (directory / (kind + ".txt")).read_text()
        if kind == "search":
            require("Find path in this view" in text, "no search")
            continue
        require(
            row == detail[kind] and f"{first['nodes']:,} nodes" in text,
            "no real data line",
        )
        match = re.search(r"Monitor \w+\s+v(\d+)\.(\d+)", text)
        require(match, "missing terminal position")
        target = tuple(map(int, match.groups()))
        visible = only(
            (q for q in view["installed"] if position(q["position"]) == target),
            "paint without install",
        )
        require(visible["ns"] <= row["ns"], "premature drawing")
        if kind == "paint":
            require("f000" in text, "empty tree")
        else:
            require(
                path in text and receipt["generation"] in text,
                "wrong selected generation",
            )
            if kind == "changed":
                require(
                    "■■ complete" in text
                    and receipt["attempt"] in text
                    and target >= tuple(changed["target"]),
                    "old completed detail",
                )
            else:
                require(
                    "■■ queued" in text and "Attempt ID: none" in text,
                    "unconfirmed job identity",
                )
    exit_result = read(directory, "exit")
    process = driver["processes"][view["name"]]
    require(
        exit_result["pid"] == process["pid"]
        and exit_result["status"] == "0"
        and exit_result["signal"] in ("", "0")
        and exit_result["ns"] >= process["close"]["ns"],
        "terminal shutdown",
    )
    paint = detail["paint"]["ns"]
    complete = detail["changed"]["ns"]
    result = dict(
        process_to_data_ms=(paint - process["launch"]) / 1e6,
        open_to_data_ms=(paint - view["opened"]["ns"]) / 1e6,
        base_to_data_ms=(paint - first["ns"]) / 1e6,
        installation_to_draw_ms=(complete - before["ns"]) / 1e6,
        publication_to_draw_ms=(complete - changed["ns"]) / 1e6,
        complete_to_draw_ms=(complete - finish) / 1e6,
        exit_ms=(exit_result["ns"] - process["close"]["start_ns"]) / 1e6,
        frames=len(frames),
    )
    result["performance"] = (
        max(result["base_to_data_ms"], result["installation_to_draw_ms"])
        <= SECONDS["draw"] * 1000
    )
    return result
