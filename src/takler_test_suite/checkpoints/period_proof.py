"""Rebuild each period and recovery observation using the actual selected bytes."""

import json

from ..harness.monitoring.evidence import require
from ..harness.monitoring.matrix_traffic import read
from ..recovery.inputs import A, B
from ..recovery.receipts import digest
from .peer import identify
from .period import COUNTS
from .audit import check_sequence


def lines(root, name):
    return [json.loads(r) for r in (root / (name + ".jsonl")).read_bytes().splitlines()]


def delta(a, b):
    require(type(a) is int and type(b) is int and b >= a, "inverted clocks")
    return (b - a) / 1e6


def pause(previous, start, interval):
    elapsed = delta(previous["mono"], start["mono"])
    require(elapsed >= interval * 1000, "period measured from wrong boundary")
    return dict(wait_ms=elapsed, wait_raw_ms=delta(previous["raw"], start["raw"]))


def points(root, period, sequence):
    trace = period["trace"]
    require(
        trace["run"] == root.name and not trace["dropped"],
        "incomplete checkpoint trace",
    )
    events = [
        r for r in trace["events"] if r["sequence"] == sequence and r["stage"] != "loop"
    ]
    index = {r["stage"]: r for r in events}
    require(
        len(index) == len(events)
        and index["outcome"]["published"] is index["outcome"]["success"] is period["ok"]
        and all(
            r["run"] == root.name
            and period["start"]["raw"] <= r["raw_ns"] <= period["finish"]["raw"]
            for r in events
        )
        and index["pinned"]["state_version"] == index["pinned"]["public_revision"],
        "invalid save trace",
    )
    return index


def written(root, meta, sequence, file, final):
    q = points(root, meta, sequence)
    details = identify(file)
    check_sequence(
        meta["trace"]["events"],
        sequence,
        dict(
            ok=meta["ok"],
            begin=meta["start"]["raw"],
            end=meta["finish"]["raw"],
            file=details,
        ),
        final,
        cold=sequence == 1,
    )
    require(
        meta["primary"] == details["sha256"]
        and json.loads(file.read_bytes())["saved_at"] == q["pinned"]["saved_at"],
        "incorrect file generation",
    )
    return dict(
        sequence=sequence,
        pin=q["pinned"]["raw_ns"],
        publish=q["published"]["raw_ns"],
        sha=meta["primary"],
    )


def publication(root, mode, interval):
    loop = read(root, "1-loop")
    require(loop["interval"] == interval, "wrong loop period")
    previous = loop["start"]
    worker = None
    saved = []
    trials = []
    for seq in range(1, COUNTS[mode] + 1):
        r = read(root, f"1-period-{seq}")
        result = pause(previous, r["start"], interval)
        q = points(root, r, seq)
        cold = q["process_pool"]["cold"]
        worker = worker or q["prepare"]["pid"]
        ok = not (mode == "error" and seq == 2)
        require(
            r["number"] == seq
            and r["ok"] is ok
            and previous["pid"]
            == r["start"]["pid"]
            == r["finish"]["pid"]
            != worker
            == q["prepare"]["pid"]
            and cold is (seq == 1),
            "wrong worker or unexpected outcome",
        )
        halt = read(root, f"period-{seq}.status")
        require(
            ("checkpoint_failure" in halt["halt_causes"]) != ok, "wrong failure hold"
        )
        file = root / f"period-{seq}.check"
        if ok:
            saved.append(written(root, r, seq, file, False))
        else:
            require(
                "prepare_failed" in q
                and "published" not in q
                and "file_synced" not in q
                and identify(file)["sha256"] == r["primary"] == saved[-1]["sha"],
                "lost previous successful file",
            )
        require(
            r["backup"] == (saved[-2]["sha"] if len(saved) >= 2 else None),
            "wrong backup at publication",
        )
        if seq == 2 and mode in {"error", "slow"}:
            event = read(root, "1-injection")
            finish = "file_synced" if ok else "prepare_failed"
            require(
                event["mode"] == mode
                and worker == event["start"]["pid"] == event["finish"]["pid"]
                and q["file_sync"]["raw_ns"]
                <= event["start"]["raw"]
                <= event["finish"]["raw"]
                <= q[finish]["raw_ns"],
                "missing injected sync",
            )
            if ok:
                require(
                    delta(event["start"]["mono"], event["finish"]["mono"]) >= 2000,
                    "missing storage delay",
                )
        trials.append(
            dict(
                sequence=seq,
                ok=ok,
                cold=cold,
                **result,
                write_ms=delta(r["start"]["raw"], r["finish"]["raw"]),
                pin_to_publish_ms=delta(saved[-1]["pin"], saved[-1]["publish"])
                if ok
                else None,
            )
        )
        previous = r["finish"]
    if mode == "normal":
        final = read(root, "1-stop")
        require(
            final["ok"] and final["backup"] == saved[-1]["sha"], "failed final write"
        )
        saved.append(
            written(root, final, COUNTS[mode] + 1, root / "primary.check", True)
        )
    return trials, dict(primary=saved[-1], backup=saved[-2])


def coverage(root, records, files):
    mode = records["mode"]
    count = COUNTS[mode]
    writes = records["writes"]
    cutoff = records["points"]["handoff" if mode == "normal" else "fault"]
    expected = ["load", "begin", "accepted", "init"] + [
        f"meter-{i}" for i in range(1, count + 2)
    ]
    require(
        [v["id"] for v in writes] == expected
        and [r["ack"] for r in writes] == sorted({r["ack"] for r in writes})
        and writes[-1]["ack"] < records["points"]["fault"],
        "incomplete acknowledgement ledger",
    )
    binding = read(root, "1-binding-a")
    commits = lines(root, "1-commits")
    for write in writes[4:]:
        hits = [
            v
            for v in commits
            if write["start"] <= v["at"]["raw"] <= write["ack"]
            and v["a"] == "active"
            and v["meter"] == write["value"]
            and v["holders"] == [A]
            and v["count"] == 1
        ]
        require(hits, "missing committed meter")
    result = {}
    for name, file in files.items():
        path = root / (name + ".check")
        require(
            identify(path)["sha256"] == file["sha"] == records[name]["sha256"],
            "wrong last file",
        )
        protected = [r for r in writes if r["ack"] <= file["pin"]]
        missing = writes[len(protected) :]
        require(
            all(r["start"] > file["pin"] for r in missing) and len(protected) >= 5,
            "ambiguous pin",
        )
        doc = json.loads(path.read_bytes())
        nodes = doc["runtime"]["nodes"]
        require(
            doc["format_version"] == 3
            and nodes[A]["definition_generation"] == binding["generation"]
            and nodes[A]["state"]["status"] == 5
            and nodes[A]["attempt_id"] == binding["attempt"]
            and nodes[A]["meter_values"]["step"] == protected[-1]["value"]
            and nodes[B]["state"]["status"] == 3
            and nodes[B]["attempt_id"] is None
            and nodes["/source"]["limit_usage"]["work"] == dict(value=1, node_paths=[A])
            and doc["secrets"]["job_passwords"] == binding["secrets"]["job_passwords"],
            "incorrect saved identity, meter or limit",
        )
        result[name] = dict(
            sequence=file["sequence"],
            confirmed=len(writes),
            covered=len(protected),
            meter=protected[-1]["value"],
            uncovered=[r["id"] for r in missing],
            unknown_replies=0,
            exposure_ms=delta(missing[0]["ack"], cutoff) if missing else 0.0,
            age_ms=delta(file["pin"], cutoff),
            pin_to_publish_ms=delta(file["pin"], file["publish"]),
        )
    return result


def verification_timeline(points, held):
    order = "fault stopped restart selected ping queryable "
    if "blocked_confirm" in points:
        order += "blocked_confirm repaired "
    order += (
        "observed_until"
        if held
        else "reviewed approved resumed original_exit authorized accepted drained"
    )
    result = []
    previous = points["fault"]
    for label in order.split():
        current = points[label]
        result.append(
            dict(
                event=label,
                elapsed_ms=delta(points["fault"], current),
                step_ms=delta(previous, current),
            )
        )
        previous = current
    require(
        result[-1]["elapsed_ms"] <= 300000
        and delta(previous, points["cleanup"]) <= 30000,
        "recovery or cleanup exceeded observation budget",
    )
    if held:
        require(
            "resumed" not in points
            and "authorized" not in points
            and "drained" not in points,
            "unresolved work counted as drained",
        )
    else:
        require(
            points["original_exit"] <= points["original_ack"] <= points["accepted"],
            "wrong child acknowledgement",
        )
    return result


def jobs(root, records):
    start = read(root, "frozen-receipts")
    held = records["mode"] == "held"
    history = read(root, "receipts")

    def receipt(doc):
        require(
            doc["revision"]
            == digest(
                {
                    k: v
                    for k, v in doc.items()
                    if k not in ("revision", "observed_ns", "utc_ns")
                }
            )
            and doc["scope"] == root.name
            and doc["first"] == 1
            and doc["submitter"] == "controlled"
            and len(doc["pages"]) == 1
            and doc["pages"][0]["last"],
            "corrupt receipt set",
        )
        rows = doc["pages"][0]["rows"]
        require(
            [r["seq"] for r in rows] == list(range(1, doc["through"] + 1)),
            "wrong receipt order",
        )
        return rows

    initial, final = receipt(start), receipt(history)
    require(
        start["fenced"] is not held
        and initial == final[:3]
        and len(final) == (4 if held else 8),
        "extra or missing work",
    )
    original = lines(root, "1-attempts")
    after = lines(root, "2-attempts")
    require(
        len(original) == 1
        and len([a for a in after if a["task"] == "b"]) == int(not held)
        and all(
            a["attempt"] == original[0]["attempt"] for a in after if a["task"] == "a"
        ),
        "unexpected task after recovery",
    )
    for offset, name in ((0, "a"), (4, "b")):
        if held and name == "b":
            continue
        job = final[offset : offset + 4]
        binding = read(root, ("1" if name == "a" else "2") + "-binding-" + name)
        require(
            [item["event"] for item in job]
            == ["intent", "accepted", "started", "completed"]
            and all(
                item["path"] == "/source/" + name
                and item["attempt"] == binding["attempt"]
                and item["generation"] == binding["generation"]
                and item["ticket"] == job[0]["ticket"]
                for item in job
            ),
            "wrong original attempt",
        )
        ticket = job[0]["ticket"]
        require(
            len(ticket) == 36
            and ticket.isascii()
            and set(ticket) <= set("0123456789abcdef-"),
            "unexpected job identifier",
        )
        directory = root / ticket
        birth = read(directory, "kernel-birth")
        exit_record = read(directory, "kernel-exit")
        require(
            exit_record["code"] == read(directory, "reaped")["returncode"] == 0
            and all(
                item["unit"] == birth["unit"] == exit_record["unit"]
                and item["job"] == birth["job"]
                for item in job[1:]
            )
            and (directory / "product").read_text() == binding["attempt"] + "\n",
            "missing external completion",
        )
        if name == "b":
            require(
                binding["at"]["raw"] == records["points"]["authorized"],
                "wrong authorization time",
            )
    commits = lines(root, "2-commits")
    require(
        all(c["count"] == len(c["holders"]) <= 1 for c in commits)
        and not any(
            c["b"] in ("submitted", "active") and c["a"] != "complete" for c in commits
        ),
        "premature resource transfer",
    )
    if not held:
        require(
            any(c["holders"] == [B] for c in commits)
            and commits[-1]["count"] == 0
            and commits[-1]["b"] == "complete",
            "missing token handoff",
        )


def recovery(root, records, files, results):
    mode = records["mode"]
    timeline = records["points"].copy()
    held = mode == "held"
    trace = read(root, "2-loop")["trace"]
    selected = [r for r in trace["events"] if r["stage"] == "selected"]
    require(len(selected) == 1 and not trace["dropped"], "missing selected file")
    timeline["selected"] = selected[0]["raw_ns"]
    view = read(root, "initial-review")
    source = "backup" if mode == "fallback" else "primary"
    status = read(root, "held.status")
    summary = status["restore_summary"]
    active = read(root, "restored")["nodes_by_path"][A]["groups"]["runtime"]
    require(
        summary["source"] == source == view["selected"]["source"]
        and view["selected"]["sha256"] == files[source]["sha"]
        and view["selected"]["reason"]
        == ("primary_invalid" if source == "backup" else "primary")
        and summary["in_flight_count"] == 1
        and "recovery" in status["halt_causes"]
        and active["attempt_id"] == read(root, "1-binding-a")["attempt"]
        and active["meter_values"]["step"] == results[source]["meter"]
        and bool(view["unresolved"]) == held,
        "wrong source, restored task or hold",
    )
    require(records["manual_wait_ns"] == 0, "unexpected manual input")
    if held:
        require(
            "submitter_unfenced" in view["issues"]
            and records["blocked"] == "submitter_unfenced"
            and not (root / "approval.json").exists(),
            "wrong unresolved outcome",
        )
    else:
        approved = read(root, "approval")
        require(
            approved["verified"]
            and approved["phase"] == "approved"
            and len(approved["snapshot"]) == 64,
            "missing approval",
        )
    if mode != "normal":
        require(
            timeline["fault"] <= timeline["sent"] <= timeline["stopped"],
            "unconfirmed crash signal",
        )
    return dict(
        source=source,
        blocked=records.get("blocked"),
        manual_wait_ms=0,
        restart_to_queryable_ms=delta(timeline["restart"], timeline["queryable"]),
        timeline=verification_timeline(timeline, held),
    )


def repair(root, records, files, interval):
    points = records["points"]
    if records["mode"] != "error":
        require(
            not (root / "2-period-1.json").exists()
            and not {"blocked_confirm", "repaired"}.intersection(points),
            "unexpected recovery save",
        )
        return None
    loop = read(root, "2-loop")
    r = read(root, "2-period-1")
    w = written(root, r, 1, root / "repaired.check", False)
    replies = [
        e
        for e in lines(root, "events")
        if e["kind"] == "recovery" and e["operation"] == "confirm"
    ]
    require(
        loop["interval"] == interval
        and len(replies) == 2
        and replies[0]["exit"] == 1
        and replies[0]["reply"]["flag"] == 33
        and replies[0]["reply"]["code"] == "checkpoint_failed"
        and replies[1]["exit"] == 0
        and replies[1]["reply"] == read(root, "approval")
        and points["blocked_confirm"]
        <= r["start"]["raw"]
        < r["finish"]["raw"]
        <= points["repaired"]
        and set(read(root, "held.status")["halt_causes"])
        == {"recovery", "checkpoint_failure"}
        and read(root, "repair.status")["halt_causes"] == ["recovery"]
        and r["backup"] == files["primary"]["sha"],
        "unproved failure hold repair",
    )
    return dict(
        sequence=1,
        ok=True,
        cold=True,
        **pause(loop["start"], r["start"], interval),
        write_ms=delta(r["start"]["raw"], r["finish"]["raw"]),
        pin_to_publish_ms=delta(w["pin"], w["publish"]),
    )


def assess(root, mode, interval):
    records = read(root, "period")
    require(records["mode"] == mode and records["run"] == root.name, "wrong run")
    trials, files = publication(root, mode, interval)
    results = coverage(root, records, files)
    jobs(root, records)
    return dict(
        run=root.name,
        mode=mode,
        attempts=trials,
        repair=repair(root, records, files, interval),
        files=results,
        gap_ms=delta(files["backup"]["pin"], files["primary"]["pin"]),
        **recovery(root, records, files, results),
    )
