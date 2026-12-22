"""Replay the three independent processes per compatibility cell; export counts only."""

import argparse
from collections import Counter
import csv
from hashlib import sha256
import json
from pathlib import Path
import re

from .compatibility import CELLS, Cell, check_capabilities, monitor_pair
from .compatibility_wire import LEAF, compare_capture
from .evidence import compare, require
from .qualification import CONFIG


def read(path):
    return json.loads(path.read_bytes())


def lines(path):
    return list(map(json.loads, path.read_bytes().splitlines()))


def result(root, cell, case, *, exit_codes=None):
    path = root / cell.name
    [directory] = list(path.glob(case.lower() + "-*/report.json"))
    doc = read(directory)
    exited = (
        read(path / "exit.json") == {"returncode": 0}
        if exit_codes is None
        else exit_codes.get(cell.name) == 0
    )
    require(
        doc["result"] == "passed"
        and doc["case_id"] == case
        and doc["compatibility"] == cell.name
        and doc["client"] == cell.language
        and doc["transport"] == cell.transport
        and exited,
        "missing or wrong compatibility result",
    )
    cleanup = doc["cleanup"]
    require(
        cleanup["port_free"]
        and cleanup["returncode"] == 0
        and not cleanup["forced"]
        and cleanup["pid"] == doc["server"]["pid"],
        "unsuccessful server cleanup",
    )
    root = directory.parent
    if case in ("QRY-002", "QRY-003"):
        check_capabilities(read(root / "v1-capabilities.json"))
        require(
            not any(
                row["command"].startswith("monitor")
                for row in lines(root / "audit.jsonl")
            ),
            "monitor in v1 workload",
        )
    return root, doc["checks"]


def stable_output(doc):
    """Keep the exact per-client text except timestamps, endpoints and session IDs."""
    output = {}
    require(set(doc) == {"show", "sync", "denied", "missing"}, "missing command")
    for name, code in (("show", 0), ("sync", 0), ("missing", 3), ("denied", 1)):
        value = doc[name]
        require(value["code"] == code, "wrong command status")
        text = value["out"]
        if code == 0:
            require(bool(text) and not value["err"], "empty command response")
            text, n = re.subn(
                r"(?m)^# summary as_of=[0-9T:.Z+-]+$", "# summary as_of=<time>", text
            )
            require(n == 1, "missing summary time")
            if name == "sync":
                text, n = re.subn(
                    r"(?m)^(# revision=\d+ session=)[a-zA-Z0-9_-]+$",
                    r"\1<session>",
                    text,
                )
                require(n == 1, "missing finite sync identity")
        else:
            require(not text and value["err"], "invalid rejection")
        output[name] = (
            code,
            text,
            re.sub(r"127\.0\.0\.1:\d+", "<endpoint>", value["err"]),
        )
    return output


def comparison(directory):
    doc = read(directory / "samples.json")
    check_capabilities(doc["caps"])
    first, detail = doc["first"], doc["detail"]
    require(
        detail["path"] == LEAF
        and detail["session_id"] == first["session_id"]
        and detail["query_id"] == first["query_id"],
        "wrong v1 detail",
    )
    for key in ("as_of", "query_id", "session_id"):
        for part in (first, detail):
            require(part.pop(key), "missing identity")
    for key in ("snapshot_id", "expires_at"):
        require(first.pop(key), "missing snapshot")
    require(detail.pop("flow_generation"), "missing generation")
    return doc, stable_output(read(directory / "commands.json"))


def strict_result(cell, directory, checks, *, full_pair=False):
    terminal = (full_pair or cell.client == "new") and cell.language == "python"
    mode = (
        "full"
        if full_pair
        else "v1"
        if cell.client == "old"
        else "full"
        if cell.server == "new"
        else "unsupported"
    )
    require(checks["mode"] == mode, "wrong compatibility mode")
    events = Counter(
        row["command"]
        for row in lines(directory / "audit.jsonl")
        if row["outcome"] == "success"
    )
    if terminal:
        doc = read(directory / "terminal.json")
        legacy = not full_pair and cell.server == "old"
        require(
            doc["suspended"] is True and doc["legacy"] is legacy, "TUI action failed"
        )
        marker = "sampled" if legacy else "Monitor current"
        require(
            all(marker in doc[label] for label in ("before", "after")),
            "TUI did not disclose coverage",
        )
        require(
            (directory / "terminal.svg").stat().st_size > 0, "missing terminal frame"
        )
        require(checks["tui"] == ("legacy" if legacy else "full"), "wrong TUI mode")
    else:
        require(checks["tui"] is None, "unexpected terminal")
    if mode != "full":
        require(
            not any(cmd.startswith("monitor") for cmd in events), "unexpected monitor"
        )
    if mode == "v1":
        require(not (directory / "strict").exists(), "unexpected strict call")
        return 0
    probe = directory / "strict"
    rows = lines(probe / "events.jsonl")
    require(
        rows[0]["event"] == "open"
        and rows[-1]["event"] == "closed"
        and all(x["ok"] for x in rows),
        "unclosed reader",
    )
    if mode == "unsupported":
        require(
            len(rows) == 3
            and rows[1]["legacy"]
            and rows[1]["state"] == "unsupported"
            and rows[1]["reason"] == "unsupported_capability"
            and rows[1]["index"] == 0,
            "unverified legacy result",
        )
        return 0
    require(
        all(
            events["monitor_" + name]
            for name in (
                "capabilities",
                "open",
                "page",
                "chunk",
                "poll",
                "ack",
                "close",
            )
        ),
        "missing server operation",
    )
    saved = [row for row in rows if row["event"] == "saved"]
    require([row["index"] for row in saved] == [1, 2], "missing installation")
    for index, row in enumerate(saved, 1):
        compare_capture(
            probe / f"installed-{index:06d}.ndjson",
            read(directory / f"reference-{index}.json"),
            row,
        )
        require(
            row["pages"] > 0 and row["rebuilds"] == row["reconnects"] == 0,
            "monitor discontinuity",
        )
    require(
        saved[0]["pages"] >= 2 and saved[0]["monitor_id"] == saved[1]["monitor_id"],
        "missing paging or continuity",
    )
    return len(saved)


def check_session(directory, checks):
    for key in (
        "unchanged_since",
        "sparse_changes",
        "page_expiry",
        "scope_lease_continued",
        "reconnect_same_service",
        "replacement_reset_and_deletions",
        "submitted_before_downstream_init",
    ):
        require(checks[key] is True, "missing session check")
    doc = read(directory / "session-contract.json")
    paths = ["/session/producer", "/session/downstream"]
    phases = (
        ("active", "active", "queued"),
        ("submitted", "complete", "submitted"),
        ("dependency", "complete", "active"),
        ("converged", "complete", "complete"),
    )
    for phase, producer, downstream in phases:
        require(
            [doc[phase]["nodes"][p]["status"] for p in paths] == [producer, downstream],
            "phase mismatch",
        )
    for i, path in enumerate(paths):
        attempt = doc["converged"]["nodes"][path]["attempt_id"]
        require(
            attempt
            and all(
                doc[phase]["nodes"][path]["attempt_id"] == attempt
                for phase, *_ in phases[i:]
            ),
            "attempt mismatch",
        )
    require(
        checks["process_peak_lower"] == checks["process_peak_upper"] == 1
        and doc["expired_page"]["code"] == "snapshot_expired"
        and doc["lease_polls"]
        and doc["reconnected"]["nodes"] == doc["converged"]["nodes"]
        and doc["rebuilt"]["paths"] == ["/session", "/session/replacement"],
        "missing lease or replacement boundary",
    )
    return len(doc["lease_polls"])


def check_snapshot(directory, checks):
    frozen = read(directory / "frozen-snapshot.json")
    current = read(directory / "after-freeze.json")
    stream = read(directory / "cli-stream.json")
    cancelled = read(directory / "cancelled-read.json")
    failures = read(directory / "continuation-failures.json")
    before, after = frozen["nodes_by_path"], current["nodes_by_path"]
    label = "/frozen/worker"
    require(
        len(before) == len(after) == 303
        and before.keys() == after.keys()
        and frozen["completion"]["state_version"] == checks["fixed_state_version"]
        and current["completion"]["state_version"] == checks["later_state_version"]
        and frozen["completion"]["session_id"] == current["completion"]["session_id"]
        and before[label]["summary"]["status"] == "active"
        and after[label]["summary"]["status"] == "complete",
        "inconsistent full export",
    )
    values = before["/frozen/bulk/item0299"]["groups"]["parameters"]["user"]
    [wide] = [item["value"] for item in values if item["name"] == "WIDE"]
    require(
        sha256(wide.encode()).hexdigest() == checks["wide_field_sha256"]
        and len(stream) == 304
        and stream[-1]["complete"]["total_nodes"] == 303
        and [item["node"]["path"] for item in stream[:-1]] == list(before)
        and cancelled["cancelled"]["cancelled"] is True
        and cancelled["complete"] is False
        and failures["assembled_complete"] is False
        and failures["cancelled_page"]["code"]
        == failures["cancelled_chunk"]["code"]
        == "snapshot_expired",
        "incomplete stream or cancellation proof",
    )
    require(
        checks["full_nodes"] == 303
        and checks["wide_field_bytes"] == 90011
        and checks["wide_field_sha256"]
        == sha256(b"SCN07_WIDE_" + b"x" * 90000).hexdigest()
        and checks["fixed_state_version"] < checks["later_state_version"]
        and all(
            checks[name] is True
            for name in (
                "cancelled_without_completion",
                "page_continuation_failure",
                "chunk_continuation_failure",
                "native_stream_completion",
                "detail_budget_rejected",
            )
        )
        and read(directory / "budget-rejection.json")["exit_code"] == 3,
        "bad frozen snapshot evidence",
    )


def export(sessions, snapshots, wire, stream):
    builds = read(wire / "builds.json")
    require(
        builds["old"]["api"] == 8
        and builds["old"]["native"] == CONFIG["baseline"]["native"]
        and monitor_pair(builds["new"]),
        "wrong service pair",
    )
    for root in (sessions, snapshots, wire):
        require(read(root / "builds.json") == builds, "mixed candidate")
        require(
            {p.name for p in root.iterdir() if p.is_dir()} == set(CELLS), "wrong matrix"
        )
    outputs = []
    for cell in CELLS.values():
        session, a = result(sessions, cell, "QRY-002")
        snapshot, b = result(snapshots, cell, "QRY-003")
        directory, c = result(wire, cell, "WIRE")
        polls = check_session(session, a)
        check_snapshot(snapshot, b)
        original = Cell("old", "old", cell.language, cell.transport)
        baseline, _ = result(wire, original, "WIRE")
        ref, original_output = comparison(baseline)
        candidate, current_output = comparison(directory)
        compare(ref, candidate)
        require(current_output == original_output, "v1 command drift")
        installed = strict_result(cell, directory, c)
        children = sum(a["child_successes"].values()) + sum(
            b["child_successes"].values()
        )
        require(
            a["jobs"] == 2 and b["jobs"] == 1 and children == 5, "incomplete callbacks"
        )
        outputs.append(
            dict(
                server=cell.server,
                client=cell.client,
                language=cell.language,
                transport=cell.transport,
                lease_polls=polls,
                full_nodes=b["full_nodes"],
                wide_bytes=b["wide_field_bytes"],
                jobs=3,
                child_successes=children,
                show_exit=0,
                sync_exit=0,
                missing_exit=3,
                denied_exit=1,
                mode=c["mode"],
                verified_views=installed,
                tui=c["tui"] or "-",
                closed_services=3,
            )
        )
    writer = csv.DictWriter(stream, fieldnames=outputs[0], lineterminator="\n")
    writer.writeheader()
    writer.writerows(outputs)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("sessions", "snapshots", "wire", "output"):
        parser.add_argument("--" + name, type=Path, required=True)
    args = parser.parse_args()
    with args.output.open("x") as stream:
        export(args.sessions, args.snapshots, args.wire, stream)


if __name__ == "__main__":
    main()
