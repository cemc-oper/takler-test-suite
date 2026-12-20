"""Rebuild RCV-006 interruptions independently from durable and process evidence."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
from uuid import UUID

from ..harness.runtime import require
from ..recovery.inputs import A, OTHER
from ..recovery.receipts import digest
from .scenario import MATRIX, lines, read
from .verify import one, receipts, select, unique_request, verify_job

# The expected durable phase and the number of real requests *at* the cut.
CUTS = {
    "registered": ("registered", 0),
    "unknown": ("unknown", 0),
    "sent": ("unknown", 1),
    "accepted": ("accepted", 1),
    "pending": ("pending", 1),
    "published": ("pending", 1),
    "settled": ("settled", 1),
}
FAULTS = {
    "missing": "record_incomplete",
    "erased": "cancel_record_mismatch",
    "corrupt": "cancel_record_mismatch",
    "rollback": "history_rollback",
}
ROWS = {
    "C13": ["registered", "unknown", "sent"],
    "C14": ["accepted", *FAULTS],
    "C15": ["pending", "published", "settled"],
    "C16": ["retry"],
}
EXPECTED = [
    f"{key}-{phase}-{source}"
    for key, variants in ROWS.items()
    for phase in variants
    for source in ("primary", "backup")
]


def checksum(path):
    return sha256(path.read_bytes()).hexdigest()


def snapshot(path, status, attempt, other=None):
    data = read(path)
    nodes = data["runtime"]["nodes"]
    task = nodes[A]
    live = status == 5
    require(
        task["state"]["status"] == status
        and task["attempt_id"] == attempt
        and task["try_no"] == int(bool(attempt))
        and nodes[OTHER]["attempt_id"] == other
        and nodes[OTHER]["state"]["status"] == (2 if other else 3)
        and set(data["secrets"]["job_passwords"]) == ({A} if live else set())
        and nodes["/source"]["limit_usage"]["work"]
        == {"value": int(live), "node_paths": [A] if live else []},
        "Inconsistent checkpoint identity or ownership",
    )
    if status == 3:
        require(
            not task["state"]["suspended"] and not nodes[OTHER]["state"]["suspended"],
            "Suspension masked the older file's launch risk",
        )
    return task


def sequence(commits, first, second, rival, proof, released, *, backup, blocked):
    holders = []
    previous = None
    first_terminal = None
    for row in commits:
        now = row["holders"]
        require(row["value"] == len(now) <= 1, "Overbooked limit")
        if not holders or now != holders[-1]:
            holders.append(now)
        if row["attempt"]:
            require(row["attempt"] in (first, second), "New attempt without retry")
            if row["status"] in ("submitted", "active"):
                require(now == [A] and not row["competitor"], "Premature release")
            else:
                require(
                    A not in now and row["status"] in ("complete", "aborted"),
                    "Lost terminal state",
                )
        if row["attempt"] != second or not second:
            if row["status"] in ("aborted", "complete"):
                require(proof and row["boot_ns"] >= proof, "Terminal before proof")
                first_terminal = first_terminal or row["boot_ns"]
        if previous and previous["holders"] == [A] and A not in now:
            if row["status"] == "queued":
                require(
                    backup and previous["pid"] != row["pid"] and not row["attempt"],
                    "Unexplained rollback",
                )
            else:
                require(row["status"] in ("complete", "aborted"), "Unexplained release")
        if row["competitor"]:
            require(
                row["competitor"] == rival
                and released
                and row["boot_ns"] >= released
                and first_terminal
                and row["status"] in ("complete", "aborted")
                and now == ([OTHER] if row["rival"] in ("submitted", "active") else []),
                "Premature or unbound competitor",
            )
        previous = row
    expected = [[], [A]]
    if backup or not blocked:
        expected.append([])
    if second:
        expected.extend([[A], []])
    if rival:
        expected.extend([[OTHER], []])
    require(holders == expected, "Unexpected reservation changes")
    return first_terminal, holders


def record(root, variant, target, op, phase):
    interrupted = read(root / "interrupted.ops")["operations"]
    require(list(interrupted) == [op], "Extra intent")
    original = interrupted[op]
    require(
        original["phase"] == phase
        and original["kind"] == "cancel"
        and original["session"] == target["instance"]
        and all(
            original[k] == target["identity"][k]
            for k in ("path", "generation", "attempt")
        ),
        "Wrong durable cancellation",
    )
    file = root / "state.check.ops"
    marker = root / "state.check.ops.pending"
    anchor = one((root / "executor").glob("*.cancellations"), "anchor").read_text()
    if variant in ("erased", "missing"):
        require(
            not file.exists()
            and marker.exists() == (variant == "missing")
            and digest(interrupted) == anchor,
            "Missing record recreated",
        )
    else:
        ops = read(file)["operations"]
        cancellations = {k: v for k, v in ops.items() if v["kind"] == "cancel"}
        require(
            list(cancellations) == [op]
            and cancellations[op]["phase"]
            == ("accepted" if variant in FAULTS else "settled")
            and all(
                ops[op][k] == original[k]
                for k in (
                    "attempt",
                    "owner",
                    "revision",
                    "request",
                    "session",
                    "generation",
                )
            )
            and checksum(file) == marker.read_text()
            and anchor == ("0" * 64 if variant == "corrupt" else digest(cancellations)),
            "Changed, duplicated or torn cancellation",
        )
    return original


def verify(root):
    _, variant, source = root.name.split("-")
    blocked = variant in FAULTS
    retry = variant == "retry"
    cut = "settled" if retry else "accepted" if blocked else variant
    phase, calls = CUTS[cut]
    early = cut in ("registered", "unknown", "sent", "accepted")
    seen = lines(root / "observations.jsonl")
    server = lines(root / "server.jsonl")
    rows = receipts(root)
    targets = select(seen, "target")
    require(
        len(targets) == 1 + retry
        and len(rows) == (3 if blocked else 8 if retry else 4),
        "Unexpected submission count",
    )
    target = targets[0]
    op = target["operation"]
    first = target["identity"]["attempt"]
    second = targets[1]["identity"]["attempt"] if retry else None
    interrupted = one(select(server, "interrupted"), "interruption")
    killed = select(seen, "killed")
    lost = one(select(seen, "reply_lost"), "lost reply")
    restored = select(seen, "restarted")
    require(
        len(killed) == len(restored) == 1 + retry
        and killed[0]["boundary"] == interrupted["phase"] == cut
        and interrupted["pid"] == killed[0]["pid"]
        and killed[0]["alive"] == early
        and lost["code"] == 4
        and lost["operation"] == interrupted["operation"] == op
        and interrupted["boot_ns"]
        < killed[0]["boot_ns"]
        <= lost["boot_ns"]
        < restored[0]["boot_ns"]
        and len({r["session"] for r in restored} | {target["instance"]}) == 2 + retry,
        "Wrong service interruption or session",
    )
    version = root / ("queued.check" if source == "backup" else "interrupted.check")
    selected = restored[0]["selected"]
    require(
        selected["source"] == source and selected["sha256"] == checksum(version),
        "Wrong recovery source",
    )
    snapshot(root / "queued.check", 3, None)
    active = snapshot(root / "active.check", 5, first)
    published = cut in ("published", "settled")
    snapshot(root / "interrupted.check", 6 if published else 5, first)
    require(
        (checksum(root / "interrupted.check") == checksum(root / "active.check"))
        != published,
        "Wrong publication cut",
    )
    saved = record(root, variant, target, op, phase)
    key, exit_ns, reports, product = verify_job(
        root,
        target["identity"],
        "unknown" if blocked else "terminate" if calls else "complete",
        rows[:4],
    )
    require(rows[1]["job"] == active["task_id"], "Wrong active job")
    requests = [read(p) for p in (root / "executor").glob("*.request")]
    unique_request(server, seen, calls, op, first, key, requests)
    require(
        all(r["boot_ns"] <= interrupted["boot_ns"] for r in select(server, "sent")),
        "Delivery replayed",
    )
    for suffix in ("signal", "delivered"):
        require(
            [read(p) for p in (root / "executor").glob("*." + suffix)]
            == ([] if blocked else requests),
            "Wrong termination effect",
        )
    require(
        [read(p) for p in (root / "executor").glob("*.reply")]
        == [dict(r, verdict="accepted") for r in requests],
        "Unexpected callback",
    )
    events = select(server, "persisted")
    require(
        all(r["operation"] == op and r["revision"] == saved["revision"] for r in events)
        and [r["phase"] for r in events if r["boot_ns"] <= interrupted["boot_ns"]][-1]
        == phase
        and sum(r["phase"] == "registered" for r in events) == 1,
        "Changed operation at the cut",
    )
    starts = [read(p) for p in root.glob("*/launch")]
    rivals = [r for r in starts if r["path"] == OTHER]
    require(
        len(rivals) == int(not blocked)
        and len(starts) == len(targets) + len(rivals)
        and {r["attempt"] for r in starts if r["path"] == A}
        == {t["identity"]["attempt"] for t in targets}
        and len(select(server, "command_exit")) == len(starts)
        and all(
            r["successful"] and r["released"] for r in select(server, "command_exit")
        ),
        "Extra or missing submission",
    )
    if early:
        require(
            restored[0]["unresolved"]
            and FAULTS.get(variant, "cancel_pending") in restored[0]["issues"]
            and (not exit_ns or restored[0]["boot_ns"] < exit_ns),
            "Pending record lost across restart",
        )
    if blocked:
        require(
            not select(seen, "approved")
            and not select(seen, "resumed")
            and not any(r["phase"] in ("pending", "settled") for r in events),
            "Released with missing, corrupt or rolled back evidence",
        )
        proof = released = rival = None
        outcome = "held"
        snapshot(
            root / "state.check",
            3 if source == "backup" else 5,
            None if source == "backup" else first,
        )
    else:
        pending = one((r for r in events if r["phase"] == "pending"), "verified exit")
        settled = one((r for r in events if r["phase"] == "settled"), "settlement")
        proof = pending["boot_ns"]
        approval = one(select(seen, "approved"), "approval")
        released = approval["boot_ns"]
        outcome = "complete" if retry or not calls else "aborted"
        require(
            exit_ns <= proof < settled["boot_ns"] < released
            and pending["proof"] == rows[3]["proof"]
            and settled["snapshot"]
            and (proof < interrupted["boot_ns"]) == (not early)
            and (settled["boot_ns"] < interrupted["boot_ns"]) == (cut == "settled")
            and all(
                r["result"]["code"] == "stale_session" for r in select(seen, "cancel")
            )
            and any(
                r["result"].get("snapshot") == settled["snapshot"]
                and r["result"]["verified"]
                for r in select(seen, "lookup")
            ),
            "Unverified or repeated settlement",
        )
        if retry:
            _, next_exit, next_reports, _ = verify_job(
                root, targets[1]["identity"], "complete", rows[4:], retry=True
            )
            late = one(select(seen, "late"), "late response")
            newer = snapshot(root / "retry.check", 5, second)
            require(
                first != second
                and newer["task_id"] == rows[5]["job"]
                and [r["command"] for r in select(seen, "stale")]
                == ["complete", "abort"] * 2
                and targets[1]["boot_ns"] < late["boot_ns"] < killed[1]["boot_ns"]
                and killed[1]["alive"]
                and killed[1]["boundary"] == "retry"
                and restored[1]["selected"]["sha256"] == checksum(root / "retry.check")
                and restored[1]["boot_ns"] < next_exit
                and late["attempt"] == first
                and late["operation"] == op,
                "Retry not isolated from original",
            )
            released = one(select(seen, "retry-finished"), "retry completion")[
                "boot_ns"
            ]
            reports += next_reports
        rival = rivals[0]["attempt"]
        require(
            released <= rivals[0]["boot_ns"]
            and read(root / rival / "product")["attempt"] == rival,
            "Early or missing competitor",
        )
        snapshot(
            root / "state.check",
            2 if outcome == "complete" else 6,
            second if retry else first if source == "primary" else None,
            rival,
        )
    terminal, transitions = sequence(
        select(server, "commit"),
        first,
        second,
        rival,
        proof,
        released,
        backup=source == "backup",
        blocked=blocked,
    )
    require(bool(terminal) == (not blocked), "Missing terminal commit")
    return dict(
        name=root.name,
        branch=one(select(seen, "branch"), "branch")["id"],
        outcome=outcome,
        source=source,
        selected=selected["sha256"],
        boundary=cut,
        recorded=phase,
        operation=op,
        revision=saved["revision"],
        attempt=first,
        retry=second,
        calls=calls,
        command_ns=one(
            (r for r in select(server, "command_exit") if r["attempt"] == first),
            "command",
        )["boot_ns"],
        acceptance=read(root / target["identity"]["ticket"] / "kernel-birth.json")[
            "start"
        ]["boot_ns"],
        job_exit_ns=exit_ns or None,
        product=product,
        child_reports=len(reports),
        terminal_ns=terminal,
        competitor_ns=rivals[0]["boot_ns"] if rivals else None,
        transitions=transitions,
        issues=restored[0]["issues"],
        killed=[r["pid"] for r in killed],
    )


def paired(dirs):
    result = []
    identifiers = set()
    clients = set()
    for directory in dirs:
        report = read(directory / "report.json")
        matrix = read(directory / "matrix.json")
        plan = read(directory / "cancel-plan.json")
        events = lines(directory / "events.jsonl")
        history = report["cleanup_history"]
        require(
            report["result"] == "passed"
            and report["run_id"] == directory.name
            and report["case_id"] == "RCV-006"
            and report["checks"]["branches"] == matrix
            and list(matrix) == plan["branches"] == EXPECTED
            and plan["selection"] == "all"
            and plan["sha256"] == checksum(MATRIX)
            and all(
                r["cleanup_verified"] and r["exit_expected"] and r["port_free"]
                for r in history
            ),
            "Partial RCV-006 batch",
        )
        clients.add((report["client"], report["transport"]))
        killed = []
        generations = [1]
        for name, branch in matrix.items():
            row = verify(directory / name)
            key = row["branch"]
            require(
                key not in identifiers
                and str(UUID(key)) == branch["id"]
                and row["outcome"] == branch["outcome"]
                and len(branch["generations"]) == len(row["killed"]) + 1,
                "Mismatched branch",
            )
            generations.extend(branch["generations"])
            identifiers.add(key)
            killed += row["killed"]
            result.append(
                dict(
                    run=directory.name,
                    client=report["client"],
                    transport=report["transport"],
                    **row,
                )
            )
        require(
            generations == list(range(1, len(history) + 1))
            and len(killed) == len(EXPECTED) + 2
            and killed
            == [r["pid"] for r in history if r["returncode"] == -9]
            == [
                r["pid"]
                for r in select(events, "fault_signal")
                if r["signal"] == "SIGKILL"
            ]
            == [r["parent"] for r in select(events, "encoder_exit")]
            and len(select(events, "s4_resume")) == len(killed),
            "Missing hard stop, encoder exit, or old-client refusal",
        )
    require(
        clients == {("python", "grpc"), ("go", "http")}
        and len(result) == 2 * len(EXPECTED),
        "Unpaired RCV-006 runs",
    )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs=2)
    print(json.dumps(paired(parser.parse_args().runs), indent=2))
