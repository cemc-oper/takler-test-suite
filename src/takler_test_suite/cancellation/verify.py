"""Recompute the CLI, process, receipt and reservation checks without any RPCs."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
from uuid import UUID

from ..harness.runtime import RunError, require
from ..recovery.inputs import A, OTHER
from ..recovery.receipts import digest
from .matrix import GROUPS
from .observation import CHECKS
from .scenario import MATRIX, lines, read

OUTCOMES = {
    "C01": "refused",
    "C02": "not_started",
    "C03-before": "terminate",
    "C03-after": "terminate",
    "C03-failed": "not_started",
    "C04": "terminate",
    "C05": "terminate",
    "C06": "terminate",
    "C07": "rejected",
    "C08-lost": "terminate",
    "C08-timeout": "terminate",
    "C08-unknown": "unknown",
    "C09": "terminate",
    "C10": "complete",
    "C11-complete": "complete",
    "C11-abort": "abort",
    "C11-conflict": "conflict",
    "C12-stale": "refused",
    "C12-reused": "refused",
    "C12-wrapper": "refused",
}


def select(rows, kind):
    return [r for r in rows if r["kind"] == kind]


def one(items, label):
    items = list(items)
    require(len(items) == 1, "Expected one " + label)
    return items[0]


def receipts(root):
    data = read(root / "journal")
    require(
        data["scope"] == root.parent.name + "/" + root.name
        and data["source"] == "local"
        and data["submitter"] == "local"
        and data["first"] == 1
        and data["pages"][-1]["last"],
        "Wrong scope",
    )
    require(
        data["revision"]
        == digest(
            {
                k: v
                for k, v in data.items()
                if k not in ("revision", "observed_ns", "utc_ns")
            }
        ),
        "Changed journal",
    )
    rows = [row for page in data["pages"] for row in page["rows"]]
    require(
        [row["seq"] for row in rows] == list(range(1, data["through"] + 1)),
        "Missing submission event",
    )
    return rows


def binding(scope, identity, birth):
    return digest(
        [
            "controlled-v1",
            scope,
            "local",
            identity["path"],
            identity["generation"],
            identity["attempt"],
            identity["ticket"],
            birth["job"],
            birth["unit"],
        ]
    )


def unique_request(server, observations, expected, operation, attempt, key, actual):
    calls = select(server, "call")
    sent = select(server, "sent")
    received = select(observations, "received")
    require(
        len(calls) == len(sent) == len(received) == len(actual) == expected,
        "Wrong external call count",
    )
    if not expected:
        return
    expected_doc = dict(version=1, operation=operation, binding=key)
    require(
        actual == [expected_doc]
        and all(row["operation"] == operation for row in calls + sent + received)
        and calls[0]["attempt"] == attempt
        and calls[0]["binding"] == received[0]["binding"] == key,
        "Foreign execution received a cancellation",
    )
    require(
        any(
            r["phase"] == "unknown" and r["boot_ns"] <= calls[0]["boot_ns"]
            for r in select(server, "persisted")
        ),
        "Unrecorded call",
    )


def tokens(commits, attempt, terminal, earliest, rival):
    changes = []
    first_release = None
    for row in commits:
        require(
            row["value"] == len(row["holders"]) <= 1,
            "Overbooked or invalid reservation",
        )
        held = row["holders"]
        if not changes or held != changes[-1]:
            changes.append(held)
        if row["attempt"]:
            require(row["attempt"] == attempt, "Unexpected new attempt")
            if row["status"] in ("active", "submitted"):
                require(
                    held == [A] and not row["competitor"] and first_release is None,
                    "Lost reservation while still in flight",
                )
            else:
                require(
                    row["status"] == terminal
                    and row["boot_ns"] >= earliest
                    and A not in held,
                    "Unverified terminal or early release",
                )
                first_release = first_release or row["boot_ns"]
        if row["competitor"]:
            require(
                first_release and row["competitor"] == rival,
                "Competitor preceded settlement",
            )
            if row["rival"] in ("active", "submitted"):
                require(held == [OTHER], "Competitor launched without reservation")
    expected = (
        [[], [A], [], [OTHER], []]
        if rival
        else [[], [A]]
        if terminal == "active"
        else [[]]
    )
    require(changes == expected, "Unexpected reservation transitions")
    return first_release, changes


def verify_job(root, identity, outcome, rows, *, retry=False):
    name = root.name
    job = root / identity["ticket"]
    require(
        all(all(row[k] == v for k, v in identity.items()) for row in rows),
        "Different submission identity",
    )
    if name in ("C01", "C02", "C03-failed"):
        expected = ["intent", "not_started"] if name == "C03-failed" else []
        require(
            [r["event"] for r in rows] == expected and not job.exists(),
            "Unexpected job",
        )
        return "", 0, [], False
    birth = read(job / "kernel-birth.json")
    require(
        read(job / "birth") == dict(pid=int(birth["job"]), attempt=identity["attempt"]),
        "Wrong process birth",
    )
    expected = ["intent", "accepted", "started"]
    final = (
        "terminated"
        if outcome == "terminate"
        else "failed"
        if outcome == "abort"
        else "completed"
    )
    if outcome != "unknown":
        expected.append(final)
    require(
        [r["event"] for r in rows] == expected
        and all(
            r["job"] == birth["job"] and r["unit"] == birth["unit"] for r in rows[1:]
        ),
        "Missing or contradictory acceptance",
    )
    reports = lines(job / "reports.jsonl")
    expected_reports = [] if name[:3] in ("C03", "C04", "C05") else ["init"]
    if retry or name[:3] in ("C07", "C10", "C11", "C12"):
        expected_reports.append(
            "abort" if name in ("C11-abort", "C11-conflict") else "complete"
        )
    require(
        [r["name"] for r in reports] == expected_reports
        and all(
            r["exit"] == 0 and r["accepted"] and r["attempt"] == identity["attempt"]
            for r in reports
        ),
        "Missing synchronous S4 report",
    )
    reaped = read(job / "reaped.json")
    returned = 0
    product = job / "product"
    if outcome == "unknown":
        require(
            reaped["returncode"] == -9
            and not (job / "kernel-exit.json").exists()
            and not product.exists(),
            "Cleanup counted as cancellation",
        )
    else:
        end = read(job / "kernel-exit.json")
        returned = end["exit"]["boot_ns"]
        code = {"terminated": -15, "failed": 7, "completed": 0}[final]
        require(
            end["unit"] == birth["unit"]
            and end["code"] == reaped["returncode"] == code
            and rows[-1]["proof"] == digest(end)
            and birth["start"]["boot_ns"] < returned <= reaped["at"]["boot_ns"]
            and all(r["before"] <= r["boot_ns"] <= returned for r in reports),
            "Unverified exit or late acknowledgement",
        )
        require(
            end["product"] == product.exists() == (code == 0)
            and (
                not product.exists()
                or product.read_text() == identity["attempt"] + "\n"
            ),
            "Product mismatch",
        )
    if name == "C06":
        child = read(job / "child-birth.json")
        exited = read(job / "child-exit.json")
        require(
            child["pid"] == exited["pid"]
            and str(child["group"]) == birth["job"]
            and child["born"]["boot_ns"] < exited["exit"]["boot_ns"] <= returned,
            "Descendant exit unverified",
        )
    key = binding(root.parent.name + "/" + name, identity, birth)
    return key, returned, reports, product.exists()


def ledger(root, server, target, required):
    persisted = select(server, "persisted")
    file = root / "state.check.ops"
    if not required:
        require(
            not persisted and not file.exists(), "Refused request created an operation"
        )
        return ""
    op = target["operation"]
    records = read(file)["operations"]
    require(
        list(records) == [op]
        and sha256(file.read_bytes()).hexdigest()
        == (root / "state.check.ops.pending").read_text()
        and digest(records)
        == one((root / "executor").glob("*.cancellations"), "anchor").read_text(),
        "Torn record",
    )
    value = records[op]
    require(
        value["attempt"] == target["identity"]["attempt"]
        and value["generation"] == target["identity"]["generation"]
        and value["path"] == A
        and value["session"] == target["instance"]
        and persisted[0]["phase"] == "registered"
        and all(
            r["operation"] == op and r["revision"] == value["revision"]
            for r in persisted
        )
        and value["phase"] == persisted[-1]["phase"],
        "Changed operation",
    )
    return value["revision"]


def check_reply(doc, reply, verdict):
    require(reply == dict(doc, verdict=verdict), "Wrong reply")


def detects(reason, fn, *args):
    try:
        fn(*args)
    except RunError as exc:
        require(str(exc) == reason, f"Wrong failure for {reason}")
    else:
        require(False, f"Verifier missed {reason}")
    return reason


def negative_controls(root, server, seen, doc, commits, earliest, rival):
    # Mutate independent copies of C06 observations only, never the real queue.
    call = one(select(server, "call"), "delivery")
    duplicate = detects(
        "Wrong external call count",
        unique_request,
        server + [call],
        seen,
        1,
        doc["operation"],
        call["attempt"],
        doc["binding"],
        [doc],
    )
    original = read(root / "executor" / (doc["binding"] + ".reply"))
    wrong = detects(
        "Wrong reply", check_reply, doc, dict(original, binding="0" * 64), "accepted"
    )
    early = [
        dict(r, boot_ns=earliest - 1) if r["status"] == "aborted" else r
        for r in commits
    ]
    release = detects(
        "Unverified terminal or early release",
        tokens,
        early,
        call["attempt"],
        "aborted",
        earliest,
        rival,
    )
    return [duplicate, wrong, release]


def cli_example(root, operation):
    replies = [
        row
        for row in select(lines(root.parent / "events.jsonl"), "recovery")
        if row["reply"].get("operation") == operation
        and row["operation"] in ("cancel", "operation")
    ]
    require(
        replies
        and replies[0]["operation"] == "cancel"
        and all(r["exit"] == 0 and not r["reply"]["flag"] for r in replies),
        "Unsuccessful CLI response",
    )
    start = replies[0]["reply"]
    accepted = next(
        (r["reply"] for r in replies if r["reply"]["phase"] == "accepted"), None
    )
    final = replies[-1]["reply"]
    require(
        start["state"] == "active"
        and not start["verified"]
        and accepted
        and accepted["state"] == "active"
        and not accepted["verified"]
        and final["backend"] == "terminated"
        and final["verified"]
        and final["state"] == "aborted"
        and start["session"] == accepted["session"] == final["session"],
        "CLI did not distinguish request, acceptance and termination",
    )
    return dict(exit=0, request=start, accepted=accepted, terminal=final)


def verify(root):
    name = root.name
    outcome = OUTCOMES[name]
    server = lines(root / "server.jsonl")
    seen = lines(root / "observations.jsonl")
    target = one(select(seen, "target"), "target")
    identity = target["identity"]
    attempt = identity["attempt"]
    operation = target["operation"]
    calls = int(name[:3] not in ("C01", "C02", "C10", "C12") and name != "C03-failed")
    revision = ledger(root, server, target, calls or outcome == "not_started")
    key, exit_ns, reports, product = verify_job(root, identity, outcome, receipts(root))
    folder = root / "executor"
    requests = [read(p) for p in folder.glob("*.request")]
    unique_request(server, seen, calls, operation, attempt, key, requests)
    if calls:
        doc = requests[0]
        reply = folder / (key + ".reply")
        if name in ("C08-lost", "C08-unknown"):
            require(not reply.exists(), "Expected no reply")
        else:
            check_reply(doc, read(reply), "rejected" if name == "C07" else "accepted")
        for suffix in ("signal", "delivered"):
            files = list(folder.glob("*." + suffix))
            require(
                [read(f) for f in files] == ([doc] if outcome == "terminate" else []),
                "Signal mismatch",
            )
    pending = outcome in ("unknown", "conflict")
    starts = [read(f) for f in root.glob("*/launch")]
    submit = [r for r in starts if r["path"] == A]
    rival = [r for r in starts if r["path"] == OTHER]
    require(
        len(submit) == int(name not in ("C01", "C02", "C03-failed"))
        and all(r["attempt"] == attempt for r in submit)
        and len(rival) == int(not pending and name != "C01"),
        "Repeated or missing launch",
    )
    callbacks = [r for r in select(server, "command_exit") if r["path"] == A]
    require(
        len(callbacks) == int(name != "C01")
        and all(
            r["attempt"] == attempt
            and r["released"]
            and r["successful"] == bool(submit)
            for r in callbacks
        ),
        "Incorrect submission callback",
    )
    if name == "C02":
        waiting = read(root / "waiting")
        require(
            waiting["running"]
            == read(root / "full")["size"]
            == read(root / "drained")["count"]
            == 16
            and waiting["pending"] == 17
            and callbacks[0]["cancelled"]
            and not callbacks[0]["started"]
            and not select(server, "creation"),
            "Unproven withdrawal",
        )
    if name.startswith("C03"):
        before = one(select(server, "creation"), "creation")["boot_ns"]
        intent = select(server, "persisted")[0]["boot_ns"]
        require(before < intent < callbacks[0]["boot_ns"], "Outside creation window")
        if name == "C03-failed":
            require(
                not select(server, "created") and (root / "no_process").exists(),
                "Unexpected creation",
            )
        else:
            require(
                (one(select(server, "created"), "creation result")["boot_ns"] < intent)
                == (name == "C03-after"),
                "Wrong process ordering",
            )
    if name == "C04":
        require(
            read(root / "marked")["unknown"]
            and any(
                r["result"]["backend"] == "not_sent" for r in select(seen, "lookup")
            ),
            "Missing uncertain submission",
        )
    if name == "C08-timeout":
        require(
            one(select(seen, "timeout"), "timeout")["code"] == 4,
            "Missing client timeout",
        )
    if name == "C09":
        require(
            tuple(r["check"] for r in select(seen, "read_only")) == CHECKS
            and all(
                r["boot_ns"] < select(server, "call")[0]["boot_ns"]
                for r in select(seen, "read_only")
            ),
            "Missing read-only probes",
        )
        views = {row["label"]: row for row in select(seen, "view")}
        for check in CHECKS:
            before, after = [views[check + suffix] for suffix in ("-start", "-end")]
            require(
                all(
                    before[k] == after[k]
                    for k in (
                        "job",
                        "attempt",
                        "holders",
                        "value",
                        "competitor",
                        "status",
                    )
                )
                and before["attempt"] == attempt
                and before["holders"] == [A]
                and before["status"] == "active"
                and not before["competitor"],
                "Observer changed job or limit",
            )
        results = [r["result"] for r in select(seen, "cancel")]
        require(
            len(results) == 4
            and results[1]["phase"] == "accepted"
            and results[0]["operation"] == results[1]["operation"] == operation
            and results[2]["code"] == "operation_conflict"
            and results[3]["code"] == "already_pending",
            "Missing duplicate or conflict",
        )
    if name == "C12-reused":
        reused = read(root / "reused")["pages"][0]["rows"][-1]
        live = receipts(root)[-1]
        require(
            reused["job"] == live["job"]
            and reused["unit"].rsplit(":", 1)[0] == live["unit"].rsplit(":", 1)[0]
            and reused["unit"] != live["unit"],
            "Missing changed PID witness",
        )
    sealed = outcome in ("terminate", "abort", "not_started") or name == "C11-complete"
    decisions = select(server, "persisted")
    require(
        sum(r["phase"] == "settled" for r in decisions) == int(sealed),
        "Unexpected settlement count",
    )
    earliest = 0
    if sealed:
        proof = one((r for r in decisions if r["phase"] == "pending"), "proof")
        earliest = proof["boot_ns"]
        require(
            earliest >= exit_ns and proof["action"] == outcome and proof["proof"],
            "Settlement before proof",
        )
        require(
            any(
                r["result"].get("snapshot") == decisions[-1]["snapshot"]
                and r["result"]["verified"]
                for r in select(seen, "lookup")
            ),
            "No verified reply",
        )
    elif rival:
        earliest = reports[-1]["before"]
    terminal = (
        "active"
        if pending
        else "queued"
        if name == "C01"
        else "aborted"
        if outcome in ("terminate", "abort", "not_started")
        else "complete"
    )
    other = rival[0]["attempt"] if rival else None
    first, changes = tokens(
        select(server, "commit"), attempt, terminal, earliest, other
    )
    if rival:
        require(
            first
            and first <= rival[0]["boot_ns"]
            and read(root / other / "product")["attempt"] == other
            and read(root / other / "returned")["attempt"] == other,
            "Competitor timing or product mismatch",
        )
    state = read(root / "state.check")["runtime"]["nodes"]
    require(
        state[A]["attempt_id"] == (None if name == "C01" else attempt)
        and state[A]["state"]["status"]
        == {"queued": 3, "aborted": 6, "complete": 2, "active": 5}[terminal]
        and state[OTHER]["attempt_id"] == other
        and state["/source"]["limit_usage"]["work"]
        == dict(value=int(pending), node_paths=[A] if pending else []),
        "Wrong durable result",
    )
    controls = []
    example = None
    if name == "C06":
        controls = negative_controls(
            root, server, seen, requests[0], select(server, "commit"), earliest, other
        )
        example = cli_example(root, operation)
    return dict(
        name=name,
        outcome=outcome,
        controls=controls,
        example=example,
        generation=identity["generation"],
        ticket=identity["ticket"],
        acceptance=read(root / identity["ticket"] / "kernel-birth.json")["start"][
            "boot_ns"
        ]
        if submit
        else None,
        child_exit_ns=read(root / identity["ticket"] / "child-exit.json")["exit"][
            "boot_ns"
        ]
        if name == "C06"
        else None,
        attempt=attempt,
        operation=operation,
        revision=revision,
        calls=calls,
        job_exit_ns=exit_ns,
        child_reports=len(reports),
        product=product,
        release_ns=first,
        competitor_ns=rival[0]["boot_ns"] if rival else None,
        command_ns=callbacks[0]["boot_ns"] if callbacks else None,
        transitions=changes,
    )


def paired(dirs):
    clients = set()
    ids = set()
    result = []
    for directory in dirs:
        report = read(directory / "report.json")
        plan = read(directory / "cancel-plan.json")
        matrix = read(directory / "matrix.json")
        require(
            report["case_id"] == "EXE-005"
            and report["result"] == "passed"
            and report["run_id"] == directory.name
            and matrix == report["checks"]["branches"]
            and list(matrix) == plan["branches"] == list(OUTCOMES)
            and plan["selection"] == "all"
            and plan["sha256"] == sha256(MATRIX.read_bytes()).hexdigest()
            and len(report["cleanup_history"]) == len(matrix) + 1
            and all(r["cleanup_verified"] for r in report["cleanup_history"]),
            "Incomplete EXE-005 batch",
        )
        clients.add((report["client"], report["transport"]))
        for name, branch in matrix.items():
            row = verify(directory / name)
            ident = one(
                select(lines(directory / name / "observations.jsonl"), "branch"),
                "branch",
            )["id"]
            require(
                str(UUID(ident)) == branch["id"]
                and ident not in ids
                and row["outcome"] == branch["outcome"],
                "Different branch",
            )
            ids.add(ident)
            result.append(
                dict(
                    run=directory.name,
                    branch=ident,
                    client=report["client"],
                    transport=report["transport"],
                    **row,
                )
            )
    require(
        clients == {("python", "grpc"), ("go", "http")}
        and set(GROUPS) == {name[:3] for name in OUTCOMES}
        and len(result) == 2 * len(OUTCOMES),
        "Missing client or row",
    )
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("runs", type=Path, nargs=2)
    print(json.dumps(paired(parser.parse_args().runs), indent=2))
