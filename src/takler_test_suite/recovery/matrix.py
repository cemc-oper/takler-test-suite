"""Run each RCV-005 row in a new private directory and service lifetime."""

from contextlib import closing, ExitStack
from dataclasses import replace
from hashlib import sha256
import json
import os
from pathlib import Path
from uuid import uuid4

from ..harness.control import batch
from ..harness.jobs import Jobs
from ..harness.online import snapshot
from ..harness.recovery import await_status, checkpoint, recovered, same_runtime, status
from ..harness.runtime import EnvironmentBlocked, require, wait_for
from ..paths import ASSETS
from .inputs import A, B, OTHER, Source, install, matrix
from .local import submit
from .operator import approve, call, inventory, resolve, resume
from .oracle import Expected, compare
from .receipts import Journal, Ticket, digest, publish, read_history

LIVE = ("intent", "accepted", "started")
FINISHED = "/source/finished"
MISSING = {"R04", "R05", "R06", "R13", "R14"}
EXPECTED = {
    "R01": "live",
    "R02": "live",
    "R03": "live",
    "R04": "missing_attempt",
    "R05": "missing_attempt",
    "R06": "missing_definition",
    "R07": "terminal",
    "R08": "live",
    "R09": "unknown_submission",
    "R10": "live",
    "R11": "generation_conflict",
    "R12": "live",
    "R13": "missing_attempt",
    "R14": "missing_attempt",
    "R15": "live",
}


def old_resume(service):
    name = "SCENARIO_S4_" + ("GO" if service.client_kind == "go" else "PY") + "_CLIENT"
    old = Path(os.getenv(name, ""))
    if (
        not old.is_absolute()
        or not os.access(old, os.X_OK)
        or old.samefile(service.client_bin)
    ):
        raise EnvironmentBlocked(f"Set {name} to the frozen S4 client")
    current = service.client_bin
    try:
        service.client_bin = old
        response = resume(service, held=True)
        service.evidence.record(
            "s4_resume", sha256=sha256(old.read_bytes()).hexdigest(), response=response
        )
    finally:
        service.client_bin = current


def entry(view, reason):
    found = [x for x in view["entries"] if x["path"] == A and x["reason"] == reason]
    require(len(found) == 1, f"Expected one {reason} entry for A")
    return found[0]


def child(
    service, raw, command, *args, path=A, attempt=None, secret=None, success=True
):
    binding = json.loads(raw)["secrets"]["job_passwords"][path]
    env = dict(service.env, TAKLER_PASS=secret or binding["password"], TAKLER_NAME=path)
    result = service.client(
        command,
        "--node-path",
        path,
        "--attempt-id",
        attempt or binding["attempt_id"],
        *args,
        env=env,
        allow_failure=True,
    )
    ok = result.returncode == 0 and "received: success" in result.stdout
    rejected = (result.returncode == 3 and result.stderr.startswith("zombie:")) or (
        result.returncode == 1
        and result.stderr.startswith(("attempt_mismatch:", "flow_state:"))
    )
    if not (ok if success else rejected):
        (service.directory / "child-error.log").write_text(
            result.stdout + result.stderr
        )
        require(False, f"Wrong outcome of child {command} (expected success={success})")


def protected(service, label, reference, paths):
    evidence = service.evidence
    count = reference["in_flight_secret_entries"]
    first = snapshot(evidence, service, label + "-first")
    same_runtime(reference, first, paths)
    targets = [p for p in (A, B, OTHER) if p in paths]
    batch(
        evidence,
        service,
        label + "-force",
        "run",
        "--force",
        *targets,
        expected=[(p, "flow_state", "none") for p in targets],
    )
    batch(
        evidence,
        service,
        label + "-requeue",
        "requeue",
        "/source",
        "/other",
        expected=[(p, "flow_state", "none") for p in ("/source", "/other")],
    )
    old_resume(service)
    resume(service, held=True)
    after = snapshot(evidence, service, label + "-blocked")
    same_runtime(reference, after, paths)
    require(
        all(
            first[p]["groups"]["runtime"] == after[p]["groups"]["runtime"]
            for p in paths
        ),
        "Refused command changed task state",
    )
    Jobs.usage(after, "/source", [A] if count else [])
    return after


def proof(job, *terminal):
    return Expected(job.target, LIVE + terminal, job.job, job.unit)


def check_receipts(journal, expected):
    rows = read_history(journal.path, scope=journal.scope, submitter=journal.submitter)
    return compare(expected, rows)


def finished(seed, journal, stack):
    task = seed.finished
    task.run()
    target = Ticket(FINISHED, task.definition_generation, task.attempt_id)
    job = stack.enter_context(submit(journal, target))
    task.init(job.job)
    job.finish("complete")
    task.complete()
    return proof(job, "completed")


def prepare_files(service, row, root, jobs, stack, journal):
    key = row["id"]
    completed = key == "R01"
    expected = []
    with closing(
        Source(root, service.grpc_port, jobs=jobs, finished=completed)
    ) as seed:
        if completed:
            expected.append(finished(seed, journal, stack))
        if key == "R06":
            earlier = root / "earlier"
            earlier.mkdir(mode=0o700)
            with closing(Source(earlier, service.grpc_port, include_a=False)) as prior:
                early = prior.save()
        else:
            early = seed.save()
        target = seed.begin()
        job = None
        if key == "R09":
            journal.append(target, "intent", proof=target.ticket)
            expected.append(Expected(target, ("intent",)))
        else:
            receipt = (
                replace(target, generation=str(uuid4())) if key == "R11" else target
            )
            job = stack.enter_context(submit(journal, receipt))
        if key in ("R05", "R08", "R09"):
            seed.a.mark_submission_unknown("controlled lost reply")
        elif key not in MISSING:
            seed.a.init(job.job)
        current = seed.save()
        if key == "R07":
            job.finish("complete")
            seed.a.complete()
            require(seed.limit.value == 0, "Lost terminal did not release source token")
            expected.append(proof(job, "completed"))
        elif job:
            expected.append(proof(job))
        journal.snapshot(fenced=True)
        check_receipts(journal, expected)
        service.checkpoint = install(root / "restore", row["source"], current, early)
        return target, job, early if key in MISSING else current, expected


def verify_restart(service, key, raw, backup):
    evidence = service.evidence
    source = "backup" if key in ("R02", "R03", "R05", "R06", "R14") else "primary"
    paths = {B: "queued", OTHER: "queued"}
    if key != "R06":
        paths[A] = (
            "queued"
            if key in MISSING
            else "submitted"
            if key in ("R08", "R09")
            else "active"
        )
    if key == "R01":
        paths[FINISHED] = "complete"
    file = backup if source == "backup" else service.checkpoint
    data, reference = checkpoint(evidence, file, key, paths)
    require(data == raw, "Selected input overwritten")
    recovered(
        evidence, service, reference, source=source, in_flight=int(key not in MISSING)
    )
    view = inventory(service)
    reason = (
        "primary_absent"
        if key == "R02"
        else "primary_invalid"
        if source == "backup"
        else "primary"
    )
    require(
        view["selected"]["sha256"] == reference["sha256"]
        and view["selected"]["source"] == source
        and view["selected"]["reason"] == reason,
        "Wrong source bytes or fallback",
    )
    entry(view, EXPECTED[key])
    require(
        bool(view["unresolved"]) == (EXPECTED[key] != "live"),
        "Wrong initial held count",
    )
    if key == "R01":
        require(
            any(
                x["path"] == FINISHED and x["reason"] == "settled"
                for x in view["entries"]
            ),
            "Missing completed job",
        )
    return view, reference, paths


def fault(service, key, raw, backup):
    evidence = service.evidence
    expected = {"recovery"}
    if key == "R13":
        service.client("server-halt")
        expected.add("manual")
    await_status(
        evidence,
        service,
        key + "-failed",
        lambda s: "checkpoint_failure" in s["halt_causes"],
    )
    held = resume(service, held=True)
    require(
        set(held["halt_causes"]) == expected | {"checkpoint_failure"},
        "Save failure or manual pause disappeared",
    )
    require(
        (backup if key == "R03" else service.checkpoint).read_bytes() == raw,
        "Last usable file lost",
    )
    service.checkpoint.parent.chmod(0o700)
    repaired = await_status(
        evidence,
        service,
        key + "-repaired",
        lambda s: "checkpoint_failure" not in s["halt_causes"],
    )
    require(
        set(repaired["halt_causes"]) == expected
        and repaired["status"] == "halted"
        and backup.read_bytes() == raw,
        "Repair released work or lost previous good file",
    )
    resume(service, held=True)


def settle(service, journal, reason):
    view = inventory(service)
    current = entry(view, reason)
    result = resolve(service, view, current)
    args = dict(
        operation=result["operation"],
        session=view["session"],
        revision=view["revision"],
        item=current["item"],
        proof=current["evidence"],
        action=current["action"],
    )
    require(
        call(service, "resolve", **args) == result, "Resolution replay changed result"
    )
    require(
        call(service, "resolve", expected=14, **dict(args, proof="a" * 64))["code"]
        == "operation_conflict",
        "Repeated operation accepted different evidence",
    )
    require(not inventory(service)["unresolved"], "Settled identity still held")
    require(journal.path.is_file(), "Lost independent history")


def check_bad_source(service, journal):
    def refused(problem):
        view = inventory(service)
        require(
            problem in view["issues"] and view["unresolved"] and not view["approved"],
            f"Missing diagnosis {problem}",
        )
        resume(service, held=True)

    good = journal.snapshot(fenced=True)
    good["pages"].pop(0)
    good["revision"] = digest(
        {
            k: v
            for k, v in good.items()
            if k not in ("observed_ns", "utc_ns", "revision")
        }
    )
    publish(journal.path, json.dumps(good).encode())
    refused("missing_page")
    journal.path.rename(journal.path.with_suffix(".sidecar"))
    refused("missing_source")
    publish(journal.path, b"")
    refused("malformed")
    publish(journal.path, b"{}")
    refused("incomplete")
    stale = journal.snapshot(fenced=True)
    stale["observed_ns"] = 1
    publish(journal.path, json.dumps(stale).encode())
    refused("stale")
    journal.snapshot(fenced=True)
    marker = service.directory / "delay-read"
    marker.touch()
    try:
        refused("source_timeout")
    finally:
        marker.unlink()
    wait_for(
        "receipt reader drained",
        lambda: not inventory(service)["unresolved"],
        timeout=10,
    )


def check_child(service, raw, job, key):
    evidence = service.evidence

    def init(task_id, **options):
        child(service, raw, "init", "--task-id", task_id, **options)

    init(job.job, secret="wrong", success=False)
    init(job.job, attempt=str(uuid4()), success=False)
    init(job.job)
    active = snapshot(evidence, service, key + "-init")
    init(job.job)
    init("999999999", success=False)
    again = snapshot(evidence, service, key + "-duplicate")
    runtime = again[A]["groups"]["runtime"]
    require(
        active[A]["groups"]["runtime"] == runtime
        and runtime["task_id"] == job.job
        and not runtime["submission_unknown_reason"]
        and again[A]["summary"]["status"] == "active",
        "Duplicate or conflicting Init rebound the original",
    )
    child(service, raw, "event", "--event-name", "ready")
    child(service, raw, "meter", "--meter-name", "step", "--meter-value", "5")
    reported = snapshot(evidence, service, key + "-reported")
    attrs = reported[A]["groups"]["runtime"]
    require(
        attrs["meter_values"]["step"] == 5 and attrs["event_values"]["ready"],
        "Child attributes did not reach original",
    )
    Jobs.usage(reported, "/source", [A])
    require(job.alive(), "Child unexpectedly exited")
    job.finish("abort")
    child(service, raw, "abort", "--reason", "verified failure")
    child(service, raw, "complete", success=False)
    init(job.job, success=False)
    child(service, raw, "event", "--event-name", "ready", success=False)
    child(
        service,
        raw,
        "meter",
        "--meter-name",
        "step",
        "--meter-value",
        "9",
        success=False,
    )
    final = snapshot(evidence, service, key + "-aborted")
    require(
        final[A]["summary"]["status"] == "aborted",
        "Conflicting terminal changed result",
    )
    Jobs.usage(final, "/source", [])


def approve_and_run(service, jobs, key, job, journal, raw, expected, outcomes):
    evidence = service.evidence
    service.client("suspend", OTHER)
    view = inventory(service)
    decision = approve(service, view)
    require(
        call(
            service,
            "confirm",
            operation=decision["operation"],
            **{k: view[k] for k in ("session", "revision", "manifest", "evidence")},
        )
        == decision,
        "Duplicate confirmation changed result",
    )
    pending = snapshot(evidence, service, key + "-approved")
    require(
        not pending[B]["groups"]["runtime"]["attempt_id"],
        "Competitor launched on approval",
    )
    live = key in ("R01", "R02", "R03", "R10")
    Jobs.usage(pending, "/source", [A] if live else [])
    resume(service)
    resume(service)
    if live:
        require(job.alive(), "Missing original at release")
        running = snapshot(evidence, service, key + "-running")
        Jobs.usage(running, "/source", [A])
        require(
            not running[B]["groups"]["runtime"]["attempt_id"],
            "Competitor launched while A still alive",
        )
        job.finish("complete")
        child(service, raw, "complete")
        journal.snapshot(fenced=True)
        expected[-1] = proof(job, "completed")
    active = jobs.phase(
        key + "-competitor", {B: "active", A: "complete", OTHER: "queued"}
    )
    jobs.usage(active, "/source", [B])
    outcomes[jobs.action(active, B, "success")] = "success"
    final = jobs.phase(
        key + "-complete", {B: "complete", A: "complete", OTHER: "queued"}
    )
    jobs.usage(final, "/source", [])
    require(
        final[A]["groups"]["runtime"]["attempt_id"]
        == pending[A]["groups"]["runtime"]["attempt_id"],
        "A was retried",
    )
    if key == "R01":
        require(
            final[FINISHED]["groups"]["runtime"]
            == pending[FINISHED]["groups"]["runtime"],
            "Completed job changed",
        )
    if key in MISSING:
        task = final[A]["groups"]["runtime"]
        require(
            not task["try_no"] and not task["attempt_id"] and not task["task_id"],
            "Invented identity for missing job",
        )


def fresh_or_bad(service, row, root):
    key = row["id"]
    service.checkpoint = install(root / "restore", row["source"], None)
    service.recovery = None
    service.expect_recovery = key != "R18"

    def files():
        return {p.name: p.read_bytes() for p in service.checkpoint.parent.iterdir()}

    before = files()
    service.start(expect_rejection=service.expect_recovery)
    if service.expect_recovery:
        result = service.client("ping", allow_failure=True)
        require(
            result.returncode == 4 and before == files(),
            "Rejected service reachable or changed inputs",
        )
        return "no_listener"
    value = status(service.evidence, service, key)
    require(
        not value["restore_summary"]
        and value["status"] == "running"
        and not value["halt_causes"],
        "Fresh service has recovery state",
    )
    require(
        not any(p != "/" for p in snapshot(service.evidence, service, key)),
        "Old work on fresh service",
    )
    return "fresh"


def exercise(service, row, jobs, outcomes, root, stack):
    key = row["id"]
    service.server_script = None
    service.checkpoint_interval = 10 if key in ("R03", "R13") else 600
    if key not in EXPECTED:
        return fresh_or_bad(service, row, root)
    service.expect_recovery = True
    if key == "R10":
        service.server_script = ASSETS / "recovery/delay_reader.py"
    journal = Journal(
        root / "receipts.json", scope=key, submitter="controlled", page_size=2
    )
    service.recovery = dict(
        receipt_file=str(journal.path), scope=key, submitter="controlled"
    )
    target, job, raw, expected = prepare_files(service, row, root, jobs, stack, journal)
    backup = Path(str(service.checkpoint) + ".b")
    service.start()
    if key in ("R03", "R13"):
        service.checkpoint.parent.chmod(0o500)
        stack.callback(service.checkpoint.parent.chmod, 0o700)
    view, reference, paths = verify_restart(service, key, raw, backup)
    if key in ("R03", "R13"):
        fault(service, key, raw, backup)
    held = protected(service, key, reference, paths)
    if key != "R09":
        require(job.alive() == (key != "R07"), "Unexpected external job state")
    if key in ("R04", "R13"):
        job.finish("complete")
        journal.snapshot(fenced=True)
        expected[-1] = proof(job, "completed")
        settle(service, journal, "missing_terminal")
    elif key == "R07":
        settle(service, journal, "terminal")
    elif key == "R08":
        check_child(service, raw, job, key)
        journal.snapshot(fenced=True)
        expected[-1] = proof(job, "failed")
        require(not inventory(service)["unresolved"], "Abort not settled")
    elif key == "R09":
        journal.append(target, "not_started", proof="withheld before spawn")
        journal.snapshot(fenced=True)
        expected[-1] = Expected(target, ("intent", "not_started"))
        settle(service, journal, "not_started")
        service.client("suspend", B, OTHER)
        approve(service)
        resume(service)
        service.client("run", A)
        retried = snapshot(service.evidence, service, key + "-retry")
        retry = retried[A]["groups"]["runtime"]["attempt_id"]
        require(
            retry
            and retry != target.attempt
            and retried[A]["summary"]["status"] == "submitted",
            "Retry reused original identity",
        )
        Jobs.usage(retried, "/source", [A])
        next_job = stack.enter_context(
            submit(journal, Ticket(A, target.generation, retry))
        )
        journal.snapshot(fenced=True)
        service.stop()
        retry_raw = service.checkpoint.read_bytes()
        service.start()
        child(service, retry_raw, "init", "--task-id", next_job.job)
        next_job.finish("complete")
        journal.snapshot(fenced=True)
        expected.append(proof(next_job, "completed"))
        child(service, retry_raw, "complete")
        Jobs.usage(snapshot(service.evidence, service, key + "-retried"), "/source", [])
    elif key == "R10":
        check_bad_source(service, journal)
    elif key == "R11":
        child(service, raw, "complete", attempt=str(uuid4()), success=False)
        # An independent input isolates the two conflicts without rewriting history.
        service.stop()
        other = replace(target, attempt=str(uuid4()), ticket=str(uuid4()))
        second = Journal(
            root / "different-attempt.json", scope="R11-attempt", submitter="controlled"
        )
        wrong = stack.enter_context(submit(second, other))
        second.snapshot(fenced=True)
        check_receipts(second, [proof(wrong)])
        service.recovery.update(scope=second.scope, receipt_file=str(second.path))
        service.checkpoint = install(root / "different", "primary", raw)
        service.start()
        entry(inventory(service), "attempt_conflict")
        child(
            service,
            raw,
            "abort",
            "--reason",
            "old report",
            attempt=other.attempt,
            success=False,
        )
        resume(service, held=True)
        require(
            snapshot(service.evidence, service, key + "-conflict")[A]["groups"][
                "runtime"
            ]
            == held[A]["groups"]["runtime"],
            "Wrong report changed original",
        )
        return "generation_and_attempt_conflict"
    elif key == "R12":
        journal.snapshot(fenced=False)
        require(
            "submitter_unfenced" in inventory(service)["issues"],
            "Unfenced writer trusted",
        )
        resume(service, held=True)
        second = stack.enter_context(
            submit(journal, replace(target, attempt=str(uuid4()), ticket=str(uuid4())))
        )
        journal.snapshot(fenced=True)
        current = inventory(service)
        require(
            current["unresolved"] >= 2
            and sum(x["reason"] == "multiple_executions" for x in current["entries"])
            == 2
            and second.alive()
            and job.alive(),
            "Two conflicting executions not found",
        )
        resume(service, held=True)
        Jobs.usage(
            snapshot(service.evidence, service, key + "-duplicate"), "/source", [A]
        )
        return "multiple_executions"
    elif key == "R14":
        for index in range(2):
            service.stop()
            service.start()
            again = inventory(service)
            require(
                again["session"] != view["session"]
                and again["earliest"] == view["earliest"] == sha256(raw).hexdigest()
                and again["through"] == view["through"]
                and entry(again, "missing_attempt")["item"]
                == entry(view, "missing_attempt")["item"],
                "Lost earliest unverified boundary",
            )
            resume(service, held=True)
            Jobs.usage(
                snapshot(service.evidence, service, f"{key}-restart-{index}"),
                "/source",
                [],
            )
    elif key == "R15":
        approval = approve(service, view)
        job.finish("complete")
        expected[-1] = proof(job, "completed")
        journal.snapshot(fenced=True)
        resume(service, held=True)
        child(service, raw, "complete")
        args = {k: view[k] for k in ("session", "revision", "manifest", "evidence")}
        require(
            call(service, "confirm", operation=str(uuid4()), expected=33, **args)[
                "code"
            ]
            == "stale_revision",
            "Late fact did not invalidate prior revision",
        )
        service.crash()
        service.start()
        require(
            call(
                service, "confirm", operation=approval["operation"], expected=33, **args
            )["code"]
            == "stale_session",
            "Old confirmation replayed in a different session",
        )
        resume(service, held=True)
        settle(service, journal, "terminal")
    check_receipts(journal, expected)
    if key not in ("R05", "R06", "R08", "R09", "R14"):
        approve_and_run(service, jobs, key, job, journal, raw, expected, outcomes)
        check_receipts(journal, expected)
        return "explicit_release"
    if key == "R09":
        return "different_retry"
    resume(service, held=True)
    return entry(inventory(service), "settled" if key == "R08" else EXPECTED[key])[
        "reason"
    ]


def run_matrix(evidence, service):
    service.stop()
    results = {}
    outcomes = {}
    rows = [x for x in matrix() if service.recovery_selection in ("matrix", x["id"])]
    with Jobs(evidence, service) as jobs:
        for row in rows:
            key = row["id"]
            root = evidence.directory / key
            root.mkdir(mode=0o700)
            before = service.generation
            evidence.record("row_started", row=key)
            with ExitStack() as stack:
                try:
                    outcome = exercise(service, row, jobs, outcomes, root, stack)
                finally:
                    if service.checkpoint.parent == root / "restore":
                        service.checkpoint.parent.chmod(0o700)
                    service.stop()
            require(
                all((p.parent / "reaped.json").exists() for p in root.glob("*/birth")),
                "External process not reaped",
            )
            results[key] = dict(
                outcome=outcome,
                generations=list(range(before + 1, service.generation + 1)),
            )
            evidence.record("row_passed", row=key, **results[key])
            evidence.write_json("matrix.json", results)
        checks = jobs.finish(outcomes, capacity=1 if outcomes else None)
    require(
        len(results) == len(rows)
        and all(x["cleanup_verified"] for x in evidence.report["cleanup_history"]),
        "Incomplete recovery matrix or cleanup",
    )
    evidence.record_checks(rows=results, competitors=checks)
