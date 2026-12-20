"""Crash the serving process after controlled changes around a real async save."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
import json
from pathlib import Path

from takler.core import Flow

from ..harness.handoff import process_identity
from ..harness.jobs import Jobs
from ..harness.online import snapshot, write_definition
from ..harness.recovery import checkpoint, same_runtime
from ..harness.runtime import require, wait_for
from ..paths import ASSETS
from .inputs import A, B, OTHER, BOUNDARIES
from .local import submit
from .matrix import check_receipts, child, entry, proof
from .operator import inventory, resume
from .receipts import Journal, Ticket


def wait(service, name):
    path = service.checkpoint.parent / name

    def exists():
        require(service.process.poll() is None, "Service exited before " + name)
        return path.exists()

    wait_for(name, exists, timeout=12, interval=0.01)
    return json.loads(path.read_text())


def setup(service, root):
    service.server_script = ASSETS / "recovery/barrier.py"
    service.checkpoint = root / "state.check"
    service.expect_recovery = False
    service.recovery = None
    service.start()
    source = Flow("source")
    source.add_limit("work", 1)
    for name in ("a", "b"):
        source.add_task(name).add_in_limit("work")
    other = Flow("other")
    other.add_task("competitor").add_in_limit("work", node_path="/source")
    for flow in (source, other):
        doc = write_definition(service.evidence, flow, f"{root.name}/{flow.name}.json")
        service.client("load", str(doc))
        service.client("begin", flow.name)


def pin(service):
    (service.checkpoint.parent / "pin").touch()
    return wait(service, "pinned")


def publish(service):
    (service.checkpoint.parent / "publish").touch()
    return wait(service, "published")


def register(service):
    service.client("run", A)
    task = snapshot(
        service.evidence, service, service.checkpoint.parent.name + "-registered"
    )[A]
    require(task["summary"]["status"] == "submitted", "Attempt not committed")
    wait(service, "binding")
    return Ticket(
        A,
        task["summary"]["definition_generation"],
        task["groups"]["runtime"]["attempt_id"],
    )


def apply(service, journal, event, position, stack):
    root = journal.path.parent

    def accept(target):
        job = stack.enter_context(submit(journal, target))
        (root / "accepted").touch()
        require(
            wait(service, "received")["nodes"][A]["attempt"] == target.attempt,
            "Acceptance not bound to registered attempt",
        )
        return job

    target = register(service) if event != "accepted" else None
    job = accept(target) if event in ("init", "terminal") else None
    binding = root / "binding"
    if event == "terminal":
        child(service, binding.read_bytes(), "init", "--task-id", job.job)
    if position != "before":
        pin(service)
    if position == "published":
        publish(service)

    if event == "accepted":
        job = accept(register(service))
    elif event == "reply_lost":
        job = accept(target)
        (root / "lost").touch()
        wait(service, "marked")
    elif event == "init":
        child(service, binding.read_bytes(), "init", "--task-id", job.job)
    elif event == "terminal":
        job.finish("complete")
        child(service, binding.read_bytes(), "complete")
    else:
        require(False, "Unknown boundary")
    if position == "before":
        pin(service)
    if position != "published":
        publish(service)
    return job


def interrupt_batch(service, journal, stack):
    pin(service)
    publish(service)
    root = journal.path.parent
    (root / "interrupt-batch").touch()
    with ThreadPoolExecutor(max_workers=1) as requests:
        reply = requests.submit(service.client, "run", A, B, OTHER, allow_failure=True)
        partial = wait(service, "partial")
        task = partial["nodes"][A]
        require(
            task["status"] == "submitted"
            and all(not partial["nodes"][p]["attempt"] for p in (B, OTHER)),
            "Wrong batch prefix",
        )
        job = stack.enter_context(
            submit(journal, Ticket(A, partial["generation"], task["attempt"]))
        )
        crash(service)
        require(
            reply.result(timeout=10).returncode != 0,
            "Client reported success for interrupted batch",
        )
    return job


def crash(service):
    # Include spawned encoders and resource trackers in the exit check.
    pid = service.process.pid
    children = set()
    for task_file in Path(f"/proc/{pid}/task").glob("*/children"):
        try:
            children.update(int(p) for p in task_file.read_text().split())
        except FileNotFoundError:
            continue
    processes = {p: process_identity(p) for p in children}
    service.crash()
    wait_for(
        "checkpoint worker exits",
        lambda: all(
            identity is None or process_identity(p) != identity
            for p, identity in processes.items()
        ),
        timeout=10,
        interval=0.05,
    )
    service.evidence.record("encoder_exit", parent=pid, children=processes)


def verify_order(rows, event, position):
    names = [row["event"] for row in rows]
    require(
        names.count("pinned") == names.count("published") == 1
        and names.index("pinned") < names.index("published"),
        "Missing publication order",
    )

    def match(row):
        task = row["nodes"].get(A, {})
        if event == "accepted":
            return row["event"] == "external_accepted"
        if event == "batch":
            return row["event"] == "first_target"
        if row["event"] != "commit":
            return False
        if event == "reply_lost":
            return task.get("unknown")
        return task.get("status") == ("active" if event == "init" else "complete")

    index = next((i for i, row in enumerate(rows) if match(row)), None)
    require(
        index is not None
        and ((index < names.index("pinned")) == (position == "before"))
        and ((index > names.index("published")) == (position == "published")),
        "Wrong service commit barrier",
    )
    return dict(
        event_index=index,
        pin_index=names.index("pinned"),
        publication_index=names.index("published"),
        revision=rows[names.index("pinned")]["revision"],
    )


def verify(service, journal, job, event, position):
    root = journal.path.parent
    label = root.name
    order = verify_order(
        [json.loads(line) for line in (root / "order.jsonl").read_text().splitlines()],
        event,
        position,
    )
    included = position == "before"
    missing = event in ("accepted", "batch") and not included
    terminal = event == "terminal"
    status = (
        "queued"
        if missing
        else "complete"
        if terminal and included
        else "active"
        if terminal or (event == "init" and included)
        else "submitted"
    )
    paths = {A: status, B: "queued", OTHER: "queued"}
    held = status in ("submitted", "active")
    raw, reference = checkpoint(service.evidence, service.checkpoint, label, paths)
    node = reference["nodes"][A]
    require(
        node["attempt_id"] == (None if missing else job.target.attempt)
        and (node["task_id"] or "")
        == (job.job if status in ("active", "complete") else "")
        and bool(node["submission_unknown_reason"])
        == (event == "reply_lost" and included)
        and reference["in_flight_secret_entries"] == int(held),
        "Identity crossed the pinned boundary",
    )
    require(
        not Path(str(service.checkpoint) + ".b").exists(),
        "A second publication displaced the controlled file",
    )
    journal.snapshot(fenced=True)
    check_receipts(journal, [proof(job, "completed") if terminal else proof(job)])
    service.server_script = None
    service.expect_recovery = True
    service.recovery = dict(
        receipt_file=str(journal.path), scope=journal.scope, submitter=journal.submitter
    )
    service.start()
    view = inventory(service)
    expected = (
        "missing_attempt"
        if missing
        else ("settled" if included else "terminal")
        if terminal
        else "live"
    )
    require(
        view["selected"]["sha256"] == reference["sha256"]
        and entry(view, expected)["attempt"] == job.target.attempt,
        "Unexpected independent comparison",
    )
    resume(service, held=True)
    nodes = snapshot(service.evidence, service, label + "-restored")
    same_runtime(reference, nodes, paths)
    Jobs.usage(nodes, "/source", [A] if held else [])
    require(
        job.alive() == (not terminal) and service.checkpoint.read_bytes() == raw,
        "Lost job or changed read-back bytes",
    )
    return dict(
        **order,
        source=reference["sha256"],
        state=status,
        reason=expected,
        held=held,
        service=service.generation,
    )


def run_boundaries(evidence, service):
    service.stop()
    results = {}
    for event, position in (*BOUNDARIES, ("batch", "published")):
        key = f"{event}-{position}"
        root = evidence.directory / key
        root.mkdir(mode=0o700)
        journal = Journal(root / "receipts.json", scope=key, submitter="controlled")
        with ExitStack() as stack:
            try:
                setup(service, root)
                if event == "batch":
                    job = interrupt_batch(service, journal, stack)
                else:
                    job = apply(service, journal, event, position, stack)
                    crash(service)
                results[key] = verify(service, journal, job, event, position)
            finally:
                service.stop()
        require((job.directory / "reaped.json").exists(), "External process not reaped")
        evidence.write_json("boundaries.json", results)
    require(
        len(results) == 13
        and all(x["cleanup_verified"] for x in evidence.report["cleanup_history"]),
        "Missing boundary or cleanup",
    )
    evidence.record_checks(boundaries=results, save_combinations=12, partial_batches=1)
