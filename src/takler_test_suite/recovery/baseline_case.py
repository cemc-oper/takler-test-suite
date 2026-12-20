"""Prove both directions of drift on the old service without releasing it."""

from contextlib import closing
import hashlib
import json

from ..harness.online import snapshot
from ..harness.recovery import checkpoint, recovered, same_runtime
from ..harness.runtime import require
from .inputs import A, B, OTHER, Source, install
from .local import submit
from .oracle import Expected, checkpoint_differences, compare
from .receipts import Journal, read_history


def observe(evidence, service, label, raw, state, inflight):
    root = evidence.directory
    service.checkpoint = install(root / label, "primary", raw)
    service.start()
    try:
        paths = {A: state, B: "queued", OTHER: "queued"}
        data, reference = checkpoint(evidence, service.checkpoint, label, paths)
        recovered(evidence, service, reference, in_flight=inflight)
        nodes = snapshot(evidence, service, label)
        same_runtime(reference, nodes, paths)
        usage = nodes["/source"]["groups"]["runtime"]["limit_usage"]["work"]
        require(
            usage == {"value": inflight, "node_paths": [A] if inflight else []},
            "Unexpected recovered occupancy",
        )
        require(
            data == raw == service.checkpoint.read_bytes(), "Input changed during read"
        )
    finally:
        service.stop()


def run_baseline(evidence, service):
    service.stop()
    root = evidence.directory
    config = dict(scope="forecast-20261220T00Z-r1", submitter="test")
    journal = Journal(root / "receipts.json", **config)
    with closing(Source(root, service.grpc_port)) as seed:
        early = seed.save()
        target = seed.begin()
        with submit(journal, target) as job:
            live = ("intent", "accepted", "started")
            journal.snapshot(fenced=True)
            expected = Expected(target, live, job.job, job.unit)
            require(
                compare([expected], read_history(journal.path, **config)) == 1,
                "Missing job",
            )
            missing = checkpoint_differences(json.loads(early), [expected])
            require(
                missing == {"missing": [target.ticket], "stale": []} and job.alive(),
                "Expected missing submission",
            )
            observe(evidence, service, "missing", early, "queued", 0)
            require(job.alive(), "Lost real job during recovery")
            seed.a.init(job.job)
            current = seed.save()
            job.finish("complete")
            seed.a.complete()
            require(seed.limit.value == 0, "Source task did not settle")
            journal.snapshot(fenced=True)
            final = Expected(target, live + ("completed",), job.job, job.unit)
            compare([final], read_history(journal.path, **config))
            stale = checkpoint_differences(json.loads(current), [final])
            require(
                stale == {"missing": [], "stale": [target.ticket]} and not job.alive(),
                "Expected stale active",
            )
            observe(evidence, service, "stale", current, "active", 1)
    evidence.record_checks(
        baseline_only=True,
        guarded_rows="pending",
        resume_requests=0,
        accepted=1,
        missing_submission=True,
        stale_active=True,
        external_exit=job.process.returncode,
        queued_file=hashlib.sha256(early).hexdigest(),
        active_file=hashlib.sha256(current).hexdigest(),
    )
