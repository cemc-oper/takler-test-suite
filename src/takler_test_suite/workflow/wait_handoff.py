"""An accepted Orvix job carries its original attempt through a paused restore."""

from dataclasses import replace
from pathlib import Path
import json
import os
from unittest.mock import patch
from types import SimpleNamespace

from takler.protocol.error_code import error_name_for_code

from ..harness.control import batch
from ..recovery import observed
from ..harness.jobs import Jobs, process_identity
from ..harness.loader import load_entry
from ..harness.runner import execute
from ..harness.runtime import require, wait_for
from ..paths import ROOT
from . import processes
from .inputs import digest
from .preview import reader_client
from .receipts import read, stamp
from .wait_records import Records, target

FLOW = "/uncertain"
WORKER = FLOW + "/worker"
OTHER = FLOW + "/waiting"
FIXTURE = ROOT / "cases/execution/submission/exe_002_uncertain/case.py"


def prepare(evidence, service):
    service.fixture = load_entry(FIXTURE)
    service.orvix = service.fixture.record_orvix_version(evidence)
    processes.adopt(service)
    observed.prepare(evidence, service)


def _held(view, attempt):
    work = view.get(FLOW).groups["runtime"]["limit_usage"]["work"]
    require(
        work == dict(value=1, node_paths=[WORKER])
        and view.get(WORKER).attempt_id == attempt
        and view.get(OTHER).status == "queued"
        and view.get(OTHER).attempt_id is None,
        "Lost reservation, identity or queue protection",
    )


def _receipt(jobs, view, attempt):
    service = jobs.service
    item = jobs.intervals[jobs.key(WORKER, attempt)]
    pid = item["pid"]
    refs = view.get(WORKER).groups["artifacts"]
    info, document = service.fixture.check_external_submission(
        jobs, service.orvix, refs, pid
    )
    source = refs["job_ref"]["path"]
    require(
        str(document["job_id"]) == str(pid)
        and document["script_source"] == source
        and source.endswith(WORKER + ".job" + attempt)
        and refs["job_ref"]["origin"] == "current"
        and process_identity(pid) == item["start_ticks"]
        and len((jobs.data / "submit-calls.jsonl").read_text().splitlines()) == 1,
        "Unbound, exited or repeated external job",
    )
    return dict(
        sampled_ns=stamp(),
        pid=pid,
        start_ticks=item["start_ticks"],
        sidecar_sha256=digest(info),
        script_sha256=digest(Path(source)),
        source=source,
        status=read(jobs.evidence.directory, "external-status.json"),
    )


def _before(jobs, records):
    service = jobs.service
    fixture = service.fixture
    client = reader_client(service)
    bad = fixture.run_definite_failure(jobs)
    path = "/definite/worker"
    with client.open_monitor(interval=0.05) as reader:
        failed = reader.refresh(5)
        item = records.see("rejected", failed, path, "aborted", "failed")
        require(
            item["attempt"] == bad and not item["task_id"],
            "Rejected process got a job ID",
        )
        records.observe("wait-rejected", client, target(failed, path), "failed")
        script, shim = fixture.prepare_fault_fixture(jobs, service.orvix)
        flow = fixture.build_uncertain_flow(jobs, script, shim)
        jobs.load(flow)

        def unresolved():
            view = reader.refresh(5)
            node = view.get(WORKER)
            if (
                node
                and node.submission_unknown
                and jobs.key(WORKER, node.attempt_id) in jobs.intervals
            ):
                return view
            return None

        view = wait_for(
            "accepted job without reply", unresolved, timeout=25, interval=0.05
        )
        binding = target(view, WORKER)
        attempt = view.get(WORKER).attempt_id
        _held(view, attempt)
        external = _receipt(jobs, view, attempt)
        observed.started(jobs, WORKER, binding.definition_generation, attempt)
        item = records.see(
            "unknown", view, WORKER, "submitted", "submission_unknown", receipt=external
        )
        require(item["unknown"] and item["try_no"] == 1, "Lost unknown acceptance")
        records.see("blocked-competitor", view, OTHER, "queued", "limit")
        records.observe(
            "wait-unknown",
            client,
            binding,
            "timeout",
            reason="submission_unknown",
            task="submission_unknown",
        )
        for label, cmd, args in (
            ("refuse-requeue", "requeue", (WORKER,)),
            ("refuse-run", "run", ("--force", WORKER)),
        ):
            batch(
                jobs.evidence,
                service,
                label,
                cmd,
                *args,
                expected=[(WORKER, "flow_state", "none")],
            )
        service.client("server-halt")
        halted = reader.refresh(5)
        _held(halted, attempt)
        require("manual" in halted.service["halt_causes"], "Missing manual halt")
        records.observe(
            "manual-halt", client, binding, "timeout", reason="service_halt"
        )
        service.client("server-resume")
        service.client("suspend", OTHER)
        resumed = reader.refresh(5)
        _held(resumed, attempt)
        require(
            resumed.get(WORKER).submission_unknown and resumed.get(OTHER).suspended,
            "Resume settled an unresolved submission",
        )
    return binding, attempt, external


def _after(jobs, records, binding, attempt, external):
    service = jobs.service
    client = reader_client(service)
    with client.open_monitor(interval=0.05) as reader:
        restored = reader.refresh(8)
        _held(restored, attempt)
        require(
            restored.session_id != binding.session_id
            and restored.get(WORKER).definition_generation
            == binding.definition_generation
            and restored.get(WORKER).submission_unknown
            and restored.service["status"] == "halted"
            and "recovery" in restored.service["halt_causes"]
            and restored.service["restore_summary"]["in_flight_count"] == 1,
            "Restart did not preserve the paused in-flight attempt",
        )
        current = _receipt(jobs, restored, attempt)
        require(
            all(
                current[k] == external[k]
                for k in (
                    "pid",
                    "start_ticks",
                    "sidecar_sha256",
                    "script_sha256",
                    "source",
                )
            )
            and current["sampled_ns"] > external["sampled_ns"],
            "Restore switched external job",
        )
        records.see("restored", restored, WORKER, "submitted", None, receipt=current)
        records.observe("cross-restart", client, binding, "session_changed")
        renewed = replace(binding, session_id=restored.session_id)
        records.observe(
            "restore-halt",
            client,
            renewed,
            "timeout",
            reason="recovery_halt",
            task="submission_unknown",
        )
        (jobs.data / "allow-init").touch()
        active = jobs.phase("accepted-init", {WORKER: "active", OTHER: "queued"})
        confirmed = reader.refresh(5)
        _held(confirmed, attempt)
        item = records.see("init", confirmed, WORKER, "active", "init")
        pid = str(external["pid"])
        require(
            not item["unknown"]
            and item["task_id"] == pid
            and confirmed.service["status"] == "halted",
            "Init rebound the job or released recovery",
        )
        # Replay the original report with the restored child binding, never
        # with an operator credential standing in for the job password.
        binding_record = json.loads(service.checkpoint.read_bytes())["secrets"][
            "job_passwords"
        ][WORKER]
        require(
            binding_record["attempt_id"] == attempt, "Changed child credential binding"
        )
        with patch.dict(os.environ, {"TAKLER_PASS": binding_record["password"]}):
            duplicate = client.init(WORKER, pid, attempt)
            conflict = client.init(WORKER, "conflicting", attempt)
        same = reader.refresh(5)
        require(
            duplicate.flag == 0
            and error_name_for_code(conflict.flag) == "zombie"
            and same.get(WORKER).record() == confirmed.get(WORKER).record()
            and same.position == confirmed.position,
            "Conflicting Init changed public state",
        )
        records.see(
            "conflict",
            same,
            WORKER,
            "active",
            "init",
            candidate="conflicting",
            refusal="zombie",
        )
        observed.confirm(service)
        service.client("server-resume")
        final_active = reader.refresh(5)
        require(final_active.service["status"] == "running", "Service did not resume")
        _held(final_active, attempt)
        records.observe("active-timeout", client, renewed, "timeout", task="init")
        _held(reader.refresh(5), attempt)
        require(
            process_identity(external["pid"]) == external["start_ticks"],
            "Observer killed a job",
        )
        key = jobs.action(active, WORKER, "success")
        final = jobs.phase("accepted-final", {WORKER: "complete", OTHER: "queued"})
        jobs.usage(final, FLOW, [])
        service.fixture.check_outputs(jobs, final, (WORKER,))
        records.observe(
            "original-complete", client, renewed, "success", task="reported_complete"
        )
        require(
            set(jobs.intervals) == {key}
            and len((jobs.data / "submit-calls.jsonl").read_text().splitlines()) == 1
            and processes.reap(service, key, jobs.intervals[key])["code"] == 0,
            "Completion was not the original successful job",
        )
    service.client("ping")


def run(evidence, service):
    records = Records(evidence.directory)
    service.workflow_jobs = Jobs(evidence, service)
    with service.workflow_jobs as jobs:
        binding, attempt, external = _before(jobs, records)
        service.stop()
        require(service.checkpoint.is_file(), "Missing shutdown checkpoint")
        evidence.write_json(
            "checkpoint-handoff.json", dict(sha256=digest(service.checkpoint))
        )
        observed.fence(jobs)
        service.start()
        _after(jobs, records, binding, attempt, external)
    service.stop()
    processes.check_children(evidence, service)
    require(
        len(evidence.report["cleanup_history"]) == 2
        and all(
            item["exit_expected"] and item["port_free"] and not item["forced"]
            for item in evidence.report["cleanup_history"]
        ),
        "Endpoint leak or forced cleanup",
    )
    evidence.record_checks(
        records=list(records.items),
        external_receipts=1,
        submission_calls=1,
        original_exit=0,
        limit_final=0,
    )


def handoff(root, kind):
    entry = SimpleNamespace(prepare=prepare, run=run, cleanup=processes.cleanup)
    code = execute(
        SimpleNamespace(id="WAIT", capabilities=("private_runs",)),
        "local",
        root,
        kind,
        "python" if kind == "grpc" else "go",
        entry=entry,
    )
    require(code == 0, "External handoff failed")
