"""RCV-003：SIGKILL 丢失窗口与外部进程。

在一次周期保存后推进两个作业，再用 SIGKILL 停止服务。
重启须恢复保存时的状态并保持 recovery 暂停；保存后完成和提交的状态须丢失。
外部进程须独立核对并清理，服务不得自动补提交。
"""

import time

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.recovery import (
    await_status,
    checkpoint,
    cleanup_service_helpers,
    external,
    instant,
    recovered,
    require_helper_runtime,
    same_runtime,
    status,
)
from takler_test_suite.harness.runtime import require, timestamp


def prepare(evidence, service):
    require_helper_runtime()
    service.checkpoint_interval = 35


def build_flow(jobs):
    flow = jobs.flow("crash")
    flow.add_limit("work", 2)
    for name, trigger in (
        ("saved", None),
        ("late_complete", None),
        ("late_submit", "./late_complete == complete"),
    ):
        jobs.task(flow, name, trigger).add_in_limit("work")
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        saved, late_complete, late_submit = [
            f"/crash/{name}" for name in ("saved", "late_complete", "late_submit")
        ]
        jobs.load(flow)
        initial = jobs.phase(
            "initial-active",
            {saved: "active", late_complete: "active", late_submit: "queued"},
        )
        saved_key = jobs.action(initial, saved, "success")
        expected = {saved_key: "success"}
        states = {saved: "complete", late_complete: "active", late_submit: "queued"}
        before = jobs.phase("before-checkpoint", states)
        require(
            not service.checkpoint.exists(),
            "Lost the first periodic checkpoint boundary",
        )
        published = await_status(
            evidence,
            service,
            "first-periodic",
            lambda value: value["last_checkpoint_at"] is not None,
            timeout=45,
        )
        raw, reference = checkpoint(
            evidence, service.checkpoint, "crash-reference", states
        )
        same_runtime(reference, before, states)
        require(
            instant(published["last_checkpoint_at"]) == instant(reference["saved_at"]),
            "Status and published checkpoint differ",
        )
        publication_observed_ns = time.monotonic_ns()

        late_key = jobs.action(before, late_complete, "success")
        expected[late_key] = "success"
        changed = jobs.phase(
            "after-checkpoint",
            {saved: "complete", late_complete: "complete", late_submit: "active"},
        )
        completed = changed[late_complete]["groups"]["runtime"]
        submitted = changed[late_submit]["groups"]["runtime"]
        check_crash_order(reference, completed, submitted)
        external_paths = (late_complete, late_submit)
        baseline_external = external(
            evidence, jobs, changed, external_paths, "before-crash"
        )
        check_external_pair(
            baseline_external,
            external_paths,
            "External jobs differ from the intended crash window",
        )

        backup = service.checkpoint.with_name(service.checkpoint.name + ".b")
        require(
            service.checkpoint.read_bytes() == raw and not backup.exists(),
            "Another checkpoint closed the intended loss window",
        )
        before_kill = status(evidence, service, "before-kill")
        require(
            before_kill["last_checkpoint_at"] == published["last_checkpoint_at"],
            "Checkpoint changed before SIGKILL",
        )
        killed_at = timestamp()
        observed_to_kill_s = (time.monotonic_ns() - publication_observed_ns) / 1e9
        original_service_pid = service.process.pid
        try:
            service.crash()
        finally:
            helpers = cleanup_service_helpers(
                evidence, original_service_pid, service.directory
            )
        require(
            service.checkpoint.read_bytes() == raw and not backup.exists(),
            "SIGKILL wrote or changed a checkpoint",
        )
        offline_external = external(
            evidence, jobs, changed, external_paths, "after-crash"
        )
        require(
            offline_external[late_submit]["same_process_alive"],
            "SIGKILL did not leave the observed external job alive",
        )

        service.checkpoint_interval = 600
        service.start()
        recovered(evidence, service, reference)
        restored = jobs.view("restored")
        same_runtime(reference, restored, states)
        jobs.usage(restored, "/crash", [late_complete])
        after_external = external(
            evidence, jobs, changed, external_paths, "after-restart"
        )
        check_external_pair(
            after_external,
            external_paths,
            "Recovered state was confused with actual external processes",
        )
        hold_recovery(jobs, reference, states)

        cleanup_key = jobs.action(changed, late_submit, "quiet")
        expected[cleanup_key] = "quiet"
        final = jobs.view("external-cleaned-without-report")
        same_runtime(reference, final, states)
        require(
            service.checkpoint.read_bytes() == raw,
            "Evidence checkpoint changed during reconciliation",
        )
        wall_window = (
            instant(killed_at) - instant(reference["saved_at"])
        ).total_seconds()
        evidence.write_json(
            "crash-timeline.json",
            {
                "checkpoint_saved_at": reference["saved_at"],
                "late_complete_ended_at": completed["ended_at"],
                "late_submit_submitted_at": submitted["submitted_at"],
                "late_submit_started_at": submitted["started_at"],
                "kill_requested_at": killed_at,
                "capture_to_kill_request_s": wall_window,
                "observed_publication_to_kill_request_s": observed_to_kill_s,
                "lost_changes": [
                    "late_complete completion",
                    "late_submit submission and init",
                ],
                "restored_states": states,
                "external_before": baseline_external,
                "external_offline": offline_external,
                "external_after_restart": after_external,
                "state_repaired_from_logs": False,
            },
        )
        checks = jobs.finish(expected, capacity=2)
        evidence.record_checks(
            **checks,
            sigkill_returncode=-9,
            checkpoint_unchanged=True,
            recovered_default_halted=True,
            capture_to_kill_request_s=wall_window,
            observed_publication_to_kill_request_s=observed_to_kill_s,
            completed_state_lost=True,
            submission_state_lost=True,
            external_process_reconciled=True,
            no_automatic_resubmission=True,
            cleanup_without_child_report=True,
            service_helpers_cleaned=True,
            service_helper_count=len(helpers),
            state_repaired_from_logs=False,
        )


def check_crash_order(reference, completed, submitted):
    require(
        instant(reference["saved_at"])
        < instant(completed["ended_at"])
        <= instant(submitted["submitted_at"])
        <= instant(submitted["started_at"]),
        "Cannot prove checkpoint/completion/submission order",
    )


def check_external_pair(observed, paths, message):
    completed, submitted = paths
    require(
        not observed[completed]["same_process_alive"]
        and observed[submitted]["same_process_alive"],
        message,
    )


def hold_recovery(jobs, reference, states):
    evidence, service = jobs.evidence, jobs.service
    started = time.monotonic()
    samples = 0
    while time.monotonic() - started < 13:
        current = jobs.view("latest")
        same_runtime(reference, current, states)
        require(
            len(jobs.intervals) == 3
            and len(list(evidence.directory.rglob("*.job*"))) == 3,
            "Recovery automatically resubmitted a job",
        )
        require(
            status(evidence, service, "latest-status")["halt_causes"] == ["recovery"],
            "Recovery halt disappeared",
        )
        samples += 1
        time.sleep(0.25)
    evidence.record(
        "recovery_halt_held",
        elapsed_s=time.monotonic() - started,
        samples=samples,
        original_external_job_present=True,
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
