"""RCV-001：正常停机与同地址恢复。

保留一个已完成作业和一个在途作业，正常停机后在同地址恢复。
恢复后服务须保持 recovery 暂停，并接受原在途作业的回报。
已完成作业须保持原状态，排队作业只能在显式恢复后启动。
"""

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.recovery import observed
from takler_test_suite.harness.recovery import (
    checkpoint,
    external,
    instant,
    recovered,
    same_runtime,
    status,
)
from takler_test_suite.harness.runtime import require, timestamp


def build_flow(jobs):
    flow = jobs.flow("restart")
    # Explicit external-job fixture: the service owns the submit wrapper;
    # the observed Shell continues across a clean service restart.
    flow.add_parameter(
        "TAKLER_SHELL_JOB_CMD",
        "setsid {{ TAKLER_JOB | shquote }} > {{ TAKLER_JOBOUT | shquote }} 2>&1 < /dev/null &",
    )
    flow.add_limit("work", 2)
    for name, trigger in (
        ("finished", None),
        ("inflight", None),
        ("waiting", "./inflight == complete"),
    ):
        jobs.task(flow, name, trigger).add_in_limit("work")
    return flow


def prepare(evidence, service):
    observed.prepare(evidence, service)


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        finished, inflight, waiting = [
            f"/restart/{name}" for name in ("finished", "inflight", "waiting")
        ]
        jobs.load(flow)
        first = jobs.phase(
            "first-active", {finished: "active", inflight: "active", waiting: "queued"}
        )
        observed.active(jobs, first, finished, inflight)
        finished_key = jobs.action(first, finished, "success")
        observed.finished(jobs, finished_key)
        states = {finished: "complete", inflight: "active", waiting: "queued"}
        before = jobs.phase("before-stop", states)
        jobs.usage(before, "/restart", [inflight])
        require(
            not service.checkpoint.exists(),
            "Unexpected checkpoint before clean shutdown",
        )

        service.stop()
        raw, reference = checkpoint(evidence, service.checkpoint, "shutdown", states)
        same_runtime(reference, before, states)
        offline = external(
            evidence, jobs, before, [finished, inflight], "service-offline"
        )
        require(
            not offline[finished]["same_process_alive"]
            and offline[inflight]["same_process_alive"],
            "External fixture did not survive the clean service stop",
        )

        observed.fence(jobs)
        service.start()
        recovered(evidence, service, reference)
        restored = jobs.phase("restored", states)
        same_runtime(reference, restored, states)
        jobs.usage(restored, "/restart", [inflight])
        require(
            service.checkpoint.read_bytes() == raw,
            "Restart unexpectedly rewrote the checkpoint",
        )

        inflight_key = jobs.action(restored, inflight, "success")
        held_states = {finished: "complete", inflight: "complete", waiting: "queued"}
        completed = jobs.phase("child-completed-while-halted", held_states)
        jobs.usage(completed, "/restart", [])
        jobs.hold("recovery-halt-blocks", held_states)
        halted = status(evidence, service, "still-halted")
        require(
            halted["halt_causes"] == ["recovery"], "Child report cleared recovery halt"
        )

        observed.finished(jobs, inflight_key)
        observed.confirm(service)
        resume_at = timestamp()
        service.client("server-resume")
        active = jobs.phase("resumed-waiting", {waiting: "active"})
        require(
            instant(active[waiting]["groups"]["runtime"]["submitted_at"])
            >= instant(resume_at),
            "Waiting job started before server-resume",
        )
        waiting_key = jobs.action(active, waiting, "success")
        final = jobs.phase("final", {path: "complete" for path in states})
        jobs.usage(final, "/restart", [])
        require(
            final[finished]["groups"]["runtime"]
            == before[finished]["groups"]["runtime"],
            "Completed task was rerun or changed",
        )
        expected = dict.fromkeys((finished_key, inflight_key, waiting_key), "success")
        checks = jobs.finish(expected, capacity=2)
        evidence.record_checks(
            **checks,
            clean_restart=True,
            saved_service_status=reference["server_state"]["status"],
            recovered_default_halted=True,
            external_job_survived=True,
            restored_child_accepted=True,
            completed_task_not_rerun=True,
            queued_until_resume=True,
            resume_requested_at=resume_at,
            limit_final=0,
            execution_backend="explicit detached local Shell",
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
