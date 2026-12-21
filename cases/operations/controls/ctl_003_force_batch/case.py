"""CTL-003：force 与批量控制。

检查混合目标的批量 force 如何返回逐项结果并改变任务状态。
对已运行任务设 active 须保持原状态；有效的 complete 须生效并释放应归还的令牌，
不能为手动完成的任务生成 attempt，拒绝的目标和无关在途任务须保持原状。
"""

from takler_test_suite.harness.control import batch
from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require


def build_flow(jobs):
    flow = jobs.flow("forced")
    flow.add_limit("work", 2)
    for name, trigger in (
        ("running_a", None),
        ("running_b", None),
        ("waiting", "./running_a == complete"),
        ("manual", "./waiting == aborted"),
    ):
        task = jobs.task(flow, name, trigger)
        task.add_in_limit("work")
        if name == "manual":
            task.add_event("flag")
    return flow


def force(evidence, service, label, state, *targets, expected):
    flag = "--recursive=false" if service.client_kind == "go" else "--no-recursive"
    return batch(
        evidence, service, label, "force", flag, state, *targets, expected=expected
    )


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        a, b, waiting, manual = (
            f"/forced/{name}"
            for name in ("running_a", "running_b", "waiting", "manual")
        )
        missing = "/forced/missing"
        flag = f"{manual}:flag"
        jobs.load(flow)
        initial = jobs.phase(
            "before-active-force",
            {a: "active", b: "active", waiting: "queued", manual: "queued"},
        )
        jobs.usage(initial, "/forced", [a, b])
        first = force(
            evidence,
            service,
            "force-active",
            "active",
            a,
            waiting,
            b,
            missing,
            expected=[
                (a, "success", "none"),
                (waiting, "flow_state", "none"),
                (b, "success", "none"),
                (missing, "node_not_found", "none"),
            ],
        )
        after = jobs.view("after-active-force")
        require(
            all(after[path] == initial[path] for path in (a, b, waiting, manual)),
            "No-op and rejected force changed state",
        )
        jobs.usage(after, "/forced", [a, b])

        service.client("server-halt")
        exited_key = jobs.action(initial, a, "quiet")
        expected = {exited_key: "quiet"}
        jobs.phase("process-exited-before-force", {a: "active", b: "active"})
        second = force(
            evidence,
            service,
            "force-complete",
            "complete",
            a,
            flag,
            manual,
            expected=[
                (a, "success", "applied"),
                (flag, "unsupported_value", "none"),
                (manual, "success", "applied"),
            ],
        )
        terminal = jobs.phase(
            "after-terminal-force",
            {a: "complete", b: "active", waiting: "queued", manual: "complete"},
        )
        jobs.usage(terminal, "/forced", [b])
        require(
            terminal[manual]["groups"]["runtime"]["attempt_id"] is None
            and terminal[manual]["groups"]["runtime"]["event_values"]
            == {"flag": False},
            "Force created a fictitious execution or changed the rejected event",
        )
        require(terminal[b] == initial[b], "Force changed the other in-flight task")

        service.client("server-resume")
        advanced = jobs.phase("waiting-active", {b: "active", waiting: "active"})
        jobs.usage(advanced, "/forced", [b, waiting])
        for path in (b, waiting):
            key = jobs.action(advanced, path, "success")
            expected[key] = "success"
        final = jobs.phase(
            "final",
            {a: "complete", b: "complete", waiting: "complete", manual: "complete"},
        )
        jobs.usage(final, "/forced", [])
        checks = jobs.finish(expected, capacity=2)
        evidence.record_checks(
            **checks,
            active_batch=first,
            terminal_batch=second,
            forced_without_attempt=manual,
            limit_final=0,
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
