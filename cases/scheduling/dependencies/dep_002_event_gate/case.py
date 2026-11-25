"""DEP-002：事件放行。

通过上游 child 上报事件，检查下游是否只由指定的 ready 事件放行。
事件未设置或只设置无关事件时，下游须保持 queued。设置 ready 后，
下游须在上游仍 active 时启动，最终业务结果为 21。
"""

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require


def build_event_jobs(jobs):
    flow = jobs.flow("event_gate")
    upstream = jobs.task(flow, "upstream", body="printf '3\\n7\\n11\\n' > input.txt")
    upstream.add_event("unrelated")
    upstream.add_event("ready")
    jobs.task(
        flow,
        "downstream",
        "./upstream:ready == set",
        "awk '{sum += $1} END {print sum}' input.txt > summary.txt",
    )
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_event_jobs(jobs)
        up, down = "/event_gate/upstream", "/event_gate/downstream"
        jobs.load(flow)

        initial = jobs.phase("upstream-active", {up: "active", down: "queued"})
        check_event_values(
            initial,
            up,
            {"ready": False, "unrelated": False},
            "Events were not initially unset",
        )
        jobs.hold("unset-event-blocks", {up: "active", down: "queued"})

        jobs.action(initial, up, "event:unrelated")
        unrelated = jobs.hold("unrelated-event-blocks", {up: "active", down: "queued"})
        check_event_values(
            unrelated,
            up,
            {"ready": False, "unrelated": True},
            "Unrelated event was not reported",
        )

        jobs.action(initial, up, "event:ready")
        released = jobs.phase("downstream-active", {up: "active", down: "active"})
        require(
            released[up]["groups"]["runtime"]["event_values"]["ready"],
            "Ready event missing",
        )

        down_key = jobs.action(released, down, "success")
        jobs.phase(
            "downstream-complete-upstream-active", {up: "active", down: "complete"}
        )
        up_key = jobs.action(initial, up, "success")
        jobs.phase("final", {up: "complete", down: "complete"})
        checks = jobs.finish({down_key: "success", up_key: "success"}, capacity=2)
        summary = (jobs.data / "summary.txt").read_text()
        require(summary == "21\n", "Unexpected event-gated result")
        evidence.record_checks(
            **checks,
            unset_blocked=True,
            unrelated_blocked=True,
            released_while_upstream_active=True,
            summary=21,
        )


def check_event_values(nodes, path, expected, message):
    values = nodes[path]["groups"]["runtime"]["event_values"]
    require(values == expected, message)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
