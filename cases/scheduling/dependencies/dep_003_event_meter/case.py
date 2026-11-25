"""DEP-003：进度阈值与组合条件。

分别以事件先到和 meter 先到的顺序验证组合触发。
仅设置 ready 或仅把 meter 提到 50 时，下游须保持 queued。
ready 已设置且 meter 从 49 到达阈值 50，或阈值满足后补齐 ready，均须放行下游。
"""

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require


def build_flow(jobs):
    flow = jobs.flow("combined")
    for name in ("event_first", "meter_first"):
        group = flow.add_container(name)
        upstream = jobs.task(group, "upstream")
        upstream.add_event("ready")
        upstream.add_meter("step", min_value=0, max_value=100)
        jobs.task(
            group, "downstream", "./upstream:ready == set and ./upstream:step >= 50"
        )
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        paths = {
            name: (f"/combined/{name}/upstream", f"/combined/{name}/downstream")
            for name in ("event_first", "meter_first")
        }
        blocked = {
            path: state
            for up, down in paths.values()
            for path, state in ((up, "active"), (down, "queued"))
        }
        jobs.load(flow)
        initial = jobs.phase("upstreams-active", blocked)
        jobs.hold("both-unset-blocks", blocked)

        event_up, event_down = paths["event_first"]
        meter_up, meter_down = paths["meter_first"]
        jobs.action(initial, event_up, "meter:49")
        jobs.action(initial, event_up, "event:ready")
        jobs.action(initial, meter_up, "meter:50")
        single = jobs.hold("single-condition-blocks", blocked)
        check_upstream(single, event_up, True, 49, "Expected event set with meter 49")
        check_upstream(
            single, meter_up, False, 50, "Expected meter 50 with event unset"
        )

        jobs.action(initial, event_up, "meter:50")
        jobs.action(initial, meter_up, "event:ready")
        active = jobs.phase(
            "both-conditions-release",
            {path: "active" for pair in paths.values() for path in pair},
        )
        for up, _ in paths.values():
            check_upstream(
                active, up, True, 50, "Combined condition not reflected in public state"
            )

        expected = {}
        for _, down in paths.values():
            key = jobs.action(active, down, "success")
            expected[key] = "success"
        jobs.phase(
            "downstreams-complete-upstreams-active",
            {
                path: state
                for up, down in paths.values()
                for path, state in ((up, "active"), (down, "complete"))
            },
        )
        for up, _ in paths.values():
            key = jobs.action(initial, up, "success")
            expected[key] = "success"
        jobs.phase(
            "final", {path: "complete" for pair in paths.values() for path in pair}
        )
        checks = jobs.finish(expected, capacity=4)
        evidence.record_checks(
            **checks,
            event_only_blocked=True,
            meter_only_blocked=True,
            threshold=[49, 50],
            released_while_upstreams_active=True,
        )


def check_upstream(nodes, path, ready, step, message):
    runtime = nodes[path]["groups"]["runtime"]
    require(
        runtime["event_values"] == {"ready": ready}
        and runtime["meter_values"] == {"step": step},
        message,
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
