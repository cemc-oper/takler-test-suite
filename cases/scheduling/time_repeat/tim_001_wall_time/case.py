"""TIM-001：当前时间条件。

用真实墙钟验证目标分钟、节点暂停和前置依赖如何共同控制放行。
时间条件只在目标时间到达后生效；目标任务须等暂停解除、上游完成后才启动。
实际启动时间须不早于目标分钟。
"""

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require, wait_for


def target_minute(now):
    return (now + timedelta(seconds=25)).replace(second=0, microsecond=0) + timedelta(
        minutes=1
    )


def build_flow(jobs, target):
    flow = jobs.flow("timed")
    jobs.task(flow, "upstream")
    task = jobs.task(flow, "gated", "./upstream == complete")
    task.add_time(target.strftime("%H:%M"))
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        zone = ZoneInfo("Asia/Shanghai")
        now = datetime.now(zone)
        target = target_minute(now)
        flow = build_flow(jobs, target)
        up, gated = "/timed/upstream", "/timed/gated"
        evidence.write_json(
            "time-plan.json",
            {
                "constructed_at": now.isoformat(),
                "target": target.isoformat(),
                "rule": "HH:MM match and calendar latch",
                "zone": str(zone),
            },
        )
        jobs.load(flow, begin=False)
        service.client("suspend", up, gated)
        service.client("begin", flow.name)
        initial = jobs.phase("before-target", {up: "queued", gated: "queued"})
        require(
            not any(initial[gated]["groups"]["runtime"]["time_free"].values()),
            "Future time was already latched",
        )
        jobs.hold("future-time-blocks", {up: "queued", gated: "queued"})

        def latched():
            nodes = jobs.view("latest")
            require(
                nodes[up]["summary"]["status"]
                == nodes[gated]["summary"]["status"]
                == "queued",
                "Suspended task started before release",
            )
            return (
                nodes
                if any(nodes[gated]["groups"]["runtime"]["time_free"].values())
                else None
            )

        ready = wait_for("real wall-clock time latch", latched, timeout=110)
        evidence.write_json("time-latched-paused.json", ready)
        require(
            datetime.now(zone) >= target and ready[gated]["summary"]["suspended"],
            "Time matched early or node pause was cleared",
        )
        service.client("resume", gated)
        held = jobs.hold(
            "latched-time-still-needs-trigger", {up: "queued", gated: "queued"}
        )
        require(
            any(held[gated]["groups"]["runtime"]["time_free"].values()),
            "Time latch was lost",
        )
        service.client("resume", up)
        upstream = jobs.phase("upstream-active", {up: "active", gated: "queued"})
        up_key = jobs.action(upstream, up, "success")
        active = jobs.phase("gated-active", {up: "complete", gated: "active"})
        started = datetime.fromisoformat(
            active[gated]["groups"]["runtime"]["started_at"]
        )
        require(started >= target, "Time-gated task started before its target")
        gated_key = jobs.action(active, gated, "success")
        jobs.phase("final", {up: "complete", gated: "complete"})
        checks = jobs.finish({up_key: "success", gated_key: "success"}, capacity=1)
        evidence.record_checks(
            **checks,
            target=target.isoformat(),
            actual_started_at=started.isoformat(),
            delay_seconds=(started - target).total_seconds(),
            node_pause_verified=True,
            trigger_verified=True,
            wall_clock_unmodified=True,
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
