"""CTL-001：节点与服务暂停。

分别对任务和服务执行暂停与恢复，观察受控作业和下游调度。
节点暂停只阻塞对应任务。服务暂停期间须接收在途作业的完成回报，
并阻止新调度和手动 run，直到 server-resume 才放行下游。
"""

import json

from takler_test_suite.harness.control import batch
from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require


def build_flow(jobs):
    flow = jobs.flow("pause")
    flow.add_limit("work", 2)
    for name, trigger in (
        ("inflight", None),
        ("held", None),
        ("followup", "./inflight == complete and ./held == complete"),
    ):
        jobs.task(flow, name, trigger).add_in_limit("work")
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        up, held, down = "/pause/inflight", "/pause/held", "/pause/followup"
        jobs.load(flow, begin=False)
        service.client("suspend", held)
        service.client("begin", flow.name)
        initial = jobs.phase(
            "node-paused", {up: "active", held: "queued", down: "queued"}
        )
        require(initial[held]["summary"]["suspended"], "Node pause was lost at begin")
        jobs.hold("node-pause-blocks", {up: "active", held: "queued", down: "queued"})
        jobs.usage(initial, "/pause", [up])

        service.client("resume", held)
        resumed = jobs.phase(
            "node-resumed", {up: "active", held: "active", down: "queued"}
        )
        require(not resumed[held]["summary"]["suspended"], "Node remained suspended")
        held_key = jobs.action(resumed, held, "success")
        expected = {held_key: "success"}
        jobs.phase("held-complete", {up: "active", held: "complete", down: "queued"})

        service.client("server-halt")
        up_key = jobs.action(initial, up, "success")
        expected[up_key] = "success"
        stopped = jobs.phase(
            "halted-child-completed", {up: "complete", held: "complete", down: "queued"}
        )
        jobs.usage(stopped, "/pause", [])
        for label, args in (
            ("halted-run", (down,)),
            ("halted-force-run", ("--force", down)),
        ):
            batch(
                evidence,
                service,
                label,
                "run",
                *args,
                expected=[(down, "flow_state", "none")],
            )
        jobs.hold(
            "service-halt-blocks", {up: "complete", held: "complete", down: "queued"}
        )
        response = service.client("server-status")
        status = json.loads(response.stdout)
        evidence.write_json("halted-status.json", status)
        require(
            status["status"] == "halted" and status["halt_causes"] == ["manual"],
            "Child completion cleared the service halt",
        )

        service.client("server-resume")
        final_run = jobs.phase("service-resumed", {down: "active"})
        down_key = jobs.action(final_run, down, "success")
        expected[down_key] = "success"
        final = jobs.phase(
            "final", {up: "complete", held: "complete", down: "complete"}
        )
        jobs.usage(final, "/pause", [])
        checks = jobs.finish(expected, capacity=2)
        evidence.record_checks(
            **checks,
            node_pause_verified=True,
            halted_child_accepted=True,
            halted_manual_run_rejected=True,
            limit_final=0,
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
