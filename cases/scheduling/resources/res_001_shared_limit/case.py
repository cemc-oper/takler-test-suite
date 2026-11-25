"""RES-001：单资源并发限制。

让多个真实作业竞争容量为 2 的同一资源限制。
作业须按两波运行，资源持有者与实际运行的作业相符，同时运行数至多为 2。
前一波完成后释放的令牌须供后一波使用，最终占用为零。
"""

from takler_test_suite.harness.jobs import Jobs


def build_flow(jobs):
    flow = jobs.flow("limited")
    flow.add_limit("work", 2)
    for number in range(1, 5):
        jobs.task(flow, f"t{number}").add_in_limit("work")
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        paths = [f"/limited/t{number}" for number in range(1, 5)]
        jobs.load(flow)
        states = {
            path: "active" if index < 2 else "queued"
            for index, path in enumerate(paths)
        }
        first = jobs.phase("first-wave", states)
        jobs.usage(first, "/limited", paths[:2])
        held = jobs.hold("capacity-blocks-next-wave", states)
        jobs.usage(held, "/limited", paths[:2])

        service.client("server-halt")
        expected = {}
        for path in paths[:2]:
            key = jobs.action(first, path, "success")
            expected[key] = "success"
        released = jobs.phase(
            "first-wave-released",
            {
                path: "complete" if index < 2 else "queued"
                for index, path in enumerate(paths)
            },
        )
        jobs.usage(released, "/limited", [])

        service.client("server-resume")
        second = jobs.phase(
            "second-wave",
            {
                path: "complete" if index < 2 else "active"
                for index, path in enumerate(paths)
            },
        )
        jobs.usage(second, "/limited", paths[2:])
        for path in paths[2:]:
            key = jobs.action(second, path, "success")
            expected[key] = "success"
        final = jobs.phase("final", {path: "complete" for path in paths})
        jobs.usage(final, "/limited", [])
        checks = jobs.finish(expected, capacity=2)
        evidence.record_checks(**checks, capacity=2, limit_final=0, waves=2)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
