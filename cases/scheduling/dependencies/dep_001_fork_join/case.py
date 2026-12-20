"""DEP-001：顺序依赖与汇合。

用真实 Shell 作业检查准备、并行分支和汇合之间的依赖。
两支作业须在准备作业退出后启动并有重叠，汇合作业须在两支退出后启动，
最终业务结果须为 18。
"""

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.handoff import classify
from takler_test_suite.harness.runtime import require


def build_flow(jobs):
    flow = jobs.flow("chain")
    jobs.task(flow, "prepare", body="printf '3\\n' > seed.txt")
    jobs.task(
        flow,
        "left",
        "./prepare == complete",
        "echo $(( $(cat seed.txt) * 2 )) > left.txt",
    )
    jobs.task(
        flow,
        "right",
        "./prepare == complete",
        "echo $(( $(cat seed.txt) * 4 )) > right.txt",
    )
    jobs.task(
        flow,
        "join",
        "./left == complete and ./right == complete",
        "awk '{sum += $1} END {print sum}' left.txt right.txt > summary.txt",
    )
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        paths = {
            name: f"/chain/{name}" for name in ("prepare", "left", "right", "join")
        }
        jobs.load(flow)
        initial = jobs.phase(
            "prepare-active",
            {
                paths["prepare"]: "active",
                **{paths[name]: "queued" for name in ("left", "right", "join")},
            },
        )
        prepare_key = jobs.action(initial, paths["prepare"], "success")

        parallel = jobs.phase(
            "branches-active",
            {
                paths["prepare"]: "complete",
                paths["left"]: "active",
                paths["right"]: "active",
                paths["join"]: "queued",
            },
        )
        left_key = jobs.action(parallel, paths["left"], "success")
        jobs.phase(
            "left-complete",
            {
                paths["left"]: "complete",
                paths["right"]: "active",
                paths["join"]: "queued",
            },
        )
        jobs.hold(
            "join-waits-for-right",
            {
                paths["left"]: "complete",
                paths["right"]: "active",
                paths["join"]: "queued",
            },
        )

        right_key = jobs.action(parallel, paths["right"], "success")
        joined = jobs.phase(
            "join-active",
            {
                paths["left"]: "complete",
                paths["right"]: "complete",
                paths["join"]: "active",
            },
        )
        join_key = jobs.action(joined, paths["join"], "success")
        jobs.phase("final", {path: "complete" for path in paths.values()})
        expected = dict.fromkeys(
            (prepare_key, left_key, right_key, join_key), "success"
        )
        checks = jobs.finish(expected, capacity=2)
        check_fork_join(
            jobs.intervals[prepare_key],
            jobs.intervals[left_key],
            jobs.intervals[right_key],
            jobs.intervals[join_key],
            jobs.data / "summary.txt",
        )
        evidence.record_checks(**checks, summary=18, ordering_verified=True)


def check_fork_join(prepare, left, right, join, summary_path):
    require(
        all(classify(prepare, branch) == "separated" for branch in (left, right)),
        "Branch started before preparation exited",
    )
    require(
        all(classify(branch, join) == "separated" for branch in (left, right)),
        "Join started before both branches exited",
    )
    require(summary_path.read_text() == "18\n", "Unexpected fork/join business result")


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
