"""TIM-002：当前循环与轮次身份。

用真实作业验证 RepeatDate 的三轮日期和执行身份。
三个日期值须按预期顺序出现，每轮拥有不同的 attempt，try_no 均为 1，
且第三轮结束后不出现额外执行。
"""

from takler.core import RepeatDate

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require
from takler_test_suite.paths import ASSETS


def write_repeat_script(directory):
    source = ASSETS / "controlled.takler"
    script = directory / "repeat.takler"
    script.write_text(
        source.read_text().replace(
            "{{ BODY }}",
            "printf '%s\\n' '{{ RUN_DATE }}' > \"$TAKLER_ATTEMPT_ID.date\"",
        )
    )
    return script


def build_flow(jobs, script):
    flow = jobs.flow("repeated")
    daily = flow.add_container("daily")
    daily.add_repeat(RepeatDate("RUN_DATE", 20260101, 20260103))
    jobs.task(daily, "work", script=script)
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        script = write_repeat_script(evidence.directory)
        flow = build_flow(jobs, script)
        path, owner = "/repeated/daily/work", "/repeated/daily"
        jobs.load(flow)
        expected = {}
        attempts, values, try_numbers = [], [], []
        for value in (20260101, 20260102, 20260103):
            nodes = jobs.phase(f"round-{value}-active", {path: "active"})
            runtime = nodes[path]["groups"]["runtime"]
            current = nodes[owner]["groups"]["runtime"]["repeat_value"]
            require(current == value, "Unexpected current RepeatDate value")
            attempt = runtime["attempt_id"]
            require(attempt not in attempts, "RepeatDate reused an attempt")
            written_date = (jobs.data / f"{attempt}.date").read_text()
            require(
                written_date == f"{value}\n",
                "Generated repeat variable differs from runtime",
            )
            attempts.append(attempt)
            values.append(current)
            try_numbers.append(runtime["try_no"])
            key = jobs.action(nodes, path, "success")
            expected[key] = "success"

        final = jobs.phase(
            "final", {path: "complete", owner: "complete", "/repeated": "complete"}
        )
        require(
            final[owner]["groups"]["runtime"]["repeat_value"] == 20260103,
            "RepeatDate terminal value changed",
        )
        jobs.hold(
            "repeat-exhausted-no-fourth-job", {path: "complete", owner: "complete"}
        )
        checks = jobs.finish(expected, capacity=1)
        evidence.record_checks(
            **checks,
            repeat_kind="RepeatDate",
            values=values,
            attempts=attempts,
            try_numbers=try_numbers,
            no_extra_round=True,
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
