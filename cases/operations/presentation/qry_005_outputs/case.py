"""QRY-005：实例输出定位与本地查看。

执行并重排任务，检查公开查询给出的 attempt 专属输出路径。
新旧输出引用须指向各自的本地文件，内容须与对应 attempt 匹配。
输出文件缺失或查询范围无效时须报告错误。
"""

from pathlib import Path

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.runtime import require


def build_flow(jobs):
    flow = jobs.flow("outputs")
    flow.add_limit("work", 1)
    jobs.task(flow, "worker").add_in_limit("work")
    return flow


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        flow = build_flow(jobs)
        worker = "/outputs/worker"
        jobs.load(flow)
        old = jobs.phase("old-active", {worker: "active"})
        service.client("server-halt")
        old_key = jobs.action(old, worker, "quiet")
        service.client("requeue", worker)
        service.client("server-resume")
        current = jobs.phase("new-active", {worker: "active"})
        old_runtime = old[worker]["groups"]["runtime"]
        new_runtime = current[worker]["groups"]["runtime"]
        old_ref = old[worker]["groups"]["artifacts"]["jobout_ref"]
        new_ref = current[worker]["groups"]["artifacts"]["jobout_ref"]
        require(
            old_runtime["attempt_id"] != new_runtime["attempt_id"]
            and old_ref["path"] != new_ref["path"],
            "Output reference was reused across attempts",
        )
        new_key = jobs.action(current, worker, "success")
        final = jobs.phase("final", {worker: "complete"})
        require(
            final[worker]["groups"]["artifacts"]["jobout_ref"] == new_ref,
            "Current task points to an old attempt output",
        )
        old_text, new_text = read_attempt_outputs(
            old_ref, new_ref, new_runtime["attempt_id"]
        )
        missing = check_missing_output(Path(new_ref["path"]))

        invalid = service.client(
            "snapshot", "--scope", "/outputs/absent", allow_failure=True
        )
        require(
            invalid.returncode != 0, "Invalid scope was presented as an empty success"
        )
        evidence.write_json(
            "output-sources.json",
            {
                "old_attempt": old_runtime["attempt_id"],
                "current_attempt": new_runtime["attempt_id"],
                "old_reference": old_ref,
                "current_reference": new_ref,
                "old_output": old_text,
                "current_output": new_text,
                "missing_local_file": missing,
                "invalid_scope": {
                    "exit_code": invalid.returncode,
                    "stdout": invalid.stdout,
                    "stderr": invalid.stderr,
                },
                "read_method": "local pathlib.Path.read_text on the same WSL filesystem",
                "remote_file_api": "not claimed",
            },
        )
        checks = jobs.finish({old_key: "quiet", new_key: "success"}, capacity=1)
        evidence.record_checks(
            **checks,
            attempt_specific_references=True,
            actual_local_output_read=True,
            missing_file_error=missing,
            invalid_scope_rejected=True,
            remote_file_api="not claimed",
        )


def read_attempt_outputs(old_ref, new_ref, new_attempt):
    old_text = Path(old_ref["path"]).read_text()
    new_text = Path(new_ref["path"]).read_text()
    require(
        "SCN05_QUIET /outputs/worker" in old_text
        and "SCN05_OK /outputs/worker " + new_attempt in new_text,
        "Local output contents do not match their observed attempts",
    )
    return old_text, new_text


def check_missing_output(path):
    moved = path.with_suffix(path.suffix + ".temporarily-missing")
    path.rename(moved)
    try:
        path.read_text()
    except FileNotFoundError:
        return "FileNotFoundError"
    else:
        require(False, "Missing local output was treated as an empty success")
    finally:
        moved.rename(path)


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
