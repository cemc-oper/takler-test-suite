"""EXE-001：单任务真实执行。

部署并开始一个真实的本地 Shell 任务，通过公开快照和作业产物核对执行。
流程与任务须进入 complete，只有一次 attempt、一份业务标记和两次成功的 child 回报。
作业进程须退出，最终 checkpoint 须保存相同的 attempt 和完成状态。
"""

import json
import stat
import subprocess
from importlib.metadata import version
from pathlib import Path

import takler
from takler.core import Flow, NodeStatus
from takler.serialization import export_definition
from takler.tasks.shell import ShellScriptTask

from takler_test_suite.harness.runtime import require, wait_for

FLOW = "/test"
TASK = "/test/t1"


def build_flow(home, script):
    flow = Flow("test")
    flow.add_parameter("TAKLER_HOME", str(home))
    flow.add_parameter(
        "TAKLER_SHELL_JOB_CMD",
        "{{ TAKLER_JOB | shquote }} 1> {{ TAKLER_JOBOUT | shquote }} 2>&1",
    )
    task = flow.add_task(ShellScriptTask("t1"))
    task.add_parameter("TAKLER_SCRIPT", str(script))
    return flow


def run(evidence, service):
    home = evidence.directory
    record_takler_build(evidence)
    flow = build_flow(home, Path(__file__).with_name("task.takler"))
    definition = export_definition(flow)
    require(definition.schema_version == 1, "Unexpected definition version")
    target = home / "definition.json"
    target.write_text(definition.model_dump_json(indent=2) + "\n")

    response = service.client("server-status")
    status = json.loads(response.stdout)
    require(status["status"] == "running", "Fresh service must be running")
    service.client("load", str(target))
    loaded = snapshot(service)
    nodes = loaded["nodes_by_path"]
    require(set(nodes) == {FLOW, TASK}, "Loaded tree differs from definition")
    require(
        all(node["summary"]["status"] == "unknown" for node in nodes.values())
        and not nodes[FLOW]["groups"]["runtime"]["begun"],
        "Loaded flow must be idle before begin",
    )
    evidence.write_json("loaded.json", loaded)
    service.client("begin", "test")

    final = wait_for(
        "flow and task to complete", lambda: completed_snapshot(service), timeout=30
    )
    evidence.write_json("complete.json", final)
    groups = final["nodes_by_path"][TASK]["groups"]
    runtime = groups["runtime"]
    attempt, pid = runtime["attempt_id"], runtime["task_id"]
    require(attempt and pid and runtime["try_no"] == 1, "Expected one real attempt")
    require(
        runtime["started_at"] and runtime["ended_at"],
        "Missing child lifecycle timestamps",
    )
    output = check_job_artifacts(home, groups["artifacts"], attempt)
    wait_for("the task process to exit", lambda: job_exited(pid), timeout=5)

    service.stop()
    saved = json.loads(service.checkpoint.read_bytes())
    mode = stat.S_IMODE(service.checkpoint.stat().st_mode)
    check_checkpoint(saved, mode, attempt)
    evidence.record_checks(
        attempt=attempt,
        task_pid=pid,
        try_no=1,
        child_successes=2,
        marker="SCN01_OK",
        output=str(output.relative_to(home)),
        task_exited=True,
        checkpoint_version=3,
    )


def record_takler_build(evidence):
    source = Path(takler.__file__).resolve()
    evidence.report["takler"] = {
        "package_version": version("takler"),
        "module": str(source),
    }
    if source.parent.parent.name == "src":
        checkout = source.parent.parent.parent
        revision = subprocess.run(
            ["git", "-C", str(checkout), "rev-parse", "HEAD"],
            text=True,
            capture_output=True,
            timeout=3,
        )
        if revision.returncode == 0:
            evidence.report["takler"]["revision"] = revision.stdout.strip()


def snapshot(service):
    return json.loads(
        service.client(
            "snapshot", "--scope", FLOW, "--fields", "summary,runtime,artifacts"
        ).stdout
    )


def completed_snapshot(service):
    view = snapshot(service)
    nodes = view["nodes_by_path"]
    require(nodes[TASK]["summary"]["status"] != "aborted", "Shell task aborted")
    return (
        view
        if all(node["summary"]["status"] == "complete" for node in nodes.values())
        else None
    )


def check_job_artifacts(home, artifacts, attempt):
    job = Path(artifacts["job_ref"]["path"])
    output = Path(artifacts["jobout_ref"]["path"])
    require(
        (job, output)
        == (home / "test" / f"t1.job{attempt}", home / "test" / f"t1.{attempt}")
        and set((home / "test").glob("t1.*")) == {job, output},
        "Expected exactly one job script and output for the recorded attempt",
    )
    lines = output.read_text().splitlines()
    require(
        lines.count("SCN01_OK") == 1 and lines.count("received: success") == 2,
        "Expected one business marker and two successful child reports",
    )
    return output


def job_exited(pid):
    try:
        state = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
    except FileNotFoundError:
        return True
    return state == "Z"


def check_checkpoint(saved, mode, attempt):
    stored = saved["runtime"]["nodes"]
    require(
        saved["format_version"] == 3
        and mode == 0o600
        and stored[FLOW]["begun"]
        and all(
            NodeStatus(stored[path]["state"]["status"]) == NodeStatus.complete
            for path in (FLOW, TASK)
        )
        and stored[TASK]["attempt_id"] == attempt,
        "Final checkpoint does not match completed runtime",
    )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
