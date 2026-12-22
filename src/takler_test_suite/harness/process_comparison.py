"""Exercise short installed commands against a real, isolated Shell job."""

import argparse
import json
import os
from pathlib import Path
import shlex
import subprocess
import sys
import time
from types import SimpleNamespace
from unittest.mock import patch
from uuid import uuid4

from .control import password
from .jobs import Jobs
from .runtime import Evidence, LocalService, require
from .security import denied, secure
from ..recovery.inputs import private_root

ENTRY = Path(__file__).with_name("cost_command.py").resolve()
NODE = "/short/worker"


def now():
    return time.clock_gettime_ns(time.CLOCK_MONOTONIC_RAW)


def arguments(launcher, folder, label, *args):
    return [
        sys.executable,
        "-ISB",
        str(launcher),
        str(folder / f"{label}-usage.json"),
        sys.executable,
        "-IB",
        str(ENTRY),
        str(folder / f"{label}-modules.json"),
        "cli",
        *args,
    ]


def run(launcher, service, label, *args, **env):
    process = subprocess.run(
        arguments(launcher, service.directory, label, *args),
        cwd=service.directory,
        env={**service.env, **env},
        capture_output=True,
        text=True,
        timeout=30,
    )
    if label == "reject":
        denied(service.evidence, process, label)
    else:
        process.check_returncode()
        service.evidence.write_json(label + ".json", json.loads(process.stdout))


def child_script(launcher, folder):
    script = folder / "child"
    cases = []
    for label in ("init", "meter", "complete"):
        cmd = shlex.join(arguments(launcher, folder, label))
        cases.append(f'{label}) exec {cmd} "$@" ;;')
    script.write_text(
        "#!/bin/sh\nset -eu\ncase $1 in\n" + "\n".join(cases) + "\n*) exit 2 ;;\nesac\n"
    )
    script.chmod(0o700)
    return script


def job(launcher, evidence, service):
    with Jobs(evidence, service) as jobs:
        with patch.object(
            service, "client_bin", child_script(launcher, evidence.directory)
        ):
            flow = jobs.flow("short")
        flow.add_limit("work", 1)
        task = jobs.task(flow, "worker")
        task.add_in_limit("work")
        task.add_meter("step", min_value=0, max_value=100)
        jobs.load(flow)
        initial = jobs.phase("active", {NODE: "active"})
        current = initial[NODE]["groups"]["runtime"]
        attempt = current["attempt_id"]
        Jobs.usage(initial, "/short", [NODE])
        wrong = str(uuid4())
        run(
            launcher,
            service,
            "reject",
            "complete",
            "--node-path",
            NODE,
            TAKLER_NAME=NODE,
            TAKLER_ATTEMPT_ID=wrong,
            TAKLER_PASS=password(initial, NODE),
        )
        held = jobs.view("held")
        require(
            held[NODE]["groups"]["runtime"] == current
            and held[NODE]["summary"]["status"] == "active",
            "Rejected report changed the task",
        )
        Jobs.usage(held, "/short", [NODE])
        jobs.action(held, NODE, "meter:50")
        mid = jobs.view("meter")
        state = mid[NODE]["groups"]["runtime"]
        require(
            state["meter_values"] == {"step": 50} and state["attempt_id"] == attempt,
            "Unconfirmed meter",
        )
        key = jobs.action(mid, NODE, "success")
        final = jobs.phase("terminal", {NODE: "complete"})
        Jobs.usage(final, "/short", [])
        require(
            final[NODE]["groups"]["runtime"]["attempt_id"] == attempt, "Changed attempt"
        )
        receipt = jobs.finish({key: "success"}, capacity=1)
        require(receipt["child_successes"] == {key: 3}, "Unexpected child responses")
    return dict(attempt=attempt, wrong_attempt=wrong, **receipt)


def sample(pid):
    root = Path("/proc") / str(pid)
    stat = (root / "stat").read_text().rsplit(")", 1)[1].split()
    peak = next(
        line
        for line in (root / "status").read_text().splitlines()
        if line.startswith("VmHWM:")
    )
    return dict(
        pid=pid,
        cpu_s=(int(stat[11]) + int(stat[12])) / os.sysconf("SC_CLK_TCK"),
        rss_kib=int(peak.split()[1]),
    )


def exercise(folder, transport, launcher):
    evidence = Evidence(private_root(folder), SimpleNamespace(id="short"), "local")
    evidence.report.update(client="python", transport=transport)
    service = LocalService(evidence)
    secure(evidence, service)
    try:
        try:
            begin = now()
            service.start()
            ready = now()
            memory = sample(service.process.pid)
            evidence.write_json(
                "ready.json",
                dict(begin=begin, end=ready, wall_ns=ready - begin, **memory),
            )
            run(launcher, service, "status", "server-status", *service.address)
            receipt = job(launcher, evidence, service)
            evidence.record_checks(**receipt)
        finally:
            service.stop()
        require(evidence.report["cleanup"]["cleanup_verified"], "Unverified cleanup")
    except BaseException as exc:
        evidence.finish("failed", type(exc).__name__)
        raise
    evidence.finish("passed")
    return evidence.directory


def review(directory, installation, transport):
    """Recount per-command receipts and the independent kernel exit."""
    from ..recovery.delivery import intervals
    from .benchmark_install import check_short

    def read(name):
        return json.loads((directory / f"{name}.json").read_bytes())

    report = read("report")
    life = read("service-1-lifecycle")
    ready = read("ready")
    probe = installation["probe"]
    require(
        report["run_id"] == directory.name
        and report["result"] == "passed"
        and report["transport"] == transport
        and report["client"] == "python"
        and len(report["server_history"]) == len(report["cleanup_history"]) == 1
        and report["cleanup"]["cleanup_verified"]
        and ready["pid"] == life["pid"] == report["server"]["pid"]
        and ready["wall_ns"] == ready["end"] - ready["begin"] > 0
        and life["passed"]
        and life["port_free"]
        and life["process_gone"]
        and not life["forced"]
        and life["returncode"] == 0
        and Path(life["program"])
        == Path(probe["program"]["path"]).with_name("takler-server")
        and life["native_sha256"]
        == probe["packages"]["takler_core_native"]["library"]["sha256"]
        and read("status")["status"] == "running"
        and read("status")["flag"] == 0,
        "Service or first command differs",
    )
    checks = report["checks"]
    attempt = checks["attempt"]
    wrong = checks["wrong_attempt"]
    key = Jobs.key(NODE, attempt)
    journal = read("process-intervals")
    bounds, _ = intervals(directory, "short", journal, 1, 1)
    process = journal["intervals"][key]
    data = directory / "data"
    require(
        bool(wrong)
        and attempt != wrong
        and bounds["kernel_upper"] == 1
        and checks["child_successes"] == {key: 3}
        and checks["outcomes"] == {key: "success"}
        and (data / (key + ".cmd1")).read_text().strip() == "meter:50"
        and (data / (key + ".ack1")).exists()
        and (data / (key + ".cmd2")).read_text().strip() == "success"
        and read("reject")["exit_code"] == 1,
        "Wrong external job outcome",
    )
    active = read("active")
    held = read("held")["nodes_by_path"]
    meter = read("meter")["nodes_by_path"]
    final = read("terminal")
    for nodes in (active, held, meter, final):
        worker = nodes[NODE]
        done = nodes is final
        Jobs.usage(nodes, "/short", [] if done else [NODE])
        require(
            worker["summary"]["status"] == ("complete" if done else "active")
            and worker["groups"]["runtime"]["attempt_id"] == attempt,
            "Incorrect worker or slot",
        )
    require(
        active[NODE]["groups"]["runtime"] == held[NODE]["groups"]["runtime"]
        and meter[NODE]["groups"]["runtime"]["meter_values"] == {"step": 50},
        "Inconsistent job state",
    )

    rows = {}
    seen = set()
    previous = life["ready"]["boot_ns"]
    for key, operation, identity in (
        ("status", "server-status", None),
        ("init", "init", attempt),
        ("reject", "complete", wrong),
        ("meter", "meter", attempt),
        ("complete", "complete", attempt),
    ):
        command = read(key + "-modules")
        timing = read(key + "-usage")
        check_short(command, timing, installation, operation, identity)
        require(
            timing["exit"] == int(key == "reject")
            and timing["pid"] not in seen
            and previous
            < command["begin_boot_ns"]
            < command["end_boot_ns"]
            < life["exit"]["boot_ns"]
            and (
                key == "status"
                or process["start_floor_ns"] < command["begin_boot_ns"]
                and command["end_boot_ns"] < process["pidfd_exit"]["boot_ns"]
            ),
            "Missing or reordered command",
        )
        seen.add(timing["pid"])
        rows[key] = timing
        previous = command["end_boot_ns"]
    require(
        len(list(directory.glob("*-usage.json")))
        == len(list(directory.glob("*-modules.json")))
        == len(rows),
        "Repeated command",
    )
    return dict(
        ready=ready,
        commands=rows,
        attempt=attempt,
        job_pid=process["pid"],
        job_elapsed_upper_ns=process["bound_exit_ns"] - process["bound_start_ns"],
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("transport", choices=("grpc", "http"))
    parser.add_argument("launcher", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    print(exercise(args.directory, args.transport, args.launcher.resolve()).name)
