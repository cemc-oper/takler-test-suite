"""Exercise five read-only client lifecycles on an otherwise cancellable job."""

from contextlib import contextmanager
import json
import os
import signal
import subprocess
import sys

from ..harness.runtime import require, wait_for
from ..recovery.inputs import A
from .executor import SCRIPTS

CHECKS = ("close_monitor", "stop_wait", "disconnect", "timeout", "interrupt")


@contextmanager
def caller(case, command, name):
    with (
        (case.root / (name + ".out")).open("wb") as out,
        (case.root / (name + ".err")).open("wb") as err,
    ):
        process = subprocess.Popen(
            command,
            env=case.service.env,
            stdin=subprocess.PIPE,
            stdout=out,
            stderr=err,
            cwd=case.root,
            start_new_session=True,
        )
        try:
            yield process
        finally:
            if process.poll() is None:
                process.kill()
            process.wait(timeout=4)
            process.stdin.close()


def monitoring(case, client):
    service = case.service
    if service.client_kind == "python":
        with client.open_monitor(scope_path="/source") as reader:
            require(
                reader.wait_ready(5).get(A).attempt_id == case.target.attempt,
                "Missing original in monitor",
            )
        return
    command = [
        os.environ["SCENARIO_GO_MONITOR"],
        *service.address,
        "--transport",
        service.transport,
        "--scope",
        "/source",
    ]
    log = case.root / "monitor.out"

    def seen(event):
        return any(
            json.loads(row).get("event") == event
            and (
                event == "closed"
                and json.loads(row)["ok"]
                or json.loads(row).get("state") == "current"
            )
            for row in log.read_bytes().splitlines(keepends=True)
            if row.endswith(b"\n")
        )

    with caller(case, command, "monitor") as child:
        wait_for(
            "Go monitor installation", lambda: seen("update"), timeout=8, interval=0.04
        )
        child.communicate(b"close\n", timeout=8)
        require(
            child.returncode == 0 and seen("closed"), "Monitor was not closed normally"
        )


def disconnect(case):
    service = case.service
    command = [
        service.client_bin,
        "recovery",
        *service.address,
        "operation",
        "--operation",
        case.operation,
    ]
    (case.root / "disconnect").touch()
    try:
        with caller(case, command, "disconnect") as child:
            case.wait("reading")
            child.terminate()
            require(
                child.wait(timeout=4) == -signal.SIGTERM,
                "Reader did not disconnect in flight",
            )
    finally:
        (case.root / "disconnected").touch()
    case.wait("read_finished")


def interrupt(case):
    command = [
        sys.executable,
        "-IB",
        str(SCRIPTS / "wait.py"),
        str(case.root),
        str(case.service.port),
        case.target.generation,
        case.target.attempt,
    ]
    with caller(case, command, "interrupt") as child:
        wait_for(
            "first wait sample",
            lambda: (case.root / "waiting-result").is_file(),
            timeout=8,
            interval=0.025,
        )
        child.send_signal(signal.SIGINT)
        require(
            child.wait(timeout=8) == 130 and (case.root / "interrupted").is_file(),
            "User interrupt did not close waiter",
        )


def read_only(case, job, unit):
    from takler.client import TaklerServiceClient
    from takler.client.results import ResultTarget, wait_for_result

    class StopWait(Exception):
        pass

    def stop(_):
        raise StopWait

    service = case.service
    client = TaklerServiceClient(
        host="127.0.0.1",
        port=service.port,
        transport_name=service.transport,
        secret_file=service.env["TAKLER_SECRET_FILE"],
        retry_window=0,
    )
    target = ResultTarget(
        "/source", case.target.generation, (A,), attempts={A: case.target.attempt}
    )
    for name in CHECKS:
        before = case.held(name + "-start", True)[A]["groups"]["runtime"]
        if name == "close_monitor":
            monitoring(case, client)
        elif name == "stop_wait":
            try:
                wait_for_result(client, target, timeout=5, on_progress=stop)
            except StopWait:
                pass
            else:
                require(False, "No eligible result sample")
        elif name == "disconnect":
            disconnect(case)
        elif name == "timeout":
            result = wait_for_result(client, target, timeout=0.6, interval=0.05)
            require(
                result.status == "timeout" and result.last,
                "Result wait did not time out normally",
            )
        else:
            interrupt(case)
        require(
            case.held(name + "-end", True)[A]["groups"]["runtime"] == before
            and unit.request() is None
            and job.alive()
            and not case.recorded("call")
            and not case.recorded("persisted"),
            "Read-only client affected the original attempt",
        )
        case.mark("read_only", check=name, attempt=case.target.attempt, unit=job.unit)
