"""Drive a serving scheduler with real shell commands and an isolated executor."""

import csv
from dataclasses import asdict
import hashlib
import json
import os
from pathlib import Path
import sys
import shlex
from uuid import uuid4

from ..harness.handoff import boot
from ..harness.jobs import Jobs
from ..harness.online import snapshot, write_definition
from ..harness.runtime import EnvironmentBlocked, require, wait_for
from ..harness.security import secure
from ..recovery.inputs import A, OTHER
from ..recovery.operator import call
from ..recovery.receipts import Journal, Ticket, publish
from .executor import SCRIPTS

MATRIX = SCRIPTS / "matrix.csv"


def prepare(evidence, service, groups):
    with MATRIX.open() as f:
        rows = list(csv.DictReader(f))
    require(
        [r["id"] for r in rows] == [f"C{i:02}" for i in range(1, 17)],
        "Cancellation matrix drift",
    )
    case = evidence.report["case_id"]
    require(
        list(groups) == [r["id"] for r in rows if r["case"] == case],
        "Missing cancellation rows",
    )
    if (service.client_kind, service.transport) not in {
        ("go", "http"),
        ("python", "grpc"),
    }:
        raise EnvironmentBlocked("Use Python/gRPC or Go/HTTP")
    selection = os.environ.get("SCENARIO_CANCEL", "all")
    names = [
        name
        for key, branches in groups.items()
        for name in branches
        if selection in ("all", key, name)
    ]
    if not names:
        raise EnvironmentBlocked("Unknown cancellation selection")
    old = "SCENARIO_S4_" + ("GO" if service.client_kind == "go" else "PY") + "_CLIENT"
    path = Path(os.environ.get(old, ""))
    if (
        not path.is_absolute()
        or not os.access(path, os.X_OK)
        or path.samefile(service.client_bin)
    ):
        raise EnvironmentBlocked(f"Set {old} to the frozen S4 client")
    service.previous = path
    service.variants = names
    secure(evidence, service)
    evidence.write_json(
        "cancel-plan.json",
        dict(
            selection=selection,
            branches=names,
            rows=rows,
            sha256=hashlib.sha256(MATRIX.read_bytes()).hexdigest(),
            prior_client=hashlib.sha256(path.read_bytes()).hexdigest(),
            client=hashlib.sha256(service.client_bin.read_bytes()).hexdigest(),
        ),
    )


def read(path):
    return json.loads(path.read_bytes())


def lines(path):
    if not path.exists():
        return []
    return [
        json.loads(line)
        for line in path.read_bytes().splitlines(keepends=True)
        if line.endswith(b"\n")
    ]


def definitions(root):
    from takler.core import Flow
    from takler.tasks.shell import ShellScriptTask

    source = Flow("source")
    other = Flow("other")
    for flow in (source, other):
        flow.add_parameter(
            dict(
                TAKLER_HOME=str(root),
                SCENARIO_PY=shlex.quote(sys.executable),
                TAKLER_SHELL_JOB_CMD="{{ TAKLER_JOB | shquote }} > {{ TAKLER_JOBOUT | shquote }} 2>&1",
                SCENARIO_ROOT=shlex.quote(str(root)),
                SCENARIO_SPOOL=shlex.quote(str(SCRIPTS / "spool.py")),
            )
        )
    source.add_limit("work", 1)
    task = source.add_task(ShellScriptTask("a", script_path=SCRIPTS / "launch.takler"))
    task.add_in_limit("work")
    task.add_event("ready")
    task.add_meter("step", 0, 10)
    rival = other.add_task(
        ShellScriptTask("competitor", script_path=SCRIPTS / "launch.takler")
    )
    rival.add_in_limit("work", node_path="/source")
    return source, other


class Case:
    def __init__(self, evidence, service, name):
        self.evidence = evidence
        self.service = service
        self.root = evidence.directory / name
        self.root.mkdir(mode=0o700)
        self.directory = self.root / "executor"
        self.directory.mkdir(mode=0o700)
        self.name = name
        self.key = name[:3]
        self.journal = Journal(
            self.root / "journal",
            submitter="local",
            scope=evidence.directory.name + "/" + name,
        )
        self.run_id = str(uuid4())
        self.operation = str(uuid4())
        self.mark("branch", id=self.run_id, name=name)
        self.seq = 0
        self.before = service.generation
        self.target = None
        self.fields = None

    def mark(self, event, **fields):
        with (self.root / "observations.jsonl").open("a") as stream:
            stream.write(json.dumps(dict(kind=event, boot_ns=boot(), **fields)) + "\n")

    def flush(self, fenced=False):
        data = self.journal.snapshot(fenced=fenced)
        publish(self.root / "visible", self.journal.path.read_bytes())
        self.mark(
            "visible", through=data["through"], revision=data["revision"], fenced=fenced
        )

    def start(self):
        service = self.service
        self.flush()
        service.checkpoint = self.root / "state.check"
        service.env["SCENARIO_CONTROL_DIR"] = str(self.root)
        service.server_script = SCRIPTS / "server.py"
        service.expect_recovery = False
        service.recovery = dict(
            scope=self.journal.scope,
            submitter=self.journal.submitter,
            receipt_file=str(self.root / "visible"),
            cancel_directory=str(self.directory),
        )
        service.start()
        config = dict(
            address=service.address,
            cli=str(service.client_bin),
            old=str(service.previous),
        )
        publish(self.root / "receiver.json", json.dumps(config).encode())
        caps = call(service, "capabilities")
        require(
            "cancel" in caps["operations"] and caps["backend"] == "local",
            "Missing cancellation capability",
        )
        self.instance = caps["instance"]
        for flow in definitions(self.root):
            doc = write_definition(
                self.evidence, flow, self.name + "/" + flow.name + ".json"
            )
            service.client("load", str(doc))

    def wait(self, filename):
        wait_for(
            filename,
            lambda: (self.root / filename).exists(),
            timeout=15,
            interval=0.015,
        )
        return read(self.root / filename)

    def recorded(self, kind):
        return [row for row in lines(self.root / "server.jsonl") if row["kind"] == kind]

    def view(self, label):
        self.seq += 1
        nodes = snapshot(
            self.evidence, self.service, f"{self.name}/{self.seq:03d}-{label}"
        )
        task = nodes[A]
        rival = nodes[OTHER]
        limit = nodes["/source"]["groups"]["runtime"]["limit_usage"]["work"]
        state = task["groups"]["runtime"]
        self.mark(
            "view",
            label=label,
            attempt=state["attempt_id"],
            status=task["summary"]["status"],
            job=state["task_id"],
            competitor=rival["groups"]["runtime"]["attempt_id"],
            rival=rival["summary"]["status"],
            value=limit["value"],
            holders=limit["node_paths"],
        )
        return nodes

    def bind(self, task):
        attempt = task["groups"]["runtime"]["attempt_id"]
        self.target = Ticket(
            A, task["summary"]["definition_generation"], attempt or str(uuid4())
        )
        self.fields = dict(
            instance=self.instance,
            operation=self.operation,
            path=A,
            generation=self.target.generation,
            attempt=self.target.attempt,
            reason="controlled withdrawal " + self.name,
        )
        self.mark(
            "target",
            identity=asdict(self.target),
            operation=self.operation,
            instance=self.instance,
        )

    def begin(self, *, rival=True):
        if self.key == "C01":
            self.service.client("suspend", A)
        self.service.client("begin", "source")
        if self.key == "C02":
            self.wait("waiting")
        elif self.name in ("C03-before", "C03-failed"):
            self.wait("creating")
        elif self.name == "C03-after":
            self.wait("created_wait")

        def ready():
            nodes = self.view("initial")
            return (
                nodes
                if self.key == "C01" or nodes[A]["summary"]["status"] == "submitted"
                else None
            )

        nodes = wait_for("initial state", ready, timeout=12)
        self.bind(nodes[A])
        if self.key == "C01":
            require(
                nodes[A]["summary"]["status"] == "queued"
                and not nodes[A]["groups"]["runtime"]["attempt_id"],
                "Unexpected attempt",
            )
            return
        if rival:
            self.service.client("begin", "other")
        if self.key not in ("C02", "C03"):
            self.submitted()
        self.held("before")

    def submitted(self):
        ticket = self.target.attempt
        self.wait(ticket + "/returned")
        rows = wait_for(
            "command callback",
            lambda: [
                x for x in self.recorded("command_exit") if x["attempt"] == ticket
            ],
            timeout=8,
            interval=0.02,
        )
        require(
            len(rows) == 1
            and rows[0]["started"]
            and rows[0]["successful"]
            and rows[0]["released"],
            "Missing submit exit or local slot",
        )
        require(
            self.wait(ticket + "/binding")["attempt_id"] == ticket, "Wrong submission"
        )
        self.mark("spooled", attempt=ticket)

    def held(self, label, active=None):
        nodes = self.view(label)
        task = nodes[A]
        state = task["groups"]["runtime"]
        require(
            state["attempt_id"] == self.target.attempt
            and task["summary"]["definition_generation"] == self.target.generation
            and task["summary"]["status"] in ("submitted", "active")
            and not nodes[OTHER]["groups"]["runtime"]["attempt_id"],
            "Lost attempt or early competitor",
        )
        if active is not None:
            require(
                bool(state["task_id"]) == active
                and (task["summary"]["status"] == "active") == active,
                "Unexpected Init state",
            )
        Jobs.usage(nodes, "/source", [A])
        return nodes

    def cancel(self, *, expected=0, **changes):
        result = call(
            self.service, "cancel", expected=expected, **{**self.fields, **changes}
        )
        self.mark("cancel", result=result)
        if not expected:
            require(
                result["operation"] == self.operation
                and result["session"] == self.instance,
                "Unrelated cancellation",
            )
        return result

    def lookup(self, phase, expected=0):
        def poll():
            response = call(
                self.service, "operation", expected=expected, operation=self.operation
            )
            self.mark("lookup", result=response)
            require(
                response["operation"] == self.operation
                and response.get("session") == self.instance,
                "Operation not linked to the original request",
            )
            return response if response["phase"] == phase else None

        return wait_for(phase, poll, timeout=15, interval=0.12)

    def verdict(self, phase, expected=0):
        wait_for(
            "durable " + phase,
            lambda: any(
                x["operation"] == self.operation and x["phase"] == phase
                for x in self.recorded("persisted")
            ),
            timeout=12,
            interval=0.05,
        )
        return self.lookup(phase, expected)

    def competitor(self, expected):
        def check():
            nodes = self.view("competitor")
            return nodes if nodes[OTHER]["summary"]["status"] == "complete" else None

        nodes = wait_for("competitor completion", check, timeout=15, interval=0.12)
        Jobs.usage(nodes, "/source", [])
        require(nodes[A]["summary"]["status"] == expected, "Wrong terminal state")
        attempt = nodes[OTHER]["groups"]["runtime"]["attempt_id"]
        require(
            attempt and self.wait(attempt + "/product")["attempt"] == attempt,
            "Missing real competitor",
        )
        self.wait(attempt + "/returned")
        wait_for(
            "competitor callback",
            lambda: any(
                x["attempt"] == attempt and x["successful"] and x["released"]
                for x in self.recorded("command_exit")
            ),
            timeout=6,
            interval=0.02,
        )
        return nodes
