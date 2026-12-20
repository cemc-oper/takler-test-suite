"""Cross two complete Monitor installations and verify the recovery boundary."""

import argparse
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import subprocess
import sys
from types import SimpleNamespace
from uuid import uuid4

from ..harness.jobs import Jobs
from ..harness.monitoring.compatibility import (
    CELLS,
    IDENTIFY,
    audit,
    build_paths,
    monitor_pair,
    configure,
    run_query,
)
from ..harness.monitoring.compatibility_wire import strict, terminal, tree, v1
from ..harness.monitoring.qualification import digest
from ..harness.online import snapshot, write_definition
from ..harness.recovery import checkpoint, recovered, status
from ..harness.runner import execute
from ..harness.runtime import require
from ..harness.security import assert_no_secrets, denied, private_secret, without_config
from ..paths import ROOT, SOURCE_DIR
from .baseline import REFERENCE
from .inputs import A, B, OTHER, Source, install, private_root
from .local import submit
from .matrix import child
from .operator import approve, call, inventory, resume
from .receipts import Journal


def versions(legacy, current):
    paths = build_paths(legacy)
    paths["old"].update(
        python=legacy / "env/bin/python", monitor=legacy / "monitor_probe"
    )
    paths["new"]["python"] = current
    return paths


def identify(tools):
    result = {}
    for label, paths in tools.items():
        python = paths["python"]
        binaries = dict(
            paths,
            server_entry=python.with_name("takler-server"),
            client_entry=python.with_name("takler-client-py"),
        )
        require(
            all(p.is_absolute() and os.access(p, os.X_OK) for p in binaries.values()),
            "Missing paired command",
        )
        doc = json.loads(
            subprocess.check_output(
                [python, "-IB", "-c", IDENTIFY], text=True, timeout=15
            )
        )
        doc["binaries"] = {
            k: dict(path=str(v), sha256=digest(v)) for k, v in binaries.items()
        }
        result[label] = doc
    verify_builds(result)
    return result


def verify_builds(result):
    """Tie the control to archived hashes, including all three Go entry points."""
    old, new = result["old"], result["new"]
    reference = REFERENCE["sha256"]
    require(
        old["api"] == 9
        and new["api"] == 10
        and monitor_pair(old)
        and monitor_pair(new)
        and old["recovery"] is False
        and new["recovery"] is True
        and all(old[k] == reference[k] for k in ("service", "client", "native")),
        "Wrong release pair",
    )
    for key, package in {"cli": "go", "probe": "query", "monitor": "monitor"}.items():
        require(
            old["binaries"][key]["sha256"] == reference[package]
            and new["binaries"][key]["sha256"] != reference[package],
            "Reused or changed control binary",
        )


def unsupported(service, target):
    decision = dict(operation=str(uuid4()), session=str(uuid4()), revision="e" * 64)
    before = status(service.evidence, service, "before-unsupported")
    begin = len(audit(service))
    for name, fields in {
        "capabilities": {},
        "inspect": {},
        "confirm": dict(**decision, evidence="c" * 64, manifest="d" * 64),
        "resolve": dict(**decision, item="c" * 64, proof="d" * 64, action="complete"),
        "operation": dict(operation=decision["operation"]),
        "cancel": dict(
            operation=decision["operation"],
            path=A,
            instance=decision["session"],
            generation=target.generation,
            attempt=target.attempt,
            reason="compatibility probe",
        ),
    }.items():
        result = call(service, name, expected=13, **fields)
        require(result["code"] == "unsupported", "Unsupported operation misclassified")
    require(
        before == status(service.evidence, service, "after-unsupported"),
        "Unsupported request changed service state",
    )
    require(
        not any(
            r["command"]
            in {
                "run",
                "requeue",
                "force",
                "server_resume",
                "server_halt",
                "abort",
                "complete",
            }
            for r in audit(service)[begin:]
        ),
        "Unsupported request triggered a fallback write",
    )


def authenticate(service, raw):
    evidence = service.evidence
    password = json.loads(raw)["secrets"]["job_passwords"][A]["password"]
    for key, fields in {
        "missing": {},
        "wrong": dict(
            TAKLER_SECRET_FILE=str(service.directory / "security/wrong.secret")
        ),
        "job": dict(TAKLER_PASS=password, TAKLER_NAME=A),
    }.items():
        result = service.client(
            "recovery",
            "inspect",
            env=dict(without_config(service), **fields),
            allow_failure=True,
        )
        denied(evidence, result, "denied-" + key)
        require(
            not result.stdout.strip() and password not in result.stderr,
            "Private data exposed",
        )
    require(
        call(service, "inspect", cursor="9999.1.invalid", expected=15)["code"]
        == "invalid_cursor",
        "Out-of-bounds page accepted",
    )


def verify_new(service, raw):
    view = inventory(service)
    require(
        not view["approved"]
        and not view["unresolved"]
        and len(view["entries"]) == 1
        and view["entries"][0]["reason"] == "live",
        "Unexpected original attempt",
    )
    authenticate(service, raw)
    options = {
        key: view[key] for key in ("session", "revision", "manifest", "evidence")
    }
    for key, invalid in [("session", str(uuid4())), ("revision", "f" * 64)]:
        reply = call(
            service,
            "confirm",
            expected=33,
            operation=str(uuid4()),
            **{**options, key: invalid},
        )
        require(reply["code"] == "stale_" + key, "Stale view accepted")
    resume(service, held=True)
    result = approve(service, view)
    require(
        call(service, "confirm", operation=result["operation"], **options) == result
        and call(service, "operation", operation=result["operation"]) == result,
        "Approval replay changed",
    )
    resume(service)
    return "approved"


def restore(evidence, service, cell):
    service.stop()
    root = evidence.directory
    journal = Journal(root / "history", scope=root.name, submitter="local")
    with closing(Source(root, service.grpc_port)) as seed:
        target = seed.begin()
        with submit(journal, target) as job:
            seed.a.init(job.job)
            raw = seed.save()
            journal.snapshot(fenced=True)
            service.checkpoint = install(root / "inputs", "primary", raw)
            if cell.server == "new":
                service.recovery = dict(
                    scope=journal.scope,
                    submitter=journal.submitter,
                    receipt_file=str(journal.path),
                )
                service.expect_recovery = True
            service.start()
            _, reference = checkpoint(
                evidence,
                service.checkpoint,
                "source",
                {A: "active", B: "queued", OTHER: "queued"},
            )
            recovered(evidence, service, reference)
            if cell.server == "old" and cell.client == "new":
                unsupported(service, target)
            if cell.server == "new":
                resume(service, held=True)
            child(
                service,
                raw,
                "init",
                "--task-id",
                job.job,
                secret="wrong",
                success=False,
            )
            child(
                service,
                raw,
                "init",
                "--task-id",
                job.job,
                attempt=str(uuid4()),
                success=False,
            )
            child(service, raw, "init", "--task-id", job.job)
            child(service, raw, "meter", "--meter-name", "step", "--meter-value", "7")
            for path in (B, OTHER):
                service.client("suspend", path)
            if cell.server == "new" and cell.client == "new":
                disposition = verify_new(service, raw)
            elif cell.server == "old":
                resume(service)
                disposition = "unsupported" if cell.client == "new" else "legacy"
            else:
                resume(service, held=True)
                disposition = "blocked"
            nodes = snapshot(evidence, service, "before-complete")
            state = nodes[A]["groups"]["runtime"]
            require(
                job.alive()
                and state["task_id"] == job.job
                and state["attempt_id"] == target.attempt
                and state["meter_values"]["step"] == 7,
                "Changed binding",
            )
            Jobs.usage(nodes, "/source", [A])
            job.finish("complete")
            child(service, raw, "complete")
            child(service, raw, "abort", "--reason", "late", success=False)
            after = snapshot(evidence, service, "completed")
            Jobs.usage(after, "/source", [])
            require(
                after[A]["summary"]["status"] == "complete"
                and all(
                    not after[p]["groups"]["runtime"]["attempt_id"] for p in (B, OTHER)
                ),
                "Late report or early dispatch",
            )
            if disposition == "blocked":
                resume(service, held=True)
            journal.snapshot(fenced=True)
            service.stop()
            log = (service.directory / "audit.jsonl").read_text()
            password = json.loads(raw)["secrets"]["job_passwords"][A]["password"]
            assert_no_secrets(evidence, log)
            require(
                password not in log
                and target.ticket not in log
                and str(journal.path) not in log,
                "Leaked identity",
            )
    return disposition


def cross(directory, cell, tools):

    class Entry:
        @staticmethod
        def prepare(evidence, service):
            configure(service, cell, tools)
            evidence.report["compatibility"] = cell.name

        @staticmethod
        def run(evidence, service):
            require(
                status(evidence, service, "new")["status"] == "running",
                "Unexpected new service",
            )
            service.client("load", str(write_definition(evidence, tree())))
            v1(evidence, service)
            # The S4 environment has no installed suite. Only add our probe
            # package to the reader process, never the scheduler checkout.
            service.env["PYTHONPATH"] = str(SOURCE_DIR)
            try:
                require(
                    strict(evidence, service, cell, tools, legacy=False) == "full",
                    "Missing Monitor",
                )
            finally:
                del service.env["PYTHONPATH"]
            if cell.language == "python":
                asyncio.run(terminal(evidence, service, False))
            result = restore(evidence, service, cell)

            if cell.server == cell.client == "new":
                from ..cancellation.matrix import run_matrix

                service.variants = ["C09", "C12-stale"]
                service.previous = (
                    tools["old"]["cli"]
                    if cell.language == "go"
                    else tools["old"]["python"].with_name("takler-client-py")
                )
                run_matrix(evidence, service)
                outcomes = json.loads((evidence.directory / "matrix.json").read_bytes())
                require(
                    {k: v["outcome"] for k, v in outcomes.items()}
                    == {"C09": "terminate", "C12-stale": "refused"},
                    "Missing cancellation evidence",
                )
                for key, n in (("C09", 1), ("C12-stale", 0)):
                    base = evidence.directory / key
                    rows = [
                        json.loads(x)
                        for x in (base / "server.jsonl").read_text().splitlines()
                    ]
                    require(
                        sum(r["kind"] == "call" for r in rows) == n
                        and len(list((base / "executor").glob("*.request"))) == n,
                        "Unexpected external calls",
                    )
            evidence.record_checks(
                mode="full",
                tui="full" if cell.language == "python" else None,
                child="complete",
                recovery=result,
                **evidence.report.get("checks", {}),
            )
            assert_no_secrets(evidence, (service.directory / "audit.jsonl").read_text())

    return execute(
        SimpleNamespace(id="WIRE"),
        "local",
        directory,
        cell.transport,
        cell.language,
        entry=Entry,
    )


def tls(directory, cell, tools):
    """Verify operator TLS, a rejected credential, and revocation after approval."""
    require(cell.server == cell.client == "new", "TLS requires the operator API")

    class Entry:
        @staticmethod
        def prepare(evidence, service):
            configure(service, cell, tools, tls=True)
            evidence.report["compatibility"] = cell.name
            journal = Journal(
                evidence.directory / "history",
                scope=evidence.directory.name,
                submitter="local",
            )
            journal.snapshot(fenced=True)
            service.recovery = dict(
                scope=journal.scope,
                submitter=journal.submitter,
                receipt_file=str(journal.path),
            )

        @staticmethod
        def run(evidence, service):
            service.stop()
            service.expect_recovery = True
            service.start()
            root = service.directory / "security"
            view = inventory(service)
            require(
                not view["total"] and not view["unresolved"] and not view["approved"],
                "Expected an empty guarded session",
            )
            command = ("recovery", "inspect")
            before = len(audit(service))
            untrusted = dict(
                service.env, TAKLER_TLS_CA_FILE=str(root / "untrusted.crt")
            )
            result = service.client(*command, env=untrusted, allow_failure=True)
            denied(evidence, result, "untrusted", connection=True)
            assert_no_secrets(evidence, result.stdout, result.stderr)
            require(
                not result.stdout and len(audit(service)) == before,
                "Untrusted transport reached the operator",
            )
            decision = approve(service, view)
            current = Path(service.env["TAKLER_SECRET_FILE"])
            old = root / "retired.secret"
            old.write_bytes(current.read_bytes())
            old.chmod(0o600)
            replacement = root / "next.secret"
            replacement.write_text(private_secret(evidence, "replacement") + "\n")
            replacement.chmod(0o600)
            replacement.replace(current)
            resume(service, held=True)
            rejected = service.client(
                *command,
                env=dict(service.env, TAKLER_SECRET_FILE=str(old)),
                allow_failure=True,
            )
            denied(evidence, rejected, "retired")
            assert_no_secrets(evidence, rejected.stdout, rejected.stderr)
            current_view = inventory(service)
            require(
                not current_view["approved"]
                and not rejected.stdout
                and current_view["session"] == decision["session"],
                "Approval survived rotation",
            )
            fresh = approve(service, current_view)
            require(fresh["operation"] != decision["operation"], "Reused approval")
            resume(service)
            service.stop()
            assert_no_secrets(evidence, (service.directory / "audit.jsonl").read_text())
            evidence.record_checks(
                trusted=True,
                revoked=True,
                new_approval=True,
                tls_exit=result.returncode,
                retired_exit=rejected.returncode,
            )

    return execute(
        SimpleNamespace(id="TLS"),
        "local",
        directory,
        cell.transport,
        cell.language,
        entry=Entry,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--legacy-dir", type=Path, required=True)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--current", type=Path, default=Path(sys.executable).absolute())
    parser.add_argument("--cell", choices=CELLS)
    parser.add_argument("--case", choices=("QRY-002", "QRY-003", "WIRE", "TLS"))
    args = parser.parse_args()
    os.umask(0o077)
    tools = versions(args.legacy_dir.resolve(), args.current)
    root = private_root(args.runs_dir)
    if args.cell:
        cell = CELLS[args.cell]
        require(
            Path(sys.executable).absolute() == tools[cell.client]["python"],
            "Wrong client interpreter",
        )
        require(args.case, "Choose a case")
        if args.case == "TLS":
            return tls(root, cell, tools)
        return (
            cross(root, cell, tools)
            if args.case == "WIRE"
            else run_query(root, cell, tools, args.case)
        )
    require(not any(root.iterdir()), "New private directory required")
    before = identify(tools)
    (root / "builds.json").write_text(json.dumps(before, indent=2))
    results = {}
    for case in ("QRY-002", "QRY-003", "WIRE", "TLS"):
        for label, cell in CELLS.items():
            if case == "TLS" and not cell.server == cell.client == "new":
                continue
            target = root / case / label
            target.mkdir(parents=True, mode=0o700)
            argv = [
                str(tools[cell.client]["python"]),
                "-B",
                "-m",
                __spec__.name,
                "--runs-dir",
                str(target),
                "--legacy-dir",
                str(args.legacy_dir.resolve()),
                "--current",
                str(args.current),
                "--cell",
                label,
                "--case",
                case,
            ]
            with (target / "process.log").open("wb") as log:
                code = subprocess.run(
                    argv,
                    cwd=ROOT,
                    env=dict(os.environ, PYTHONPATH=str(SOURCE_DIR)),
                    stdout=log,
                    stderr=subprocess.STDOUT,
                ).returncode
            (target / "exit.json").write_text(json.dumps(dict(returncode=code)))
            results[case + "-" + label] = code
            print(case, label, code, flush=True)
            (root / "exit.json").write_text(json.dumps(results, indent=2))
    require(before == identify(tools), "Release changed")
    return int(any(results.values()))


if __name__ == "__main__":
    raise SystemExit(main())
