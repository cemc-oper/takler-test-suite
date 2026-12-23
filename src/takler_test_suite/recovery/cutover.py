"""Drive a stopped-source handoff and its reverse on an isolated queue."""

from hashlib import sha256
import json
from pathlib import Path
from uuid import uuid4

from ..cancellation.executor import exited, report, supervised
from ..cancellation.scenario import Case, definitions
from ..harness.jobs import Jobs
from ..harness.online import write_definition
from ..harness.recovery import status
from ..harness.runtime import require, wait_for
from .inputs import A, OTHER
from .local import process_unit
from .matrix import child, entry
from .operator import approve, call, inventory, resolve, resume
from .receipts import Ticket, publish
from .transfer import api as service_api
from .transfer import clone, label, prepare_pair, records, sealed


class Switch(Case):
    def __init__(self, evidence, service, trial, jobs):
        super().__init__(evidence, service, trial.name)
        self.trial = trial
        self.jobs = jobs
        self.settings = dict(
            scope=self.journal.scope,
            submitter=self.journal.submitter,
            receipt_file=str(self.journal.path),
        )
        if trial.cancel:
            self.settings["cancel_directory"] = str(self.directory)
        self.competitor_key = None
        self.original = None
        self.api = self.version = None

    def boot(self, version, path, *, new=False):
        api = service_api(version)
        s = self.service
        require(s.process is None and not s._listeners(), "Concurrent target")
        tools = s.installed[label(version)]
        s.bin = tools["python"].parent
        s.client_bin = (
            tools["cli"] if s.client_kind == "go" else s.bin / "takler-client-py"
        )
        s.env["PATH"] = f"{s.bin}:/usr/bin:/bin"
        s.checkpoint = path
        s.recovery = self.settings if api == 10 else None
        s.expect_recovery = api == 10 and not new
        self.api = api
        self.version = version
        s.start()
        self.mark(
            "boot",
            api=api,
            generation=s.generation,
            slot=path.parent.name,
            new=new,
            **({"release": version} if isinstance(version, str) else {}),
        )
        observed = status(self.evidence, s, f"{self.name}-boot-{s.generation}")
        if not new:
            require(
                observed["status"] == "halted"
                and "recovery" in observed["halt_causes"],
                "New process was not held",
            )
            if api == 10:
                resume(s, held=True)
            return observed["restore_summary"]
        require(observed["status"] == "running", "Initial service was held")

    def stop(self, *, failure=False):
        service = self.service
        path = service.checkpoint
        before = sealed(path.parent)
        if failure:
            service.expected_returncode = 1
            path.parent.chmod(0o500)
        try:
            service.stop()
        finally:
            if failure:
                path.parent.chmod(0o700)
        current = sealed(path.parent)
        require(
            not service._listeners()
            and service.evidence.report["cleanup"]["cleanup_verified"],
            "Unclean stop",
        )
        if failure:
            log = service.directory / f"server-{service.generation}.log"
            require(
                before == current and "final checkpoint failed" in log.read_text(),
                "Lost reliable file or no final failure",
            )
        else:
            require(
                current.get("state.check")
                and current.get("state.check") != before.get("state.check"),
                "No final publication",
            )
        self.journal.snapshot(fenced=True)
        self.mark(
            "stop",
            api=self.api,
            generation=service.generation,
            failure=failure,
            before=before,
            files=current,
        )
        return path

    def release(self):
        if self.api == 10:
            view = inventory(self.service)
            require(not view["unresolved"], "Unresolved release")
            approve(self.service, view)
        resume(self.service)
        self.mark("release", generation=self.service.generation, api=self.api)

    def seed(self):
        s = self.service
        folder = self.root / "source"
        folder.mkdir(mode=0o700)
        self.boot(self.trial.source, folder / "state.check", new=True)
        publish(
            self.root / "receiver.json",
            json.dumps(
                dict(address=s.address, old=str(s.client_bin), cli=str(s.client_bin))
            ).encode(),
        )
        source, _ = definitions(self.root)
        other = self.jobs.flow("other")
        self.jobs.task(other, "competitor").add_in_limit("work", node_path="/source")
        s.client("server-halt")
        for flow in (source, other):
            path = write_definition(
                self.evidence, flow, self.name + "/" + flow.name + ".json"
            )
            s.client("load", str(path))
            s.client("begin", flow.name)
        start = self.view("before-acceptance")
        require(
            all(start[k]["summary"]["status"] == "queued" for k in (A, OTHER)),
            "Already accepted",
        )
        checkpoint = self.stop()
        queued = checkpoint.read_bytes()
        publish(self.root / "before.check", queued)
        self.boot(self.trial.source, checkpoint)
        s.client("suspend", OTHER)
        self.release()
        self.instance = call(s, "capabilities")["instance"] if self.api == 10 else ""

        def submitted():
            task = self.view("submitted")[A]
            return task if task["summary"]["status"] == "submitted" else None

        self.bind(wait_for("original submission", submitted, timeout=15, interval=0.1))
        self.wait(self.target.attempt + "/returned")
        binding = self.wait(self.target.attempt + "/binding")
        require(binding["attempt_id"] == self.target.attempt, "Unrelated launch")
        self.held("accepted", False)
        return queued

    def bind_child(self, job):
        report(job, "init")
        self.service.client("resume", OTHER)
        self.held("active", True)
        self.mark("bound", job=job.job, unit=job.unit)

    def compete(self, terminal):
        active = self.jobs.phase(self.name + "-rival", {OTHER: "active"})
        state = active[OTHER]
        runtime = state["groups"]["runtime"]
        rival = Ticket(
            OTHER, state["summary"]["definition_generation"], runtime["attempt_id"]
        )
        key = self.jobs.key(OTHER, rival.attempt)
        item = self.jobs.intervals[key]
        unit = process_unit(item["pid"])
        require(
            unit.endswith(":" + str(item["start_ticks"]))
            and runtime["task_id"] == str(item["pid"]),
            "Wrong competitor",
        )
        nodes = self.view("handover")
        Jobs.usage(nodes, "/source", [OTHER])
        require(nodes[A]["summary"]["status"] == terminal, "Original attempt changed")
        scripts = list(self.evidence.directory.rglob("*.job" + rival.attempt))
        require(
            len(scripts) == 1 and rival.attempt.encode() in scripts[0].read_bytes(),
            "Missing competitor job",
        )
        self.journal.append(
            rival, "intent", proof=sha256(scripts[0].read_bytes()).hexdigest()
        )
        for event in ("accepted", "started"):
            self.journal.append(
                rival,
                event,
                job=runtime["task_id"],
                unit=unit,
                proof=item["first_seen_ns"],
            )
        self.competitor_key = self.jobs.action(active, OTHER, "success")
        self.jobs.phase(self.name + "-complete", {OTHER: "complete"})
        log = Path(self.jobs.outputs[key]).read_bytes()
        require(
            "exit_upper_ns" in item
            and log.splitlines().count(f"SCN05_OK {OTHER} {rival.attempt}".encode())
            == 1
            and log.splitlines().count(b"received: success") == 2,
            "Missing result or report",
        )
        self.journal.append(
            rival,
            "completed",
            job=runtime["task_id"],
            unit=unit,
            proof=sha256(log).hexdigest(),
        )
        Jobs.usage(self.view("settled"), "/source", [])
        self.mark(
            "competitor",
            attempt=rival.attempt,
            job=runtime["task_id"],
            unit=unit,
            terminal=terminal,
        )

    def denial(self, job, source):
        self.boot(10, source)
        self.held("original-retained", True)
        report(job, "complete")
        job.finish("complete")
        self.journal.snapshot(fenced=True)
        resume(self.service, held=True)
        nodes = self.view("retained-terminal")
        require(
            nodes[A]["summary"]["status"] == "complete"
            and not nodes[OTHER]["groups"]["runtime"]["attempt_id"],
            "Old target obtained submission capability",
        )
        Jobs.usage(nodes, "/source", [])
        self.stop()

    def missing(self, job, raw):
        s = self.service
        view = inventory(s)
        entry(view, "missing_attempt")
        require(view["unresolved"] == 1 and job.alive(), "Missing external job")
        resume(s, held=True)
        child(s, raw, "init", "--task-id", job.job, success=False)
        child(s, raw, "complete", success=False)
        child(s, raw, "init", "--task-id", job.job, attempt=str(uuid4()), success=False)
        nodes = self.view("missing")
        require(
            all(not nodes[p]["groups"]["runtime"]["attempt_id"] for p in (A, OTHER)),
            "Unbound report attached",
        )
        Jobs.usage(nodes, "/source", [])
        job.finish("complete")
        self.journal.snapshot(fenced=True)
        view = inventory(s)
        resolve(s, view, entry(view, "missing_terminal"))
        settled = self.view("settled-missing")
        require(
            settled[A]["summary"]["status"] == "complete"
            and not settled[A]["groups"]["runtime"]["attempt_id"],
            "Invented attempt",
        )

    def failure(self, job):
        s = self.service
        original = self.stop()
        good = original.read_bytes()
        self.boot(self.version, original)
        self.held("before-failure", True)
        child(s, good, "meter", "--meter-name", "step", "--meter-value", "7")
        self.mark("acknowledged", value=7)
        current = self.held("confirmed-before-stop", True)
        require(
            current[A]["groups"]["runtime"]["meter_values"]["step"] == 7,
            "Missing confirmed update",
        )
        self.mark("confirmed", value=7, previous=sha256(good).hexdigest())
        self.stop(failure=True)
        blocked = prepare_pair(
            self, self.version, original, self.name, "blocked", final=False
        )
        require(
            "final_save_unknown" in blocked.blockers and job.alive(),
            "Missing final-save block",
        )
        # Keep the failed original and every associated record untouched.
        self.boot(self.version, clone(original, self.root / "repair"))
        after = self.held("recovered-after-failure", True)
        require(
            after[A]["groups"]["runtime"]["meter_values"]["step"] != 7,
            "Unpublished update survived",
        )
        self.mark("uncovered", value=7)
        child(s, good, "meter", "--meter-name", "step", "--meter-value", "8")
        self.release()
        repaired = self.held("rechecked", True)
        require(
            repaired[A]["groups"]["runtime"]["meter_values"]["step"] == 8,
            "Missing repair",
        )

    def withdraw(self, job, unit):
        require(self.cancel()["phase"] == "registered", "No cancellation record")
        notice = wait_for("external request", unit.request, timeout=12, interval=0.02)
        require(notice.operation == self.operation and job.alive(), "Unrelated request")
        require(
            self.lookup("unknown")["backend"] == "unknown",
            "Expected one in-flight cancellation",
        )
        unit.reply(notice, "accepted")
        self.lookup("accepted")
        self.held("accepted-cancel", True)
        source = self.stop()
        before = prepare_pair(self, self.version, source, self.name, "blocked")
        require(
            "cancel_pending" in before.blockers and job.alive(),
            "Unfinished cancellation accepted",
        )
        requests = list(self.directory.glob("*.request"))
        (request,) = requests
        identity = request.stat()
        self.boot(self.version, clone(source, self.root / "pending"))
        require(
            unit.request() == notice and self.lookup("accepted")["verified"] is False,
            "Resent or settled early",
        )
        self.held("accepted-restart", True)
        unit.terminate(notice)
        exited(job, unit, "terminate")
        self.journal.snapshot(fenced=True)
        result = self.lookup("settled")
        require(
            result["verified"]
            and result["backend"] == "terminated"
            and result["state"] == "aborted"
            and unit.request() == notice
            and requests == list(self.directory.glob("*.request"))
            and request.stat().st_ino == identity.st_ino
            and request.stat().st_mtime_ns == identity.st_mtime_ns,
            "Unverified exit or repeated cancellation",
        )
        resume(self.service, held=True)
        self.mark("terminated", operation=self.operation, unit=job.unit)

    def transfer(self, path, verdict, version, name):
        api = service_api(version)
        if isinstance(version, str):
            require(
                verdict.source_release == self.version
                and verdict.target_release == version,
                "Wrong releases for transfer",
            )
        require(
            verdict.target_api == api
            and verdict.status
            in ({"eligible"} if api == 9 else {"eligible", "protected_only"}),
            "Target not eligible",
        )
        folder = self.root / name
        folder.mkdir(mode=0o700)
        for filename in sealed(path.parent):
            if api == 10 or not filename.endswith((".ops", ".pending")):
                publish(folder / filename, (path.parent / filename).read_bytes())
        target = folder / path.name
        selected = target if verdict.selected == "primary" else folder / "state.check.b"
        require(
            sha256(selected.read_bytes()).hexdigest() == verdict.sha256,
            "Changed selected file",
        )
        summary = self.boot(version, target)
        require(
            summary["source"] == verdict.selected
            and summary["in_flight_count"] == verdict.in_flight,
            "Wrong startup file",
        )
        if api == 10:
            require(
                inventory(self.service)["selected"]["sha256"] == verdict.sha256,
                "Mismatched digest",
            )
        self.mark(
            "transfer",
            slot=name,
            api=api,
            generation=self.service.generation,
            revision=verdict.revision,
        )

    def reverse(self, ops, terminal):
        stopped = self.stop()
        returning = clone(stopped, self.root / "return")
        if self.api == 9:
            records(ops, returning)
        verdict = prepare_pair(self, self.version, returning, "reverse", "eligible")
        self.transfer(returning, verdict, self.trial.source, "reversed")
        self.release()
        nodes = self.view("reverse")
        require(
            nodes[A]["summary"]["status"] == terminal
            and nodes[OTHER]["summary"]["status"] == "complete",
            "Terminal did not survive second switch",
        )
        Jobs.usage(nodes, "/source", [])
        self.stop()

    def exercise(self):
        q = self.trial
        early = self.seed()
        with supervised(self, self.target, controlled=q.cancel) as (job, unit):
            self.bind_child(job)
            if q.failure:
                self.failure(job)
            elif q.cancel:
                self.withdraw(job, unit)
            source = self.stop()
            self.original = sealed(source.parent)
            raw = source.read_bytes()
            proposed = clone(
                source,
                self.root / "proposal",
                q.variant,
                selected=early if q.missing else raw,
            )
            tag = q.continuation if q.cancel else "repaired" if q.failure else q.name
            verdict = prepare_pair(
                self,
                q.source,
                proposed,
                tag,
                "eligible" if q.cancel or q.failure else q.expected,
            )
            if q.missing:
                require(
                    "missing_attempt" in verdict.blockers
                    and verdict.pending
                    and not verdict.in_flight,
                    "Unnoticed omission",
                )
            if verdict.status == "blocked":
                require(q.target == 9 and job.alive(), "Unexpected refusal")
                original = clone(source, self.root / "retained")
                self.denial(job, original)
            else:
                self.transfer(proposed, verdict, q.target, "target")
                if q.missing:
                    self.missing(job, raw)
                elif not q.cancel:
                    require(job.alive(), "Missing live job")
                    live = self.held("target-live", True)
                    require(
                        live[A]["groups"]["runtime"]["task_id"] == job.job,
                        "Unrelated restored job",
                    )
                    if q.failure:
                        require(
                            live[A]["groups"]["runtime"]["meter_values"]["step"] == 8,
                            "Did not transfer the repaired value",
                        )
                    child(
                        self.service,
                        raw,
                        "init",
                        "--task-id",
                        job.job,
                        attempt=str(uuid4()),
                        success=False,
                    )
                    child(
                        self.service,
                        raw,
                        "meter",
                        "--meter-name",
                        "step",
                        "--meter-value",
                        "9",
                    )
                    reported = self.held("target-reported", True)
                    require(
                        reported[A]["groups"]["runtime"]["meter_values"]["step"] == 9,
                        "Target discarded report",
                    )
                    report(job, "complete")
                    job.finish("complete")
                    self.journal.snapshot(fenced=True)
                # Keep the actual listener available to the original job. No
                # submission authority until its exit and the terminal report
                # have both been witnessed and the new evidence is approved.
                terminal = "aborted" if q.cancel else "complete"
                before_release = self.view("terminal-before-release")
                require(
                    not job.alive()
                    and before_release[A]["summary"]["status"] == terminal
                    and not before_release[OTHER]["groups"]["runtime"]["attempt_id"],
                    "Unverified exit or early competitor",
                )
                Jobs.usage(before_release, "/source", [])
                self.release()
                self.compete(terminal)
                self.reverse(proposed, terminal)
            require(
                sealed(source.parent) == self.original,
                "Original checkpoint pair or records changed",
            )
        require(
            len(list(self.root.glob("*/launch"))) == 1
            and len(list(self.directory.glob("*.request"))) == int(q.cancel),
            "Repeated submission or cancellation",
        )
        self.mark(
            "done",
            competitor=bool(self.competitor_key),
            generation=self.service.generation,
        )
        return self.competitor_key


def run(evidence, service):
    service.stop()
    results = {}
    rivals = set()
    with Jobs(evidence, service, scope="/other") as jobs:
        for trial in service.handoffs:
            case = Switch(evidence, service, trial, jobs)
            try:
                key = case.exercise()
                if key:
                    require(key not in rivals, "Repeated competitor")
                    rivals.add(key)
            finally:
                service.stop()
            require(set(jobs.intervals) == rivals, "Unexpected competitor")
            results[trial.name] = trial.expected
            if trial.cancel:
                results[trial.continuation] = "eligible"
            evidence.write_json("matrix.json", results)
            evidence.record(
                "handoff",
                trial=trial.name,
                generations=service.generation - case.before,
            )
    require(
        all(
            x["cleanup_verified"] and x["port_free"]
            for x in evidence.report["cleanup_history"]
        ),
        "Failed service cleanup",
    )
    evidence.record_checks(handoffs=results, competitors=len(rivals))
