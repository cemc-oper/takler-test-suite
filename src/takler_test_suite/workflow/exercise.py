"""Real local jobs controlled by evidence barriers, never by fixed delays."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
import threading
import time

from takler.client.results import ResultTarget, wait_for_result

from ..harness.forecast import REQUIREMENTS as SPEC, STEPS
from ..harness.jobs import Jobs
from ..harness.runtime import RunError, require, wait_for
from .preview import qualify, reader_client
from .processes import check_children, reap
from .receipts import receipt, check_departed, stamp

PATH = {name: step["path"] for name, step in STEPS.items()}
CONTROL = SPEC["controls"]


def _sample_data(sample):
    return asdict(sample) | {"position": sample.position.model_dump()}


def _result_data(result):
    return asdict(result) | {"last": _sample_data(result.last) if result.last else None}


def _remaining(service, budget):
    left = service.workflow_deadline - time.monotonic()
    if left <= 0:
        raise RunError("Workflow exceeded its total deadline")
    return min(budget, left)


class WorkflowJobs(Jobs):
    def __init__(self, evidence, service, reader):
        super().__init__(evidence, service)
        self.reader = reader
        self.session = None
        self.generation = None
        self.previous = None
        self.receipts = {}
        self.phases = {}

    def observe(self):
        # UTC can step backwards on the test host. Keep the process sampler
        # independent of realtime condition-variable waits.
        try:
            while not self.done.is_set():
                self._poll()
                time.sleep(0.01)
        except Exception as exc:
            self.error = type(exc).__name__

    def sample(self):
        require(self.error is None, "Process observer failed")
        view = self.reader.refresh(_remaining(self.service, 10))
        if self.session is None:
            self.session = view.session_id
            self.generation = view.flow_generations[SPEC["root"]]
        require(
            view.session_id == self.session
            and view.flow_generations == {SPEC["root"]: self.generation}
            and (self.previous is None or view.position.covers(self.previous))
            and view.service["status"] == "running",
            "Lost the service, generation or monotonic view",
        )
        self.previous = view.position
        require(
            view.ordered_paths
            == (
                "/",
                SPEC["root"],
                PATH["prepare"],
                "/forecast/branches",
                PATH["left"],
                PATH["right"],
                PATH["merge"],
            ),
            "Loaded workflow differs",
        )
        for path in PATH.values():
            params = view.parameters(path)
            require(
                params[SPEC["parameter"]]
                == dict(
                    name=SPEC["parameter"],
                    value=SPEC["product"],
                    source_path=SPEC["root"],
                    redacted=False,
                ),
                "PRODUCT was not inherited",
            )
        return view

    def barrier(self, label, conditions, holders=(), *, event=False, step=0):
        require(set(conditions) == set(PATH), "Every barrier must cover all four tasks")

        def check():
            view = self.sample()
            for name, expected in conditions.items():
                node = view.get(PATH[name])
                runtime = node.groups["runtime"]
                if node.status == "aborted" and expected != "aborted":
                    raise RunError(f"Unexpected abort of {name} at {label}")
                if node.status != expected:
                    return None
                if name in self.receipts:
                    require(
                        node.attempt_id == self.receipts[name]["attempt"],
                        "Attempt changed across a barrier",
                    )
                if expected in {"unknown", "queued"}:
                    require(
                        node.attempt_id is None
                        and runtime["try_no"] == 0
                        and runtime["task_id"] is None,
                        "Blocked branch received a job identity",
                    )
                else:
                    require(
                        node.attempt_id
                        and runtime["try_no"] == 1
                        and not node.submission_unknown,
                        "An attempt is missing, unknown or repeated",
                    )
                    key = self.key(node.path, node.attempt_id)
                    if expected == "active" and key not in self.intervals:
                        return None
                    if expected == "active":
                        require(
                            "exit_upper_ns" not in self.intervals[key]
                            and runtime["task_id"] == str(self.intervals[key]["pid"]),
                            "Active task has no matching process",
                        )
            # The observer must already have proved a nonempty common
            # interval before any live job can be released.
            active = [
                self.intervals[self.key(PATH[name], view.get(PATH[name]).attempt_id)]
                for name, state in conditions.items()
                if state == "active"
            ]
            if active and min(i["last_alive_ns"] for i in active) <= max(
                i["first_seen_ns"] for i in active
            ):
                return None
            runtime = view.get(PATH["prepare"]).groups["runtime"]
            if runtime["event_values"] != {"ready": event} or runtime[
                "meter_values"
            ] != {"step": step}:
                return None
            usage = view.get(SPEC["root"]).groups["runtime"]["limit_usage"]["workers"]
            require(
                usage["value"] == len(holders)
                and sorted(usage["node_paths"]) == sorted(PATH[k] for k in holders),
                "Shared token ownership differs",
            )
            return view

        view = wait_for(
            label,
            check,
            timeout=_remaining(self.service, CONTROL["normal_seconds"]),
            interval=0.05,
        )
        nodes = {path: view.get(path).record() for path in view.ordered_paths}
        for name, path in PATH.items():
            node = nodes[path]
            if conditions[name] == "active" and name not in self.receipts:
                item = receipt(self, name, node)
                self.receipts[name] = item
                self.outputs[item["key"]] = (
                    self.evidence.directory
                    / "jobs"
                    / (path[1:] + "." + item["attempt"])
                )
                self.evidence.write_json("receipts.json", self.receipts)
        self.phases[label] = dict(
            sampled_ns=stamp(),
            position=view.position.model_dump(),
            as_of=view.as_of,
            states=conditions.copy(),
            holders=list(holders),
            event=event,
            step=step,
        )
        self.evidence.write_json(
            "phase-" + label + ".json",
            dict(
                **self.phases[label],
                nodes=nodes,
                service=view.service,
                facts={
                    path: asdict(view.get(path).last_check)
                    if view.get(path).last_check
                    else None
                    for path in view.ordered_paths
                },
            ),
        )
        return nodes

    def release(self, nodes, name, action):
        _remaining(self.service, CONTROL["normal_seconds"])
        key = self.action(nodes, PATH[name], action)
        require(key == self.receipts[name]["key"], "Action changed its target")
        if action in ("success", "failure"):
            result = reap(self.service, key, self.intervals[key])
            require(
                result["code"] == (7 if action == "failure" else 0),
                "Unexpected kernel exit code",
            )
            check_departed(self, self.receipts[name])
            self.evidence.write_json("receipts.json", self.receipts)

    def target(self):
        return ResultTarget(
            scope_path=SPEC["root"],
            definition_generation=self.generation,
            session_id=self.session,
            required=tuple(PATH[n] for n in ("prepare", "left", "right")),
            exits=(PATH["merge"],),
            attempts={item["path"]: item["attempt"] for item in self.receipts.values()},
        )


def _exercise(jobs, client, executor):
    service = jobs.service
    evidence = jobs.evidence
    row = evidence.report["workflow"]
    scenario = row["scenario"]
    states = dict.fromkeys(PATH, "unknown")
    loaded = jobs.barrier("loaded", states)
    require(
        loaded[SPEC["root"]]["groups"]["runtime"]["begun"] is False,
        "Load began the workflow",
    )
    service.client("begin", "forecast")
    states = dict.fromkeys(PATH, "queued")
    states["prepare"] = "active"
    current = jobs.barrier("prepare", states)
    for action, label, step in (
        ("event:ready", "ready", 0),
        ("meter:20", "step20", 20),
        ("meter:80", "step80", 80),
    ):
        jobs.release(current, "prepare", action)
        current = jobs.barrier(label, states, event=True, step=step)
    for branch in ("left", "right"):
        require(
            (jobs.data / f"forecast.{branch}.input").read_bytes()
            == "".join(f"{v}\n" for v in SPEC[branch]).encode(),
            "Input samples differ",
        )
    jobs.release(current, "prepare", "success")
    states.update(prepare="complete", left="active", right="active")
    both = jobs.barrier("parallel", states, ("left", "right"), event=True, step=80)
    for branch in ("left", "right"):
        require(
            (jobs.data / f"forecast.{branch}.sum").read_bytes()
            == f"{sum(SPEC[branch])}\n".encode(),
            "Partial sum differs",
        )
    jobs.release(both, "left", "success")
    states["left"] = "complete"
    held = jobs.barrier("held", states, ("right",), event=True, step=80)
    target = jobs.target()
    if scenario == "right_held":
        require(
            _remaining(service, CONTROL["right_held_seconds"])
            == CONTROL["right_held_seconds"],
            "Insufficient observation budget",
        )
        short = wait_for_result(
            client, target, timeout=CONTROL["right_held_seconds"], interval=0.1
        )
        evidence.write_json("short.json", _result_data(short))
        require(
            short.status == "timeout"
            and short.last
            and short.last.status == "waiting"
            and any(
                t.path == PATH["right"]
                and t.status == "active"
                and t.attempt_id == jobs.receipts["right"]["attempt"]
                for t in short.last.tasks
            ),
            "Observation timeout lost the active attempt",
        )
        service.client("ping")
        held = jobs.barrier("after-timeout", states, ("right",), event=True, step=80)

    ready = threading.Event()
    progress = []

    def started(sample):
        progress.append(_sample_data(sample))
        ready.set()

    pending = executor.submit(
        wait_for_result,
        client,
        target,
        timeout=_remaining(service, CONTROL["normal_seconds"]),
        interval=0.1,
        on_progress=started,
    )
    wait_for(
        "live result observer",
        lambda: ready.is_set() or pending.done(),
        timeout=_remaining(service, 10),
        interval=0.01,
    )
    require(
        ready.is_set() and not pending.done(),
        "Observer reached an early terminal state",
    )
    fail = scenario == "right_exit_7"
    jobs.release(held, "right", "failure" if fail else "success")
    states["right"] = "aborted" if fail else "complete"
    if not fail:
        states["merge"] = "active"
        merge = jobs.barrier("merging", states, event=True, step=80)
        require(
            (jobs.data / "forecast.result.txt").read_bytes() == SPEC["result"].encode(),
            "Wrong merge output",
        )
        jobs.release(merge, "merge", "success")
        states["merge"] = "complete"
    result = pending.result(timeout=_remaining(service, CONTROL["normal_seconds"]))
    evidence.write_json("normal.json", _result_data(result))
    evidence.write_json("progress.json", progress)
    require(
        result.status == row["final_result"] and result.finished_at < result.deadline,
        "Wrong or late workflow outcome",
    )
    final = jobs.barrier("final", states, event=True, step=80)
    if fail:
        require(
            "exit=7" in final[PATH["right"]]["groups"]["runtime"]["aborted_reason"]
            and not (jobs.data / "forecast.result.txt").exists(),
            "Failure or merge protection lost",
        )
    expected = {
        r["key"]: ("failure" if fail and name == "right" else "success")
        for name, r in jobs.receipts.items()
    }
    checks = jobs.finish(expected)
    evidence.write_json("phases.json", jobs.phases)
    evidence.write_json("job-checks.json", checks)
    return checks


def run(evidence, service):
    selected, checks = qualify(evidence, service)
    service.client("load", str(selected))
    client = reader_client(service)
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="forecast-observer")
    try:
        with client.open_monitor(interval=0.1) as reader:
            jobs = service.workflow_jobs = WorkflowJobs(evidence, service, reader)
            with jobs:
                actual = _exercise(jobs, client, executor)
            require(
                not reader.status.rebuilds and not reader.status.reconnects,
                "Reader lost continuity",
            )
        service.client("ping")
    finally:
        # Also interrupt a pending observer if a controller assertion fails.
        try:
            service.stop()
        finally:
            executor.shutdown(wait=True, cancel_futures=True)
    check_children(evidence, service)
    evidence.write_json("kernel-exits.json", service.job_exits)
    evidence.report["workflow_end"] = time.monotonic()
    require(
        evidence.report["workflow_end"] <= service.workflow_deadline,
        "Workflow exceeded its budget",
    )
    from .audit import reconcile

    outcome = reconcile(evidence.directory, evidence.report)
    evidence.write_json("verified.json", outcome)
    evidence.record_checks(
        **checks, definition=selected.name, jobs=actual["jobs"], **outcome
    )
