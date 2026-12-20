"""Gated real Shell jobs and Linux process evidence for scheduling scenarios."""

import os
import re
import shlex
import threading
import time
from pathlib import Path

from takler.core import Flow
from takler.tasks.shell import ShellScriptTask

from ..paths import ASSETS
from .handoff import ExitWitness, clock_changes, clocks
from .online import snapshot, write_definition
from .runtime import control_timeouts, require, wait_for


def process_identity(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return int(fields[19]) if fields[0] not in {"Z", "X"} else None


def peak(intervals, start, end):
    changes = []
    for item in intervals.values():
        require(item[start] < item[end], "Empty process observation interval")
        changes.extend(((item[start], 1), (item[end], -1)))
    count = maximum = 0
    for _, delta in sorted(changes):
        count += delta
        maximum = max(maximum, count)
    require(count == 0, "Unbalanced process intervals")
    return maximum


class Jobs:
    # The controlled job waits for an action after publishing its PID.
    # Reconcile regularly even when two renames share a directory timestamp.
    _RESCAN_SECONDS = 0.1

    def __init__(self, evidence, service, *, scope="/", depth=None):
        self.evidence = evidence
        self.service = service
        self.control_timeouts = (
            service.control_timeouts if service is not None else control_timeouts()
        )
        self.scope = scope
        self.depth = depth
        self.data = evidence.directory / "data"
        self.data.mkdir()
        self.intervals = {}
        self.witness = ExitWitness(evidence.directory) if service is not None else None
        self.clock_samples = []
        self._next_clock = 0
        self.peaks = {}
        self._active = {}
        self._directory_mtime_ns = None
        self._rescan_at = 0.0
        self._ticks_per_second = os.sysconf("SC_CLK_TCK")
        self.outputs = {}
        self.sequences = {}
        self.error = None
        self.done = threading.Event()
        self.thread = threading.Thread(target=self.observe, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, kind, value, traceback):
        try:
            # Release only this run's jobs; the outer runner owns server shutdown.
            (self.data / "stop").touch()
            wait_for(
                "owned controlled jobs to exit",
                self.all_exited,
                timeout=self.control_timeouts["job"],
                interval=0.02,
            )
        finally:
            self.done.set()
            self.thread.join(timeout=2)
            require(not self.thread.is_alive(), "Process observer did not stop")
            if self.witness:
                self.witness.close()
            self.evidence.write_json(
                "process-intervals.json",
                {
                    "clock": "CLOCK_BOOTTIME",
                    "ticks_per_second": self._ticks_per_second,
                    "intervals": self.intervals,
                    "observer_error": self.error,
                    "clocks": self.clock_samples,
                    "clock_changes": clock_changes(
                        self.clock_samples, step_ns=10_000_000, gap_ns=500_000_000
                    ),
                    "peaks": self.peaks,
                },
            )
        require(self.error is None, f"Process observer: {self.error}")

    def _pid_keys(self):
        # The controlled script publishes .pid files by rename and leaves
        # them in place. A two-hour run also accumulates thousands of command,
        # result and acknowledgement files in this directory.
        return {
            name.removesuffix(".pid")
            for name in os.listdir(self.data)
            if name.endswith(".pid")
        }

    def _poll(self):
        if time.monotonic_ns() >= self._next_clock:
            sample = clocks()
            self.clock_samples.append(sample)
            self._next_clock = sample["monotonic_ns"] + 100_000_000
        if self.witness:
            self.witness.wait(0)
        # Only the observer writes these records. Follow the original PID and
        # start tick through exit, even if the data directory never changes.
        for key, item in self._active.copy().items():
            before = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
            if process_identity(item["pid"]) == item["start_ticks"]:
                item["last_alive_ns"] = before
            else:
                exited = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
                if self.witness:
                    self.witness.finish(item, exited)
                item["exit_upper_ns"] = exited
                del self._active[key]

        # Read the stamp before listing so a concurrent publication can
        # invalidate the scan. all_exited() always reads the directory afresh.
        stamp = self.data.stat().st_mtime_ns
        now = time.monotonic()
        if stamp == self._directory_mtime_ns and now < self._rescan_at:
            return
        self._directory_mtime_ns = stamp
        self._rescan_at = now + self._RESCAN_SECONDS
        for key in self._pid_keys().difference(self.intervals):
            pid = int((self.data / f"{key}.pid").read_text())
            before = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
            identity = process_identity(pid)
            after = time.clock_gettime_ns(time.CLOCK_BOOTTIME)
            require(identity is not None, "Job exited before observation")
            item = {
                "pid": pid,
                "start_ticks": identity,
                "start_floor_ns": identity * 1_000_000_000 // self._ticks_per_second,
                "first_seen_ns": after,
                "last_alive_ns": before,
            }

            if self.witness:
                self.witness.bind(key, item, process_identity)
            self._active[key] = self.intervals[key] = item

    def observe(self):
        try:
            while not self.done.is_set():
                self._poll()
                if self.witness and self.witness.active:
                    # Record exits immediately while retaining the original
                    # ten-millisecond polling interval for the S4 verdict.
                    deadline = time.monotonic() + 0.01
                    self.witness.wait(0.01)
                    time.sleep(max(0, deadline - time.monotonic()))
                else:
                    self.done.wait(0.01)
        except Exception as exc:
            self.error = f"{type(exc).__name__}: {exc}"

    def all_exited(self):
        require(self.error is None, f"Process observer: {self.error}")
        observed = self.intervals.copy()
        return self._pid_keys() == observed.keys() and all(
            "exit_upper_ns" in item and (not self.witness or "pidfd_exit" in item)
            for item in observed.values()
        )

    def live_processes(self):
        # The observer may register or retire a job during a resource sample.
        return [
            (item["pid"], item["start_ticks"])
            for item in self._active.copy().values()
            if "exit_upper_ns" not in item
        ]

    def flow(self, name, *, detached=False):
        flow = Flow(name)
        flow.add_parameter(
            {
                "TAKLER_HOME": str(self.evidence.directory),
                "SCENARIO_DATA_SHELL": shlex.quote(str(self.data)),
                "SCENARIO_CHILD_TIMEOUT_SECONDS": str(self.control_timeouts["child"]),
                "SCENARIO_CHILD": shlex.quote(str(self.service.client_bin))
                if self.service
                else "takler-client-py",
                "TAKLER_SHELL_JOB_CMD": (
                    "setsid {{ TAKLER_JOB | shquote }} > {{ TAKLER_JOBOUT | shquote }} 2>&1 < /dev/null &"
                    if detached
                    else "{{ TAKLER_JOB | shquote }} 1> {{ TAKLER_JOBOUT | shquote }} 2>&1"
                ),
            }
        )
        return flow

    def task(self, parent, name, trigger=None, body=":", script=None):
        script = script or ASSETS / "controlled.takler"
        task = parent.add_task(ShellScriptTask(name, script_path=script))
        task.add_parameter("BODY", body)
        if trigger:
            task.add_trigger(trigger)
        return task

    def load(self, *flows, begin=True, indent=2):
        for flow in flows:
            target = write_definition(
                self.evidence, flow, f"{flow.name}.json", indent=indent
            )
            self.service.client("load", str(target))
        if begin:
            for flow in flows:
                self.service.client("begin", flow.name)

    def view(self, label):
        nodes = snapshot(
            self.evidence, self.service, label, scope=self.scope, depth=self.depth
        )
        for path, node in nodes.items():
            groups = node["groups"]
            runtime = groups.get("runtime", {})
            attempt = runtime.get("attempt_id")
            reference = groups.get("artifacts", {}).get("jobout_ref")
            if attempt and reference:
                self.outputs[self.key(path, attempt)] = Path(reference["path"])
        return nodes

    def phase(self, label, conditions, *, timeout=40):
        def sample():
            require(self.error is None, f"Process observer: {self.error}")
            nodes = self.view("latest")
            for path, state in conditions.items():
                if state != "aborted" and nodes[path]["summary"]["status"] == "aborted":
                    reason = nodes[path]["groups"]["runtime"]["aborted_reason"]
                    require(False, f"Unexpected aborted task {path}: {reason}")
            if not all(
                nodes[path]["summary"]["status"] == state
                for path, state in conditions.items()
            ):
                return None
            for path, state in conditions.items():
                if state == "active":
                    runtime = nodes[path]["groups"]["runtime"]
                    key = self.key(path, runtime["attempt_id"])
                    if key not in self.intervals:
                        return None
                    require(
                        self.intervals[key]["pid"] == int(runtime["task_id"])
                        and runtime["try_no"] == 1
                        and runtime["started_at"],
                        "Task identity or child lifecycle differs from expectation",
                    )
            return nodes

        nodes = wait_for(label, sample, timeout=timeout)
        self.evidence.write_json(f"{label}.json", nodes)
        return nodes

    def hold(self, label, conditions, seconds=13):
        started = time.monotonic()
        count = 0
        while True:
            nodes = self.view("latest")
            require(
                all(
                    nodes[path]["summary"]["status"] == state
                    for path, state in conditions.items()
                ),
                f"State changed during {label}",
            )
            for path, state in conditions.items():
                if state == "queued":
                    runtime = nodes[path]["groups"]["runtime"]
                    require(
                        not runtime["attempt_id"], f"Queued task {path} was attempted"
                    )
                    prefix = path.removeprefix("/").replace("/", ".") + "."
                    require(
                        not any(self.data.glob(prefix + "*.pid")), "Queued job started"
                    )
                    script = self.evidence.directory / path.removeprefix("/")
                    require(
                        not any(script.parent.glob(script.name + ".job*")),
                        "Queued task generated a job script",
                    )
            count += 1
            elapsed = time.monotonic() - started
            if elapsed >= seconds:
                break
            time.sleep(min(0.25, seconds - elapsed))
        self.evidence.write_json(f"{label}.json", nodes)
        self.evidence.record(
            "condition_held", label=label, elapsed_s=elapsed, samples=count
        )
        return nodes

    @staticmethod
    def key(path, attempt):
        return path.removeprefix("/").replace("/", ".") + "." + attempt

    def action(self, nodes, path, action):
        runtime = nodes[path]["groups"]["runtime"]
        key = self.key(path, runtime["attempt_id"])
        require(key in self.intervals, "Action requires an observed real job")
        sequence = self.sequences.get(key, 0) + 1
        self.sequences[key] = sequence
        target = self.data / f"{key}.cmd{sequence}"
        temporary = target.with_suffix(".tmp")
        temporary.write_text(action + "\n")
        temporary.replace(target)
        self.evidence.record(
            "job_action", node=path, attempt=runtime["attempt_id"], action=action
        )
        if action.startswith(("event:", "meter:")):
            wait_for(
                "child attribute acknowledgment",
                lambda: (self.data / f"{key}.ack{sequence}").exists(),
                timeout=self.control_timeouts["job"],
            )
        else:
            wait_for(
                "job process exit",
                lambda: "exit_upper_ns" in self.intervals[key],
                timeout=self.control_timeouts["job"],
                interval=0.02,
            )
        return key

    @staticmethod
    def usage(nodes, owner, holders):
        usage = nodes[owner]["groups"]["runtime"]["limit_usage"]["work"]
        require(
            usage["value"] == len(holders) and set(usage["node_paths"]) == set(holders),
            "Limit value or holders differ",
        )

    def finish(self, expected, capacity=None):
        wait_for(
            "all observed jobs to exit",
            self.all_exited,
            timeout=self.control_timeouts["job"],
        )
        require(
            self.intervals.keys() == expected.keys(),
            "Unexpected extra or missing execution",
        )
        require(
            set(self.outputs) == set(expected),
            "Missing output reference for an attempt",
        )
        require(
            len(
                [
                    path
                    for path in self.evidence.directory.rglob("*.job*")
                    if re.search(r"\.job[0-9a-f-]{36}$", path.name)
                ]
            )
            == len(expected),
            "Unexpected extra generated job script",
        )
        child_successes = {}
        for key, outcome in expected.items():
            lines = self.outputs[key].read_text().splitlines()
            path, attempt = key.rsplit(".", 1)
            path = "/" + path.replace(".", "/")
            marker = {
                "success": f"SCN05_OK {path} {attempt}",
                "failure": f"SCN05_FAIL {path} exit=7",
                "quiet": f"SCN05_QUIET {path}",
            }[outcome]
            require(lines.count(marker) == 1, "Missing or repeated business marker")
            reports = self.sequences[key] + (0 if outcome == "quiet" else 1)
            require(
                lines.count("received: success") == reports,
                f"Expected {reports} successful child reports for {key}",
            )
            child_successes[key] = reports
        lower = peak(self.intervals, "first_seen_ns", "last_alive_ns")
        upper = peak(self.intervals, "start_floor_ns", "exit_upper_ns")
        self.peaks = {"observed": lower, "legacy_upper": upper, "capacity": capacity}
        if self.witness:
            upper = peak(self.intervals, "bound_start_ns", "bound_exit_ns")
            self.peaks["kernel_upper"] = upper
            require(
                lower <= upper <= self.peaks["legacy_upper"],
                "Invalid process interval refinement",
            )
        if capacity is not None:
            require(
                lower == upper == capacity,
                "Real process concurrency differs from capacity",
            )
        self.evidence.write_json(
            "job-outputs.json", {key: str(path) for key, path in self.outputs.items()}
        )
        return {
            "jobs": len(expected),
            "outcomes": expected,
            "child_successes": child_successes,
            "process_peak_lower": lower,
            "legacy_peak_upper": self.peaks["legacy_upper"],
            "process_peak_upper": upper,
        }
