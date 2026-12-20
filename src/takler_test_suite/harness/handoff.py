"""Linux exit witnesses. No signals are sent and no process is reaped here."""

from collections import deque
import os
from pathlib import Path
import select
import time

from .runtime import require


def process_identity(pid):
    try:
        fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    except (FileNotFoundError, ProcessLookupError):
        return None
    return int(fields[19]) if fields[0] not in {"Z", "X"} else None


def boot():
    return time.clock_gettime_ns(time.CLOCK_BOOTTIME)


def clocks():
    """Bracket realtime/boottime reads without relying on wall-clock order."""
    start = time.monotonic_ns()
    result = {"monotonic_ns": start, "boot_ns": boot(), "utc_ns": time.time_ns()}
    result["uncertainty_ns"] = time.monotonic_ns() - start
    return result


def clock_changes(samples, *, step_ns, gap_ns):
    issues = set()
    for a, b in zip(samples, samples[1:]):
        delta = b["monotonic_ns"] - a["monotonic_ns"]
        wall = b["utc_ns"] - a["utc_ns"]
        if delta < 0:
            issues.add("monotonic_reversal")
        if delta > gap_ns:
            issues.add("missing_sample")
        if wall < 0:
            issues.add("utc_reversal")
        if abs(wall - delta) > step_ns + a["uncertainty_ns"] + b["uncertainty_ns"]:
            issues.add("utc_step")
    return sorted(issues)


def pidfd_open(pid):
    if hasattr(os, "pidfd_open"):
        return os.pidfd_open(pid)
    # Some standalone Python builds omit this wrapper even on modern glibc.
    import ctypes

    fn = ctypes.CDLL(None, use_errno=True).pidfd_open
    fn.argtypes = (ctypes.c_int, ctypes.c_uint)
    fn.restype = ctypes.c_int
    fd = fn(pid, 0)
    if fd < 0:
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error))
    return fd


def _exited(fd):
    poll = select.poll()
    poll.register(fd, select.POLLIN)
    return bool(poll.poll(0))


def classify(a, b):
    """Compare half-open intervals. Missing bounds never establish order."""
    for item in (a, b):
        keys = ("bound_start_ns", "first_seen_ns", "last_alive_ns", "bound_exit_ns")
        if not all(isinstance(item.get(k), int) for k in keys):
            return "unknown"
        start, first, last, end = (item[k] for k in keys)
        if not start <= first <= last <= end or not item.get("identity_verified"):
            return "unknown"
    if a["bound_exit_ns"] <= b["bound_start_ns"]:
        return "separated"
    if b["bound_exit_ns"] <= a["bound_start_ns"]:
        return "reversed"
    if max(a["first_seen_ns"], b["first_seen_ns"]) < min(
        a["last_alive_ns"], b["last_alive_ns"]
    ):
        return "overlap"
    return "unknown"


class ExitWitness:
    """Keep /proc samples independent of the tighter pidfd upper bounds."""

    def __init__(self, root):
        self.root = root.resolve()
        self.active = {}
        self.poll = select.poll()
        # The bounded history is only used to *prove* later starts. Eviction
        # falls back to the tick floor. No host PID inventories are exported.
        self.inventories = deque(maxlen=8)

    def bind(self, key, item, identity):
        pid = item["pid"]
        fd = pidfd_open(pid)
        try:
            attempt = key.rsplit(".", 1)[-1]
            args = Path(f"/proc/{pid}/cmdline").read_bytes().split(b"\0")
            candidates = [
                Path(os.fsdecode(value)).resolve()
                for value in args
                if value.endswith(
                    (
                        os.fsencode(".job" + attempt),
                        os.fsencode(".job" + attempt + ".submit"),
                    )
                )
            ]
            require(len(candidates) == 1, "Missing unique controlled job script")
            script = candidates[0]
            require(
                script.is_relative_to(self.root)
                and script.is_file()
                and (script.suffix != ".submit" or script.with_suffix("").is_file())
                and identity(pid) == item["start_ticks"]
                and not _exited(fd),
                "Job script or original process identity changed",
            )
            item.update(
                script=str(script.relative_to(self.root)),
                identity_verified=True,
                attached=clocks(),
                bound_start_ns=item["start_floor_ns"],
            )
            for when, previous, inventory in reversed(self.inventories):
                if when <= item["bound_start_ns"]:
                    break
                if str(pid) not in inventory:
                    item.update(bound_start_ns=when, absent_after=previous)
                    break
            self.poll.register(fd, select.POLLIN)
            self.active[fd] = (key, item)
        except BaseException:
            os.close(fd)
            raise

    def wait(self, seconds):
        for fd, mask in self.poll.poll(max(0, int(seconds * 1000))):
            require(mask & select.POLLIN, "Missing pidfd exit notification")
            key, item = self.active.pop(fd)
            self.poll.unregister(fd)
            os.close(fd)
            observed = clocks()
            item.update(pidfd_exit=observed, bound_exit_ns=observed["boot_ns"])
            # If a later process was absent even after the previous exit,
            # the start of this scan is a conservative lower bound on birth.
            self.inventories.append((boot(), key, set(os.listdir("/proc"))))

    def finish(self, item, exited):
        if "pidfd_exit" not in item:
            self.wait(0.1)
        require("pidfd_exit" in item, "Unverified exit or PID reuse")
        item["bound_exit_ns"] = min(exited, item["bound_exit_ns"])
        require(
            item["bound_start_ns"]
            <= item["first_seen_ns"]
            <= item["last_alive_ns"]
            <= item["bound_exit_ns"],
            "Inconsistent kernel process bounds",
        )

    def close(self):
        for fd in list(self.active):
            self.poll.unregister(fd)
            os.close(fd)
            self.active.pop(fd)
