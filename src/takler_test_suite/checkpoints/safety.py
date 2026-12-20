"""A hard stop for missing samples, reader peaks and private process leaks."""

import os
from pathlib import Path
import time

from ..harness.handoff import process_identity
from ..harness.monitoring.evidence import require
from ..harness.monitoring.qualification import CONFIG
from ..recovery.controls import RULES
from ..full_monitor import guard

READERS = (
    b"takler_test_suite.full_monitor.python_probe",
    b"takler_test_suite.full_monitor.tui_probe",
    b"takler_test_suite.full_monitor.start_go",
)


def budget():
    limits = CONFIG["resources"]
    for name in (
        "max_rss_bytes",
        "min_available_bytes",
        "min_disk_free_bytes",
        "max_swap_growth_bytes",
        "sample_seconds",
    ):
        require(
            guard.LIMITS[name] == RULES[name] == limits[name],
            "resource baseline changed",
        )
    require(
        limits["max_reader_bytes"] == RULES["max_reader_rss_bytes"],
        "changed reader budget",
    )
    return {
        k: RULES[k]
        for k in (
            "max_sample_gap_seconds",
            "cleanup_seconds",
            "fault_seconds",
            "recovery_seconds",
            "normal_tail_seconds",
            "drain_seconds",
            "sample_seconds",
            "max_reader_rss_bytes",
            "max_rss_bytes",
            "min_available_bytes",
            "min_disk_free_bytes",
            "max_swap_growth_bytes",
        )
    }


def annotate(row):
    # Only inspect children already enumerated by the outer sampler. The
    # command line and environment themselves never enter the trace.
    go = os.fsencode(os.environ.get("SCENARIO_GO_MONITOR", ""))
    for item in row["processes"]:
        base = Path("/proc") / str(item["pid"])
        try:
            parts = (base / "cmdline").read_bytes().split(b"\0")
            status = dict(
                line.split(":", 1)
                for line in (base / "status").read_text().splitlines()
            )
            if process_identity(item["pid"]) != item["start_ticks"]:
                continue
            item["peak"] = int(status.get("VmHWM", "0").split()[0]) * 1024
            item["reader"] = any(v in parts for v in READERS) or bool(
                go and parts[0] == go
            )
        except (FileNotFoundError, ProcessLookupError):
            continue


class Safety:
    def __init__(self):
        self.owned = set()
        self.previous = None

    def observe(self, row):
        annotate(row)
        self.check(row)

    def check(self, row):
        if self.previous is not None:
            require(
                0
                < row["ns"] - self.previous
                <= RULES["max_sample_gap_seconds"] * 10**9,
                "resource sampling gap",
            )
        self.previous = row["ns"]
        for item in row["processes"]:
            self.owned.add((item["pid"], item["start_ticks"]))
            if item.get("reader"):
                require(
                    max(item["rss_bytes"], item["peak"])
                    <= RULES["max_reader_rss_bytes"],
                    "reader memory ceiling",
                )
        guard.check(row)

    def cleanup(self):
        deadline = time.monotonic() + RULES["cleanup_seconds"]
        while any(process_identity(pid) == ticks for pid, ticks in self.owned):
            require(time.monotonic() < deadline, "owned process survived cleanup")
            time.sleep(0.05)
        return len(self.owned)


def verify(rows, driver, receipt):
    checker = Safety()
    readers = {p["pid"] for p in driver["processes"].values()}
    observed = set()
    peaks = {}
    for row in rows:
        checker.check(row)
        for p in row["processes"]:
            pid = p["pid"]
            if p.get("reader"):
                observed.add(pid)
            key = pid, p["start_ticks"]
            peaks[key] = max(peaks.get(key, 0), p["rss_bytes"], p.get("peak", 0))
    require(
        observed == readers and len(checker.owned) == receipt["cleared"],
        "unsampled reader or cleanup",
    )
    require(
        0
        <= receipt["end"]["ns"] - rows[-1]["ns"]
        <= RULES["max_sample_gap_seconds"] * 10**9,
        "missing final sample",
    )
    return dict(
        processes=len(peaks),
        max_process=max(peaks.values()),
        reader_processes=len(readers),
    )
