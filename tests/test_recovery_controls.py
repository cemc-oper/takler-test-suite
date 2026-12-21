import hashlib
import json
import tomllib

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.paths import ASSETS
from takler_test_suite.recovery.controls import (
    CASES,
    RULES,
    check_backup,
    concurrency,
    frozen,
)


def test_control_budget_and_source_identity():
    limits = tomllib.loads((ASSETS / "monitoring.toml").read_text())
    assert [RULES[k] for k in ("seed", "leaves", "ancestors", "warmups", "trials")] == [
        20261216,
        106300,
        6342,
        1,
        3,
    ]
    for key in (
        "sample_seconds",
        "min_available_bytes",
        "min_disk_free_bytes",
        "max_swap_growth_bytes",
        "max_rss_bytes",
    ):
        assert RULES[key] == limits[key]
    assert len(CASES) == 9 and sum(rule[0] for rule in CASES.values()) == 30
    assert sum(len(rule) - 2 for rule in CASES.values()) == 14
    files = frozen()
    assert all(len(digest) == 64 for digest in files.values())
    assert "assets/recovery/recovery.csv" in files and "uv.lock" in files


@pytest.mark.parametrize(
    "fault",
    ["excess", "removed", "clock", "missing_exit", "wrong_identity", "incomplete"],
)
def test_controls_reject_foreign_or_missing_samples(fault):
    def interval(start):
        return dict(
            identity_verified=True,
            start_floor_ns=start - 1,
            bound_start_ns=start,
            first_seen_ns=start + 1,
            last_alive_ns=start + 9,
            bound_exit_ns=start + 10,
            pidfd_exit=dict(boot_ns=start + 10),
            exit_upper_ns=start + 12,
        )

    intervals = {"a": interval(1), "b": interval(11)}
    journal = dict(
        observer_error=None, intervals=intervals, clock_changes=[], clocks=[{}]
    )
    sample = concurrency(journal, 2, 1)
    assert sample["polling_upper"] == 2 and not sample["old_peak_pass"]
    assert sample["kernel_upper"] == 1
    if fault == "clock":
        journal["clock_changes"] = ["utc_step"]
        assert concurrency(journal, 2, 1)["utc_timing"] == "inconclusive"
        return
    if fault == "excess":
        intervals["b"] = interval(4)
    elif fault == "removed":
        del intervals["b"]
    elif fault == "missing_exit":
        del intervals["b"]["pidfd_exit"]
    elif fault == "wrong_identity":
        intervals["b"]["identity_verified"] = False
    elif fault == "incomplete":
        intervals["b"]["bound_start_ns"] = 10
    with pytest.raises(RunError):
        concurrency(journal, 2, 1)


@pytest.mark.parametrize("approved", [False, True])
@pytest.mark.parametrize(
    "changed",
    ["none", "report", "selection", "bytes", "digest", "previous", "fallback"],
)
def test_previous_generation_follows_actual_backup(tmp_path, approved, changed):
    def write(name, data):
        (tmp_path / (name + ".json")).write_text(json.dumps(data))

    def generation(name):
        raw = json.dumps({"saved_at": name}).encode()
        meta = dict(saved_at=name, sha256=hashlib.sha256(raw).hexdigest())
        write(name + ".checkpoint", meta)
        return raw, meta

    raw, previous = generation("first")
    if approved:
        raw, previous = generation("approved")
        write(
            "recovery-approval",
            dict(phase="approved", verified=True, snapshot=previous["sha256"]),
        )
    _, primary = generation("second")
    name = "approved" if approved else "first"
    (tmp_path / f"private-{name}.check").write_bytes(
        raw + (b" " if changed == "previous" else b"")
    )
    backup = dict(previous)
    if changed == "digest":
        backup["sha256"] = primary["sha256"]
    write("first-backup.checkpoint", backup)
    (tmp_path / "private-first-backup.check").write_bytes(
        raw + (b" " if changed == "bytes" else b"")
    )
    other = "first" if approved else "second"
    write(
        "report",
        dict(
            checks=dict(
                primary_saved_at=primary["saved_at"],
                backup_saved_at=other if changed == "report" else previous["saved_at"],
            )
        ),
    )
    write(
        "recovered-3.status",
        dict(
            restore_summary=dict(
                source="backup",
                fallback=changed != "fallback",
                saved_at=other if changed == "selection" else previous["saved_at"],
            )
        ),
    )
    if changed == "none":
        check_backup(tmp_path, approved=approved)
    else:
        with pytest.raises(RunError, match="generation or reported save time"):
            check_backup(tmp_path, approved=approved)
