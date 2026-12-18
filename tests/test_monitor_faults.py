"""The failure bundle must prove continuity, cache removal and cleanup."""

from collections import Counter
import json

import pytest

from takler_test_suite.full_monitor.fault_link import CUTS, verify_retries
from takler_test_suite.full_monitor.faults import plan
from takler_test_suite.harness.monitoring.fault_report import (
    inspect_reader,
    inspect_terminal,
    LABELS,
)
from takler_test_suite.harness.monitoring.process import reader_environment
from takler_test_suite.harness.runtime import RunError


def test_denominators_and_credentials(tmp_path, monkeypatch):
    cells = list(plan())
    assert len(cells) == len(set(cells)) == 46
    assert Counter(t for t, _, _ in cells) == {"grpc": 18, "http": 28}
    monkeypatch.setenv("TAKLER_SECRET_FILE", "other")
    monkeypatch.setenv("TAKLER_PASS", "other")
    env = reader_environment(tmp_path / "fixture")
    assert env["TAKLER_SECRET_FILE"] == str(tmp_path / "fixture")
    assert "TAKLER_PASS" not in env


@pytest.mark.parametrize(
    "failure", ["lost", "other", "forwarded", "reply", "open", "omitted"]
)
def test_retry_proof(failure):
    rows = [dict(op="open", cut=None)]
    for i, cut in enumerate(CUTS):
        retry = dict(
            op="page" if i < 2 else "ack",
            ns=2 * i + 1,
            cut=None,
            request=str(i),
            response="reply",
        )
        dropped = dict(
            retry, ns=2 * i, cut=cut, response=None if cut == "before_ack" else "reply"
        )
        rows.extend((dropped, retry))
    verify_retries(rows)
    if failure == "lost":
        rows.pop()
    elif failure == "other":
        rows[2]["request"] = "other"
    elif failure == "forwarded":
        rows[5]["response"] = "premature"
    elif failure == "reply":
        rows[-1]["response"] = "wrong"
    elif failure == "open":
        rows.append(rows[0])
    else:
        del rows[1:3]
    with pytest.raises(RunError):
        verify_retries(rows)


def save(path, records):
    path.write_text("".join(json.dumps(r) + "\n" for r in records))


@pytest.mark.parametrize(
    "failure", ["stale", "denied", "close", "missing", "different", "fallback"]
)
def test_rejected_or_unverified_install(tmp_path, failure):
    update = dict(
        event="update",
        state="confirming",
        index=1,
        position={"tree": 1},
        monitor_id="first",
        ok=True,
    )
    events = [
        update,
        dict(update, event="saved"),
        dict(event="update", state="denied", stale=True, ok=True),
        dict(event="closed", ns=23, start_ns=20, ok=True),
    ]
    ledger = tmp_path / "events.jsonl"
    installed = tmp_path / "installed-000001.ndjson"
    installed.write_bytes(b"[]\n")
    (tmp_path / "expected-000001.ndjson").write_bytes(b"[]\n")
    save(ledger, events)
    assert inspect_reader(tmp_path) == (1, 3)
    if failure == "stale":
        events.insert(3, dict(event="suspend", ok=True))
    elif failure == "denied":
        events[2]["nodes"] = 1
    elif failure == "close":
        events[3]["ns"] += 5_000_000_000
    elif failure == "missing":
        installed.unlink()
    elif failure == "different":
        installed.write_bytes(b"[0]\n")
    else:
        events[2]["legacy"] = True
    save(ledger, events)
    with pytest.raises(RunError):
        inspect_reader(tmp_path)


def test_denial_clears_rendered_data_and_search_cache(tmp_path):
    states = [
        dict(state=state, stale=True, controls=False, files=False)
        for state in ("paused", "failed")
    ]
    denied = dict(
        state="denied",
        **{
            k: 0
            for k in (
                "selected",
                "detail",
                "alerts",
                "matches",
                "input",
                "files",
                "controls",
                "parameters",
                "cached_rows",
                "nodes",
            )
        },
    )
    states.append(denied)
    frames = []
    for i, label in enumerate(LABELS):
        visible = "unknown" if label == "replaced" else "aborted"
        frames.append(dict(label=label, ns=i, words=[visible], absent=["private"]))
        (tmp_path / (label + ".txt")).write_text(
            "Path: /forecast/hidden\nState: " + visible
        )
    save(tmp_path / "frames.jsonl", frames)
    save(tmp_path / "ui.jsonl", states)
    assert inspect_terminal(tmp_path) == 25
    denied["matches"] = 1
    save(tmp_path / "ui.jsonl", states)
    with pytest.raises(RunError, match="cache"):
        inspect_terminal(tmp_path)
    (tmp_path / "denied.txt").write_text("private")
    with pytest.raises(RunError, match="frame"):
        inspect_terminal(tmp_path)
