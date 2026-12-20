from contextlib import closing
from pathlib import Path
import pytest

from takler_test_suite.harness.runtime import EnvironmentBlocked, RunError
from takler_test_suite.paths import ROOT
from takler_test_suite.recovery.inputs import (
    A,
    B,
    OTHER,
    BOUNDARIES,
    Source,
    install,
    matrix,
    private_root,
    selection,
    states,
)
from takler_test_suite.recovery.receipts import Journal, read_history


def test_matrix_and_layouts(tmp_path):
    for row in matrix():
        main = install(tmp_path / row["id"], row["source"], b"active", b"early")
        pair = [
            p.read_bytes() if p.exists() else None
            for p in (main, Path(str(main) + ".b"))
        ]
        expected = {
            "primary": [b"active", None],
            "older_primary": [b"early", None],
            "only_backup": [None, b"active"],
            "bad_primary": [b"{invalid", b"active"],
            "older_backup": [b"{invalid", b"early"],
            "invalid_both": [b"{invalid", b"["],
            "absent_both": [None, None],
        }
        assert pair == expected[row["source"]]
    with pytest.raises(RunError, match="earlier"):
        install(tmp_path / "missing", "older_primary", b"active")


def test_reject_unsafe_run_and_wrong_pair(tmp_path):
    assert private_root(tmp_path) == tmp_path
    for path in (ROOT, ROOT.parent / "takler", ROOT.parent / "takler-client"):
        with pytest.raises(EnvironmentBlocked, match="outside"):
            private_root(path)
    other = tmp_path / "other"
    other.mkdir()
    other.chmod(0o755)
    with pytest.raises(EnvironmentBlocked, match="0700"):
        private_root(other)
    for config, client, transport in (
        ("baseline", "python", "http"),
        ("baseline", "go", "grpc"),
        ("R19", "go", "http"),
    ):
        with pytest.raises(EnvironmentBlocked):
            selection(config, client, transport)


def test_utc_rollback_cannot_refresh_receipts(tmp_path, monkeypatch):
    import takler_test_suite.recovery.receipts as receipts

    config = dict(scope="cycle", submitter="s4")
    j = Journal(tmp_path / "feed", **config)
    doc = j.snapshot(fenced=True)
    monkeypatch.setattr(receipts.time, "time_ns", lambda: doc["utc_ns"] - 2 * 10**9)
    assert read_history(j.path, **config) == []
    monkeypatch.setattr(receipts, "boot", lambda: doc["observed_ns"] + 301 * 10**9)
    with pytest.raises(RunError, match="Stale"):
        read_history(j.path, **config)


@pytest.mark.parametrize(("event", "position"), BOUNDARIES)
def test_pin_barrier_excludes_later_mutations(tmp_path, event, position):
    log = []
    with closing(Source(tmp_path, 9111)) as source:
        if event != "accepted":
            source.begin()
        if event == "terminal":
            source.a.init("job")

        def apply():
            log.append(event)
            if event == "accepted":
                source.begin()
            elif event == "reply_lost":
                source.a.mark_submission_unknown("local response lost")
            elif event == "init":
                source.a.init("job")
            else:
                source.a.complete()

        nodes = states(source.save(position, apply))
        assert log == [event]
        included = position == "before"
        assert nodes[B]["attempt_id"] is nodes[OTHER]["attempt_id"] is None
        assert bool(nodes[A]["attempt_id"]) == (event != "accepted" or included)
        assert bool(nodes[A]["task_id"]) == (
            event == "terminal" or event == "init" and included
        )
        assert bool(nodes[A]["submission_unknown_reason"]) == (
            event == "reply_lost" and included
        )
        assert bool(nodes[A]["ended_at"]) == (event == "terminal" and included)
        held = nodes["/source"]["limit_usage"]["work"]["value"]
        assert held == int(bool(nodes[A]["attempt_id"]) and not nodes[A]["ended_at"])
