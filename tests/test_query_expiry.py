"""A clock change must not shorten or extend the old cursor's retention test."""

from types import SimpleNamespace

import pytest

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.loader import load_entry
from takler_test_suite.harness.runtime import RunError
from takler_test_suite.paths import ROOT


@pytest.mark.parametrize("step", [0, 2.64, 300, -300])
@pytest.mark.parametrize("answer", ["snapshot_expired", "page", "permission_denied"])
def test_expiry_uses_monotonic_elapsed_time_and_records_rejections(step, answer):
    scenario = load_entry(load_catalog(ROOT / "catalog.toml")["QRY-002"].entry)
    elapsed = 4.0
    records = []
    requests = []

    def pause(seconds):
        nonlocal elapsed
        assert 0 < seconds <= 10
        elapsed += seconds
        assert elapsed <= 122

    def exchange(operation, **args):
        requests.append(operation)
        if operation == "since":
            return dict(
                nodes={k: dict(status="complete") for k in ("one", "two")},
                revision=4,
                query_id="session",
            )
        assert operation == "raw" and args["document"]["cursor"] == "original"
        assert elapsed == 122
        if answer == "page":
            return {"kind": "page"}
        return {"kind": "error", "code": answer}

    scenario.time = SimpleNamespace(
        monotonic=lambda: 500 + elapsed,
        time=lambda: 6000 + elapsed + (step if elapsed >= 14 else 0),
        sleep=pause,
    )
    first = dict(expires_at="1970-01-01T01:42:00Z", next_cursor="original")
    evidence = SimpleNamespace(record=lambda name, **data: records.append((name, data)))

    def run():
        return scenario.check_expiry(
            evidence, SimpleNamespace(ok=exchange), first, 500, "one", "two"
        )

    if answer == "snapshot_expired":
        polls, reply = run()
        assert reply["code"] == answer
        assert len(polls) == 12 and polls[-1]["elapsed_since_receipt_s"] == 114
    else:
        with pytest.raises(RunError, match="Expected snapshot_expired"):
            run()
    assert requests == ["since"] * 12 + ["raw"]
    event, data = records[-1]
    assert event == "session_expiry" and data["elapsed_since_receipt_s"] == 122
    assert data["code"] == (None if answer == "page" else answer)
    assert data["response_kind"] == ("page" if answer == "page" else "error")
    assert "cursor" not in data


def test_late_start_is_not_proof_of_a_renewed_session():
    scenario = load_entry(load_catalog(ROOT / "catalog.toml")["QRY-002"].entry)
    scenario.time = SimpleNamespace(monotonic=lambda: 123)
    with pytest.raises(RunError, match="No evidence of session renewal"):
        scenario.check_expiry(None, None, {}, 0, "one", "two")
