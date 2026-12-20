from types import SimpleNamespace

import pytest

from takler_test_suite.cancellation.matrix import GROUPS
from takler_test_suite.cancellation.verify import (
    OUTCOMES,
    check_reply,
    detects,
    tokens,
    unique_request,
)
from takler_test_suite.harness.runtime import LocalService, RunError
from takler_test_suite.recovery.inputs import A, OTHER


def test_plan_matches_independent_expectations():
    assert [name for names in GROUPS.values() for name in names] == list(OUTCOMES)
    assert len(GROUPS) == 12
    assert len(OUTCOMES) == 20


def test_never_ping_before_all_owners_known():
    service = SimpleNamespace(
        ports=[5000, 5001], port=5001, process=SimpleNamespace(pid=123)
    )
    grpc = "LISTEN *:5000 users:(pid=123,fd=2)"
    http = "LISTEN *:5001 users:(pid=123,fd=3)"
    assert not LocalService._owns_listener(service, [])
    assert not LocalService._owns_listener(service, [grpc])
    assert not LocalService._owns_listener(service, [grpc, "LISTEN *:5001 "])
    assert LocalService._owns_listener(service, [grpc, http])
    with pytest.raises(RunError, match="ownership mismatch"):
        LocalService._owns_listener(
            service, ["LISTEN *:5000 ", http.replace("123", "456")]
        )


def test_external_evidence_checks_intent_and_one_exact_request():
    doc = dict(version=1, operation="op", binding="key")
    call = dict(kind="call", boot_ns=2, attempt="id", **doc)
    sent = dict(kind="sent", **doc)
    recorded = dict(kind="persisted", boot_ns=1, phase="unknown")
    server = [recorded, call, sent]
    args = ([dict(kind="received", **doc)], 1, "op", "id", "key")
    unique_request(server, *args, [doc])
    with pytest.raises(RunError, match="Wrong external call count"):
        unique_request(server + [call], *args, [doc])
    with pytest.raises(RunError, match="Unrecorded"):
        unique_request([call, sent], *args, [doc])
    with pytest.raises(RunError, match="Foreign"):
        unique_request(server, *args, [dict(doc, binding="other")])
    with pytest.raises(RunError, match="Wrong reply"):
        check_reply(doc, dict(doc, binding="other", verdict="accepted"), "accepted")
    with pytest.raises(RunError, match="Verifier missed"):
        detects(
            "Wrong reply", check_reply, doc, dict(doc, verdict="accepted"), "accepted"
        )


def commits():
    for n, (state, holders) in enumerate(
        [
            ("queued", []),
            ("active", [A]),
            ("aborted", []),
            ("aborted", [OTHER]),
            ("aborted", []),
        ]
    ):
        yield dict(
            status=state,
            attempt="a" if n else None,
            boot_ns=n + 1,
            holders=holders,
            value=len(holders),
            competitor="b" if n >= 3 else None,
            rival="submitted" if n == 3 else "complete" if n == 4 else "queued",
        )


@pytest.mark.parametrize(
    ("index", "difference"),
    [
        (1, {"holders": [OTHER]}),
        (1, {"value": 2}),
        (1, {"competitor": "b"}),
        (1, {"attempt": "unexpected"}),
        (2, {"boot_ns": 2}),
        (3, {"competitor": "c"}),
        (4, {"holders": [OTHER], "value": 1}),
    ],
)
def test_verifier_rejects_wrong_reservation(index, difference):
    rows = list(commits())
    assert tokens(rows, "a", "aborted", 3, "b")[0] == 3
    rows[index].update(difference)
    with pytest.raises(RunError):
        tokens(rows, "a", "aborted", 3, "b")
