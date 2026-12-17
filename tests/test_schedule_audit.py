import asyncio
from copy import deepcopy
from types import SimpleNamespace

import pytest

from takler_test_suite.harness.runtime import Evidence
from takler_test_suite.schedule.audit import Difference, read, reconcile, token
from takler_test_suite.schedule.plan import inputs
from takler_test_suite.schedule.window import run


@pytest.fixture(scope="module")
def evidence(tmp_path_factory):
    evidence = Evidence(
        tmp_path_factory.mktemp("schedule"), SimpleNamespace(id="CAP-006"), "local"
    )
    asyncio.run(run(evidence, inputs("smoke")))
    data = read(evidence.directory)
    assert len(reconcile(data)) == 4
    return data


@pytest.mark.parametrize(
    "fault,reason",
    [
        ("omit", "authorized count 0"),
        ("duplicate", "authorized count 2"),
        ("target", "input target"),
        ("stale", "generation"),
        ("timestamp", "effective write"),
        ("receipt", "receipt count 2"),
        ("early", "causal order"),
        ("wrong_attempt", "identity"),
    ],
)
def test_first_mismatch(evidence, fault, reason):
    data = deepcopy(evidence)
    paths = data["ready"]["paths"]
    receipt = next(r for r in data["receipts"] if r["path"] == paths[4])
    samples = data["service"]["samples"]
    auth = next(s for s in samples if s[1:3] == ["authorized", token(paths[4])])
    if fault == "omit":
        samples.remove(auth)
    elif fault == "duplicate":
        samples.append(auth)
    elif fault == "target":
        next(op for op in data["operations"] if op["id"] == 0)["path"] = paths[1]
    elif fault == "stale":
        receipt["generation"] = "old"
    elif fault == "timestamp":
        samples.remove(
            next(s for s in samples if s[1:3] == ["applied", token(paths[0])])
        )
    elif fault == "receipt":
        data["receipts"].append(receipt)
    elif fault == "early":
        auth[0] = data["service"]["start"]["ns"]
    elif fault == "wrong_attempt":
        auth[3] = "other"
    with pytest.raises(Difference, match=reason) as caught:
        reconcile(data)
    assert caught.value.item == 0


def test_effective_write_and_wakeup_are_independent_evidence(evidence):
    data = deepcopy(evidence)
    assert data["ready"]["mode"] == "candidate"
    samples = data["service"]["samples"]
    samples[:] = [sample for sample in samples if sample[1] != "notified"]
    with pytest.raises(Difference, match="missing notification"):
        reconcile(data)
