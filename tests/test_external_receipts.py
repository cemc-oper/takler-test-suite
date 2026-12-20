from copy import deepcopy
import json
from uuid import uuid4

import pytest

from takler_test_suite.harness.runtime import RunError
from takler_test_suite.recovery.local import submit
from takler_test_suite.recovery.oracle import Expected, compare, checkpoint_differences
from takler_test_suite.recovery.receipts import Journal, Ticket, digest, read_history

SCOPE = dict(scope="forecast-20261220T00Z-r1", submitter="test")
START = ("intent", "accepted", "started")


@pytest.fixture
def journal(tmp_path):
    return Journal(tmp_path / "journal", **SCOPE, page_size=2)


@pytest.fixture
def target():
    return Ticket("/flow/a", str(uuid4()), str(uuid4()))


@pytest.mark.parametrize("result", ["complete", "abort"])
def test_receipts_without_server_or_monitor(journal, target, result):
    with submit(journal, target) as job:
        expected = Expected(target, START, job.job, job.unit)
        assert job.alive()
        with pytest.raises(RunError, match="fenced"):
            read_history(journal.path, **SCOPE)
        journal.snapshot(fenced=True)
        alive = read_history(journal.path, **SCOPE)
        assert compare([expected], alive) == 1
        assert checkpoint_differences(
            dict(runtime={"nodes": {}}, secrets={"job_passwords": {}}), [expected]
        )["missing"] == [target.ticket]
        job.finish(result)
        assert not job.alive()
        journal.snapshot(fenced=True)
        final = Expected(
            target,
            START + ("completed" if result == "complete" else "failed",),
            job.job,
            job.unit,
        )
        rows = read_history(journal.path, **SCOPE, minimum=4)
        assert compare([final], rows) == 1
        with pytest.raises(RunError, match="Missing"):
            compare([final], alive)
        with pytest.raises(RunError, match="repeated"):
            compare([expected], rows)
        with pytest.raises(RunError, match="late"):
            compare([], rows)
        assert journal.path.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize(
    "mutation,reason",
    [
        ("last", "page"),
        ("truncate", "range"),
        ("generation", "binding"),
        ("copy", "Multiple"),
        ("birth", "identity"),
        ("another", "Multiple"),
        ("number", "order"),
        ("seal", "digest"),
    ],
)
def test_independent_fault_detection(journal, target, mutation, reason):
    with submit(journal, target) as job:
        item = Expected(target, START, job.job, job.unit)
        doc = deepcopy(journal.snapshot(fenced=True))
        pages = doc["pages"]
        first = pages[0]["rows"]
        if mutation == "last":
            pages.pop()
        elif mutation == "truncate":
            pages.pop()
            pages[0]["last"] = True
        elif mutation == "generation":
            first[1]["generation"] = str(uuid4())
        elif mutation == "birth":
            first[1]["unit"] += "1"
        elif mutation in ("copy", "another"):
            changed = dict(first[1], seq=4)
            if mutation == "another":
                changed.update(job="other", unit="different")
            pages[-1]["rows"].append(changed)
            doc["through"] = 4
        elif mutation == "number":
            first[1]["seq"] = 3
        if mutation == "seal":
            doc["revision"] = "a" * 64
        else:
            doc["revision"] = digest(
                {
                    k: v
                    for k, v in doc.items()
                    if k not in ("revision", "observed_ns", "utc_ns")
                }
            )
        journal.path.write_text(json.dumps(doc))
        with pytest.raises(RunError, match=reason):
            compare([item], read_history(journal.path, **SCOPE))


def test_empty_requires_coverage_and_truncation_is_not_empty(journal):
    journal.snapshot(fenced=True)
    assert read_history(journal.path, **SCOPE) == []
    with pytest.raises(RunError, match="coverage"):
        read_history(journal.path, scope="other", submitter="test")
    journal.path.write_bytes(journal.path.read_bytes()[:-1])
    with pytest.raises(ValueError):
        read_history(journal.path, **SCOPE)


def test_distinct_attempts_do_not_hide_two_real_acceptances(journal, target):
    second = Ticket(target.path, target.generation, str(uuid4()))
    with submit(journal, target) as a, submit(journal, second) as b:
        assert a.alive() and b.alive() and a.unit != b.unit
        journal.snapshot(fenced=True)
        expected = [Expected(job.target, START, job.job, job.unit) for job in [a, b]]
        with pytest.raises(RunError, match="Multiple business"):
            compare(expected, read_history(journal.path, **SCOPE))
    assert all(
        json.loads((job.directory / "reaped.json").read_text())["returncode"] < 0
        for job in (a, b)
    )
    assert not any((job.directory / "kernel-exit.json").exists() for job in (a, b))


def test_missing_terminal_evidence_and_old_position(journal, target):
    journal.append(target, "intent", proof="before")
    journal.snapshot(fenced=True)
    old = journal.path.read_bytes()
    journal.append(target, "not_started", proof="not dispatched")
    journal.snapshot(fenced=True)
    expected = Expected(target, ("intent", "not_started"))
    assert not compare([expected], read_history(journal.path, **SCOPE))
    journal.path.write_bytes(old)
    with pytest.raises(RunError, match="range"):
        read_history(journal.path, **SCOPE, minimum=2)
    with pytest.raises(RunError, match="Missing"):
        compare([expected], read_history(journal.path, **SCOPE))
