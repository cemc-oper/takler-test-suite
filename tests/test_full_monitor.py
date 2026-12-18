"""Damage the received content, proof or sequence, never the reference."""

import asyncio
from copy import deepcopy
from hashlib import sha256
import json
from types import SimpleNamespace

import pytest

from takler_test_suite.full_monitor.reference import compare_record, line, verify
from takler_test_suite.full_monitor.view import View
from takler_test_suite.full_monitor.window import run
from takler_test_suite.harness.runtime import Evidence


@pytest.fixture(scope="module")
def trial(tmp_path_factory):
    evidence = Evidence(
        tmp_path_factory.mktemp("monitor"), SimpleNamespace(id="CAP-007"), "local"
    )
    result = asyncio.run(run(evidence, "small"))
    assert result == dict(size="small", compared=2, nodes=16, pages=1, changed=1)
    return evidence.directory


def records(directory):
    return [
        json.loads(row)
        for row in (directory / "installed-V.ndjson").read_bytes().splitlines()
    ]


def install(rows, *, bad=False):
    data = b"".join(map(line, rows))
    view = View((100, 0))
    view.add(0, len(rows), data)
    view.seal(
        dict(
            size=len(data),
            count=len(rows),
            sha256="0" * 64 if bad else sha256(data).hexdigest(),
        )
    )
    return view


def test_independent_meter_and_field_location(trial):
    path = json.loads((trial / "ready.json").read_text())["background"]["path"]
    old = next(r for r in records(trial)[1:] if r[1][0] == path)
    updated = next(
        r
        for r in map(
            json.loads, (trial / "installed-W.ndjson").read_bytes().splitlines()
        )
        if r[0] == "put" and r[1][0] == path
    )
    with pytest.raises(ValueError, match=path + "/runtime"):
        compare_record(updated, old)
    damaged = deepcopy(updated)
    damaged[1][4][2][16] = None
    with pytest.raises(ValueError, match=path + "/runtime/16"):
        compare_record(updated, damaged)


@pytest.mark.parametrize(
    "fault", ["generation", "gap", "digest", "order", "replacement", "attempt"]
)
def test_corrupt_batch(trial, fault):
    rows = records(trial)
    task = next(r for r in rows[1:] if r[1][3][1] == "task")
    if fault == "generation":
        task[1][3][5] = "old-generation"
        with pytest.raises(ValueError, match="wrong generation"):
            install(rows)
    elif fault == "gap":
        with pytest.raises(ValueError, match="page sequence"):
            View((100, 0)).add(1, 1, line(rows[0]))
    elif fault == "digest":
        with pytest.raises(ValueError, match="batch digest"):
            install(rows, bad=True)
    elif fault == "order":
        rows[2][1][2].reverse()
        with pytest.raises(ValueError, match="target preorder"):
            install(rows)
    else:
        old = install(rows)
        view = View((101, 0), old)
        if fault == "attempt":
            task[1][3][6] = task[1][4][2][4] = "later-attempt"
            with pytest.raises(ValueError, match="without removal"):
                view.add(0, 2, line(rows[0]) + line(task))
        else:
            remove = ["remove", task[1][0], *task[1][3][5:]]
            with pytest.raises(ValueError, match="replacement order"):
                view.add(0, 3, line(rows[0]) + line(task) + line(remove))
        assert old.table[task[1][0]].attempt != "later-attempt"


def test_forged_target_and_missing_reader(trial):
    reports = [
        row
        for row in json.loads((trial / "reader.json").read_text())
        if row["kind"] == "installed"
    ]
    with pytest.raises(ValueError, match="missing target"):
        verify(trial, reports[:1])
    reports[1]["target"][0] += 1
    with pytest.raises(ValueError, match="W/target"):
        verify(trial, reports)
