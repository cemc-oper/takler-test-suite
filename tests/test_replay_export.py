import csv
import json

import pytest

from takler_test_suite.replay import baseline, export
from takler_test_suite.replay.ledger import latency


def batch(root):
    plan = baseline.trials("WARNING", "eps-force")
    env = {"suite": {"commit": "unit"}, "logging_backend": {"name": "StdlibBackend"}}
    inputs = {"seed": 20261216}
    (root / "plan.json").write_text(
        json.dumps(
            dict(
                environment=dict(env, background="private note"),
                inputs=inputs,
                trials=plan,
            )
        )
    )
    stats = latency([dict(due=1, sent=1.25, finished=2.5, outcome="timeout")])
    rows = [
        dict(
            item,
            run=f"cap-005-unit{i}",
            versions=env,
            inputs=inputs,
            result="failed",
            performance={"status": "unverified"},
            observation="complete",
            differences=[dict(id="step-1", stage="operation", path="private path")],
            difference_ids=["step-1"],
            resources={},
            balance=None,
            matched={"alter_add_variable": 8},
            force=dict(by_outcome={"timeout": {"set": 1}}),
            peak=None,
            reads=None,
            cleanup=dict(server=True, replay=True),
            uncovered={"label": 0},
            timing={"elapsed_s": 60},
            summary=dict(channels={"force": stats}, retries=latency([])),
        )
        for i, item in enumerate(plan)
    ]
    data = dict(planned=len(rows), complete=True, trials=rows)
    (root / "summary.json").write_text(json.dumps(data))
    return data


def test_export_keeps_failed_trials_and_marks_warmup(tmp_path, capsys):
    batch(tmp_path)
    export.main(["--table", "trials", str(tmp_path)])
    output = capsys.readouterr().out
    assert "private" not in output
    rows = list(csv.DictReader(output.splitlines()))
    assert [r["warmup"] for r in rows] == ["True", "False", "False", "False"]
    assert all(r["result"] == "failed" and r["timeout_set"] == "1" for r in rows)
    assert rows[1]["operation_diffs"] == "1" and rows[1]["state_diffs"] == "0"
    assert rows[1]["ping_clean"] == ""
    assert (
        rows[1]["matched_force"] == "0" and rows[1]["matched_alter_add_variable"] == "8"
    )

    export.main(["--table", "latency", str(tmp_path)])
    rows = list(csv.DictReader(capsys.readouterr().out.splitlines()))
    assert [r["channel"] for r in rows] == ["force"] * 4
    assert rows[1]["timeout"] == "1" and rows[1]["ok"] == "0"
    assert float(rows[1]["before_send_ms_p95"]) == 250
    assert float(rows[1]["after_send_ms_p95"]) == 1250
    assert float(rows[1]["total_ms_p95"]) == 1500
    assert rows[1]["service_ms_n"] == "0" and rows[1]["service_ms_max"] == ""


@pytest.mark.parametrize(
    "problem",
    [
        "partial",
        "duplicate",
        "order",
        "inputs",
        "version",
        "outcomes",
        "sent",
        "unsafe",
    ],
)
def test_export_rejects_bad_evidence_before_writing(tmp_path, capsys, problem):
    data = batch(tmp_path)
    row = data["trials"][-1]
    if problem == "partial":
        data["complete"] = False
    elif problem == "duplicate":
        row["run"] = data["trials"][0]["run"]
    elif problem == "order":
        data["trials"].reverse()
    elif problem == "inputs":
        row["inputs"] = {}
    elif problem == "version":
        row["versions"] = dict(row["versions"], suite={"commit": "changed"})
    elif problem == "outcomes":
        row["summary"]["channels"]["force"]["outcomes"] = {}
    elif problem == "sent":
        row["summary"]["channels"]["force"]["sent"] = 0
    elif problem == "unsafe":
        channels = row["summary"]["channels"]
        channels["=private"] = channels.pop("force")
    (tmp_path / "summary.json").write_text(json.dumps(data))
    with pytest.raises(SystemExit) as error:
        export.main(["--table", "latency", str(tmp_path)])
    assert error.value.code == 2
    assert capsys.readouterr().out == ""


def test_export_requires_compatible_inputs_and_versions(tmp_path, capsys):
    left = tmp_path / "left"
    right = tmp_path / "right"
    for directory in (left, right):
        directory.mkdir()
        batch(directory)
    plan = json.loads((right / "plan.json").read_text())
    data = json.loads((right / "summary.json").read_text())
    log = {"name": "LoguruBackend", "loguru": "0.7.3"}
    plan["environment"]["logging_backend"] = log
    for row in data["trials"]:
        row["run"] += "b"
        row["versions"]["logging_backend"] = log
    (right / "summary.json").write_text(json.dumps(data))
    (right / "plan.json").write_text(json.dumps(plan))
    args = ["--table", "trials", str(left), str(right)]
    export.main(args)
    rows = list(csv.DictReader(capsys.readouterr().out.splitlines()))
    assert [r["backend"] for r in rows] == ["StdlibBackend"] * 4 + ["LoguruBackend"] * 4
    plan["environment"]["clock"] = "other"
    (right / "plan.json").write_text(json.dumps(plan))
    with pytest.raises(SystemExit):
        export.main(args)
    assert capsys.readouterr().out == ""


def test_latency_keeps_peak_and_overlap_subsets_separate(tmp_path):
    row = batch(tmp_path)["trials"][0]
    sample = latency([dict(due=1, sent=1, finished=1.1, outcome="ok")])
    row.update(
        summary=dict(channels={"query": sample}, retries=latency([])),
        peak=sample,
        ping=dict(sample, peak=sample),
        checkpoint=dict(groups={"overlap": sample, "outside": latency([])}),
        reads=dict(traffic_by_kind=dict(query=dict(rpc_calls=2, reply_bytes=107))),
    )
    channels = {r["channel"]: r for r in export.latency(row)}
    assert set(channels) == {"query", "ping", "ping_peak", "child_peak", "save_overlap"}
    assert (
        channels["query"]["rpc_calls"] == 2 and channels["query"]["reply_bytes"] == 107
    )
    assert channels["save_overlap"]["rpc_calls"] is None
