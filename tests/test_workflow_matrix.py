"""Require one run per cell without exposing private receipts."""

from pathlib import Path
import sys

import pytest

from takler_test_suite.harness.monitoring.qualification import workflows
from takler_test_suite.harness.runtime import RunError
from takler_test_suite.workflow import matrix
from takler_test_suite.workflow.review import compare


def test_no_argument_matrix_only_previews(monkeypatch, capsys):
    monkeypatch.setattr(sys, "argv", ["matrix"])
    monkeypatch.setattr(matrix, "execute", lambda *a: pytest.fail("ran real commands"))
    monkeypatch.setattr(
        matrix, "evaluate", lambda *a, **k: pytest.fail("read private directories")
    )
    matrix.main()
    text = capsys.readouterr().out
    assert text.count("EXE-004") == 12 and text.count("compatibility ") == 5
    assert "W01 python grpc" in text and "W12 go http" in text
    assert "44 forecast jobs" in text


@pytest.mark.parametrize(
    "argv",
    [
        ["--output", "here"],
        ["--verify"],
        ["--execute", "--export"],
        ["--export", "--runs-dir", "here"],
    ],
)
def test_matrix_requires_an_explicit_mode_and_paths(monkeypatch, argv):
    monkeypatch.setattr(sys, "argv", ["matrix", *argv])
    with pytest.raises(SystemExit) as stopped:
        matrix.main()
    assert stopped.value.code == 2


def test_batch_refuses_overlapping_existing_or_public_dirs(tmp_path):
    work, compat, out = (tmp_path / name for name in ("workflow", "compat", "out"))
    for nested in (work, work / "sub", compat / "sub", tmp_path):
        with pytest.raises(RunError):
            matrix.directories(work, compat, nested)
    out.mkdir(mode=0o700)
    with pytest.raises(RunError):
        matrix.execute(work, compat, out)
    out.chmod(0o755)
    with pytest.raises(ValueError):
        matrix.directories(work, compat, out)
    with pytest.raises(ValueError):
        matrix.directories(Path.cwd(), compat, tmp_path / "new")


def test_driver_stops_on_first_failed_route(monkeypatch, tmp_path):
    called = []

    def trial(command, env, cwd):
        assert command[2] == "run.py" and Path(command[4]) == tmp_path / "work"
        called.append(env["SCENARIO_FORECAST"])
        return matrix.subprocess.CompletedProcess(command, int(len(called) == 3))

    monkeypatch.setattr(matrix.subprocess, "run", trial)
    with pytest.raises(RunError, match="W03"):
        matrix.execute(tmp_path / "work", tmp_path / "legacy", tmp_path / "out")
    assert called == ["W01", "W02", "W03"]


def summaries():
    # Aggregate comparisons only. The CLI also requires the raw journals,
    # sidecars, artifacts, monitor views and process exits of each run.
    trials = []
    for index, cell in enumerate(workflows()):
        steps = ["prepare", "left", "right"] + (
            ["merge"] if int(cell["merge_runs"]) else []
        )
        trials.append(
            dict(
                row=dict(
                    first=cell["first_result"],
                    final=cell["final_result"],
                    graph_sha256=cell["child_client"],
                    outcome_sha256=cell["scenario"],
                ),
                jobs=[
                    dict(step=name, child_reports=5 if name == "prepare" else 2)
                    for name in steps
                ],
                session=index,
                generation=index,
                start=2 * index,
                end=2 * index + 1,
                attempts=[(index, name) for name in steps],
                processes=[(index, i) for i in range(len(steps))],
                templates="same",
                components=dict(child=cell["child_client"], orvix="same"),
            )
        )
    return trials


@pytest.mark.parametrize(
    "edit",
    [
        "missing",
        "attempts",
        "processes",
        "session",
        "generation",
        "overlap",
        "template",
        "child",
        "package",
        "graph",
        "pair",
        "transport",
        "reports",
        "steps",
    ],
)
def test_matching_totals_are_not_sufficient(edit):
    trials = summaries()
    rows, jobs = compare(trials)
    assert len(rows) == 12 and len(jobs) == 44
    current = trials[-1]
    if edit == "missing":
        trials.pop()
    elif edit in ("attempts", "processes", "session", "generation"):
        current[edit] = trials[0][edit]
    elif edit == "overlap":
        current["start"] = trials[-2]["end"]
    elif edit == "template":
        current["templates"] = "different"
    elif edit in ("child", "package"):
        current["components"][edit] = "different"
    elif edit == "graph":
        current["row"]["graph_sha256"] = "different"
    elif edit == "pair":
        current["row"]["outcome_sha256"] = "different"
    elif edit == "transport":
        for t in trials[-2:]:
            t["row"]["outcome_sha256"] = "different"
    elif edit == "reports":
        current["jobs"][0]["child_reports"] = 4
    else:
        current["jobs"][1]["step"] = "right"
    with pytest.raises(RunError):
        compare(trials)
