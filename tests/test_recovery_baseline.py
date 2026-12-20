from copy import deepcopy
from pathlib import Path

import pytest

from takler_test_suite.recovery import baseline


def sample(monkeypatch):
    expected = baseline.REFERENCE
    files = {
        k: {"path": "/build/" + k, "sha256": value}
        for k, value in expected["sha256"].items()
    }
    monkeypatch.setattr(baseline, "checksum", lambda p: expected["sha256"][p.name])
    return dict(
        role="release",
        release=deepcopy(expected["release"]),
        python="/build/python",
        parameters=deepcopy(expected["parameters"]),
        files=files,
    )


@pytest.mark.parametrize("fault", ["role", "digest", "swap", "api", "missing"])
def test_release_evidence(monkeypatch, fault):
    report = sample(monkeypatch)
    baseline.verify(report)
    if fault == "role":
        report["role"] = "candidate"
    elif fault == "swap":
        report["files"]["binding"]["path"] = report["files"]["native"]["path"]
    elif fault == "api":
        report["release"]["api"] += 1
    elif fault == "digest":
        report["files"]["go"]["sha256"] = "0" * 64
    else:
        del report["parameters"]["port"]
    with pytest.raises(ValueError):
        baseline.verify(report)


def test_pinned_samples_are_unchanged():
    for name, filename in (("commands", "commands.json"), ("state", "queued-v3.json")):
        assert (
            baseline.checksum(Path(baseline.ASSETS / filename))
            == baseline.REFERENCE["sha256"][name]
        )
