"""The observer must not select a receiver for the measured process."""

import os
from pathlib import Path
import sys
from types import ModuleType

import pytest

from takler_test_suite.harness import installation as evidence


def test_capture_does_not_import_extensions(monkeypatch):
    for name in evidence.PACKAGES:
        monkeypatch.delitem(sys.modules, name, raising=False)
        monkeypatch.delitem(sys.modules, f"{name}.{name}", raising=False)
    inputs = {"case": Path(__file__).resolve()}
    record = evidence.capture("driver", inputs=inputs)
    assert all(name not in sys.modules for name in evidence.PACKAGES)
    assert record["query"]["receiver"] is None
    assert not any(row["loaded"] for row in record["packages"].values())
    evidence.verify(record, program=sys.executable, inputs=inputs, libraries={})
    with pytest.raises(ValueError, match="interpreter"):
        evidence.verify(record, program=inputs["case"], inputs=inputs, libraries={})
    with pytest.raises(ValueError, match="inputs"):
        evidence.verify(record, program=sys.executable, inputs={}, libraries={})
    with pytest.raises(ValueError, match="Missing"):
        evidence.artifact("unknown")


@pytest.mark.parametrize("receiver", ["python", "standalone", "combined"])
def test_receiver_evidence(monkeypatch, tmp_path, receiver):
    libraries = {}
    for name in evidence.RECEIVERS.values():
        monkeypatch.delitem(sys.modules, name, raising=False)
        monkeypatch.delitem(sys.modules, f"{name}.{name}", raising=False)
    if receiver != "python":
        name = evidence.RECEIVERS[receiver]
        with pytest.raises(ValueError, match="Missing native"):
            evidence.capture("client", inputs={}, receiver=receiver, pages=1)
        for module_name, file in [(name, "entry.py"), (f"{name}.{name}", "lib.so")]:
            module = ModuleType(module_name)
            module.__file__ = str(tmp_path / file)
            Path(module.__file__).write_bytes(b"example")
            module.API_VERSION = 1
            if receiver == "combined":
                module.SUMMARY_API = 1
            monkeypatch.setitem(sys.modules, module_name, module)
        libraries[name] = tmp_path / "lib.so"
    record = evidence.capture(
        "client", inputs={}, receiver=receiver, pages=3, fallback=int(bool(libraries))
    )
    assert record["query"]["receiver"] == receiver
    evidence.verify(record, program=sys.executable, inputs={}, libraries=libraries)
    if libraries:
        libraries[name].write_bytes(b"changed")
        with pytest.raises(ValueError, match="library"):
            evidence.verify(
                record, program=sys.executable, inputs={}, libraries=libraries
            )


def test_external_and_invalid_counts():
    record = evidence.external(
        "executor", os.getpid(), sys.executable, "test", inputs={}
    )
    evidence.verify(record, program=sys.executable, inputs={}, libraries={})
    with pytest.raises(ValueError, match="mismatch"):
        evidence.external("executor", os.getpid(), __file__, "test", inputs={})
    for pages in (-1, True, 2.0, 1):
        with pytest.raises(ValueError):
            evidence.capture("client", inputs={}, pages=pages)
