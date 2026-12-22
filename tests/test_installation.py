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


def test_only_accept_published_counters():
    from types import SimpleNamespace

    client = SimpleNamespace(_last_summary=None)
    with pytest.raises(ValueError, match="published"):
        evidence.capture("client", inputs={}, client=client)
    usage = client._last_summary = SimpleNamespace(
        source="python", python_pages=3, native_pages=0, fallback_pages=0
    )
    record = evidence.capture("client", inputs={}, client=client)
    assert record["published"] and record["query"]["pages"] == 3
    with pytest.raises(ValueError, match="published"):
        evidence.capture("client", inputs={}, client=client, pages=5)
    usage.native_pages = 1
    with pytest.raises(ValueError, match="Inconsistent"):
        evidence.capture("client", inputs={}, client=client)
    usage.source = "combined"
    with pytest.raises(ValueError, match="Inconsistent"):
        evidence.capture("client", inputs={}, client=client)


@pytest.fixture
def portable(tmp_path):
    import json
    from zipfile import ZipFile

    prefix = tmp_path / "env"
    program = prefix / "bin/python"
    program.parent.mkdir(parents=True)
    program.write_bytes(b"python")
    site = prefix / "site-packages"
    wheel = tmp_path / "takler-1-py3-none-any.whl"
    with ZipFile(wheel, "w") as archive:
        for name in (
            "takler/__init__.py",
            "takler/client.py",
            "takler-1.dist-info/METADATA",
        ):
            archive.writestr(name, name)
            path = site / name
            path.parent.mkdir(exist_ok=True, parents=True)
            path.write_text(name)
    manifest = tmp_path / "manifest.json"
    spec = dict(
        wheel=wheel.name, version="1", sha256=evidence.artifact(wheel)["sha256"]
    )
    manifest.write_text(json.dumps(dict(format=2, packages=dict(takler=spec))))
    packages = {n: dict(version=None, loaded=False) for n in evidence.PACKAGES}
    packages["takler"] = dict(
        version="1",
        loaded=True,
        site=str(site),
        entry=evidence.artifact(site / "takler/__init__.py"),
    )
    record = dict(
        program=evidence.artifact(program),
        prefix=str(prefix),
        inputs={},
        role="client",
        origins={"takler.client": str(site / "takler/client.py")},
        schema=1,
        packages=packages,
        query=dict(receiver="python", pages=1, fallback=0),
        published=True,
    )
    return record, dict(
        program=program, inputs={}, manifests={"takler": manifest}, receiver="python"
    )


@pytest.mark.parametrize(
    "defect",
    [
        "source",
        "payload",
        "version",
        "entry",
        "command",
        "dormant",
        "residual",
        "empty",
        "unpublished",
        "native",
    ],
)
def test_bind_distributions_to_the_running_process(portable, defect):
    record, args = portable
    assert set(evidence.verify_install(record, **args)) == {"takler"}
    package = record["packages"]["takler"]
    if defect == "source":
        record["origins"]["takler.client"] = __file__
    elif defect == "payload":
        Path(record["origins"]["takler.client"]).write_bytes(b"other")
    elif defect == "version":
        package["version"] = "2"
    elif defect == "entry":
        package["entry"] = evidence.artifact(__file__)
    elif defect == "command":
        args["command"] = __file__
    elif defect == "dormant":
        record["packages"]["takler_summary_kernel"]["version"] = "0.1.0"
    elif defect == "residual":
        record["packages"]["takler_core_native"]["unregistered"] = True
    elif defect == "empty":
        record["query"]["pages"] = 0
    elif defect == "unpublished":
        record["published"] = False
    elif defect == "native":
        args["native_required"] = True
    with pytest.raises(ValueError):
        evidence.verify_install(record, **args)
