from zipfile import ZipFile
from hashlib import sha256

import pytest

from takler_test_suite.harness.benchmark_install import (
    CORE,
    LEGACY,
    MAIN,
    sources,
    check_short,
)
from takler_test_suite.harness.installed_runtime import (
    CHECKSUM,
    MANIFEST,
    inventory,
    pinned_service,
)
from takler_test_suite.harness.runtime import RunError


def test_only_legacy_receiver_may_cross_wheel_sets():
    assert sources("s6-standalone", "old", "new") == {MAIN: "new", LEGACY: "old"}
    assert sources("s6-combined", "old", "new") == {MAIN: "new", CORE: "new"}
    assert sources("s5-full", "old", "new") == {MAIN: "old", CORE: "old", LEGACY: "old"}
    assert sources("s6-pure", "old", "new") == {MAIN: "new"}


def test_pinned_runtime_rejects_partial_or_untrusted_manifests(tmp_path, monkeypatch):
    monkeypatch.delenv(CHECKSUM, raising=False)
    monkeypatch.delenv(MANIFEST, raising=False)
    assert pinned_service() is None
    path = tmp_path / "manifest.json"
    path.write_text("{}")
    monkeypatch.setenv(MANIFEST, str(path))
    with pytest.raises(ValueError, match="checksum"):
        pinned_service()
    monkeypatch.setenv(CHECKSUM, "0" * 64)
    with pytest.raises(ValueError, match="Unexpected"):
        pinned_service()
    monkeypatch.setenv(CHECKSUM, sha256(path.read_bytes()).hexdigest())
    with pytest.raises(ValueError, match="two-wheel"):
        pinned_service()


@pytest.mark.parametrize("change", ["new", "missing", "changed", "linked"])
def test_check_unloaded_wheel_content(tmp_path, change):
    wheel = tmp_path / "sample.whl"
    package = tmp_path / "takler"
    package.mkdir()
    payload = package / "late.py"
    payload.write_bytes(b"late")
    with ZipFile(wheel, "w") as archive:
        archive.write(payload, "takler/late.py")
    inventory(tmp_path, MAIN, wheel)
    if change == "new":
        (package / "foreign.py").touch()
    elif change == "missing":
        payload.unlink()
    elif change == "changed":
        payload.write_bytes(b"changed")
    else:
        payload.rename(tmp_path / "other.py")
        payload.symlink_to(tmp_path / "other.py")
    with pytest.raises(ValueError):
        inventory(tmp_path, MAIN, wheel)


@pytest.mark.parametrize(
    "fault", ["pid", "attempt", "unexpected", "missing", "outside", "time"]
)
def test_short_command_provenance(fault):
    installation = dict(
        probe=dict(
            program=dict(path="/env/bin/python"),
            packages={MAIN: dict(site="/env/site")},
        ),
        cli=dict(path="/env/bin/cli"),
    )
    usage = dict(pid=2, begin=1, end=20, wall_ns=19, cpu_s=0.1, rss_kib=1000)
    receipt = dict(
        begin_boot_ns=1,
        end_boot_ns=10,
        operation="init",
        attempt="job",
        pid=2,
        executable="/env/bin/python",
        command="/env/bin/cli",
        modules={"takler.client._console": "/env/site/takler/client/_console.py"},
    )
    check_short(receipt, usage, installation, "init", "job")
    if fault in {"pid", "attempt"}:
        receipt[fault] = None
    elif fault == "unexpected":
        receipt["modules"][CORE] = "/env/site/core.py"
    elif fault == "missing":
        receipt["modules"].clear()
    elif fault == "outside":
        receipt["modules"]["takler.client._console"] = "/env/site/takler/../fake.py"
    elif fault == "time":
        usage["wall_ns"] += 1
    with pytest.raises(RunError):
        check_short(receipt, usage, installation, "init", "job")
