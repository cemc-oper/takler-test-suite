"""Exercise a pinned suite with a real temporary Git index and no load."""

import subprocess
import sys

import pytest

from takler_test_suite.checkpoints import batch as checkpoints
from takler_test_suite.full_monitor import batch as monitor
from takler_test_suite.harness.monitoring import matrix_machine as host


def test_staging_rejects_drift_or_an_uncommitted_service(tmp_path, monkeypatch):
    repo = tmp_path / "suite"
    repo.mkdir()

    def git(*args):
        return subprocess.check_output(["git", *args], cwd=repo, text=True).strip()

    git("init", "-q", "--object-format=sha1")
    source = repo / "source"
    source.write_text("first")
    git("add", "source")
    tree = git("write-tree")
    monkeypatch.setattr(host, "ROOT", repo)
    service = dict(dirty=False)
    monkeypatch.setattr(
        host,
        "environment",
        lambda: dict(
            logging_backend=dict(name="StdlibBackend", loguru=None),
            clock=host.CONFIG["clock"],
            suite=dict(dirty=True),
            takler=service,
        ),
    )

    class ReachedProbe(Exception):
        pass

    def probe():
        raise ReachedProbe

    monkeypatch.setattr(host, "go_build", probe)
    with pytest.raises(ValueError, match="clean checkouts"):
        host.machine(tmp_path)
    with pytest.raises(ReachedProbe):
        host.machine(tmp_path, suite_tree=tree)
    service["dirty"] = True
    with pytest.raises(ValueError, match="clean checkouts"):
        host.machine(tmp_path, suite_tree=tree)
    service["dirty"] = False
    for invalid in ("", "x" * 40, "0" * 40):
        with pytest.raises(ValueError, match="tree changed"):
            host.machine(tmp_path, suite_tree=invalid)
    extra = repo / "extra"
    extra.touch()
    with pytest.raises(ValueError, match="tree changed"):
        host.machine(tmp_path, suite_tree=tree)
    extra.unlink()
    source.write_text("changed")
    with pytest.raises(ValueError, match="tree changed"):
        host.machine(tmp_path, suite_tree=tree)
    git("add", "source")
    with pytest.raises(ValueError, match="tree changed"):
        host.machine(tmp_path, suite_tree=tree)


@pytest.mark.parametrize("module", [monitor, checkpoints])
def test_only_new_batches_accept_an_explicit_tree(tmp_path, monkeypatch, module):
    tree = "f" * 40
    root = tmp_path / "output"
    args = ["batch", "--runs-dir", str(root), "--suite-tree", tree]
    for flags in [[], ["--verify"], ["--execute", "--resume"]]:
        monkeypatch.setattr(sys, "argv", args + flags)
        with pytest.raises(SystemExit) as rejected:
            module.main()
        assert rejected.value.code == 2
    monkeypatch.setattr(sys, "argv", args + ["--execute"])

    class ReachedProvenance(Exception):
        pass

    def stop_at_provenance(path, suite_tree=None):
        assert suite_tree == tree and path == root
        raise ReachedProvenance

    target = "machine" if module is monitor else "candidate"
    monkeypatch.setattr(module, target, stop_at_provenance)
    with pytest.raises(ReachedProvenance):
        module.main()
