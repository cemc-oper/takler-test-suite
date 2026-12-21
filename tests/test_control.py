from types import SimpleNamespace

import pytest

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.control import batch
from takler_test_suite.harness.loader import load_entry
from takler_test_suite.harness.runtime import RunError
from takler_test_suite.paths import ROOT


def test_batch_checks_order_effect_and_partial_failure():
    saved = {}
    evidence = SimpleNamespace(
        write_json=lambda name, value: saved.update({name: value})
    )
    response = SimpleNamespace(
        returncode=1,
        stdout="[0] /f/a success effect=none: success\n[1] /f/b flow_state effect=none: flow_state\n[2] /f/c success effect=applied: success\n",
        stderr="batch_failed: processed=3 succeeded=2 failed=1\n",
    )
    service = SimpleNamespace(client=lambda *args, **kwargs: response)
    expected = [
        ("/f/a", "success", "none"),
        ("/f/b", "flow_state", "none"),
        ("/f/c", "success", "applied"),
    ]
    assert batch(evidence, service, "mixed", "force", expected=expected) == expected
    assert saved["mixed.json"]["exit_code"] == 1
    with pytest.raises(RunError, match="per-item outcomes"):
        batch(
            evidence, service, "reordered", "force", expected=list(reversed(expected))
        )
    response.stdout = response.stdout.replace("[2]", "[3]")
    with pytest.raises(RunError, match="per-item outcomes"):
        batch(evidence, service, "missing-index", "force", expected=expected)


@pytest.mark.parametrize(
    "kind,flag", [("go", "--recursive=false"), ("python", "--no-recursive")]
)
@pytest.mark.parametrize("state", ["active", "complete"])
def test_force_batch_uses_installed_cli_flags(kind, flag, state):
    scenario = load_entry(load_catalog(ROOT / "catalog.toml")["CTL-003"].entry)
    saved = {}
    evidence = SimpleNamespace(
        write_json=lambda name, value: saved.update({name: value})
    )

    def client(*args, allow_failure):
        assert args == ("force", flag, state, "/f/a", "/f/b")
        assert allow_failure
        return SimpleNamespace(returncode=1, stdout="", stderr="unknown flag")

    service = SimpleNamespace(client_kind=kind, client=client)
    with pytest.raises(RunError, match="per-item outcomes"):
        scenario.force(
            evidence,
            service,
            "force",
            state,
            "/f/a",
            "/f/b",
            expected=[("/f/a", "success", "none"), ("/f/b", "flow_state", "none")],
        )
    assert saved["force.json"] == dict(
        command="force", exit_code=1, stdout="", stderr="unknown flag", items=[]
    )
