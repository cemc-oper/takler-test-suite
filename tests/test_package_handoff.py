"""API 10 by itself cannot identify either side of a package handoff."""

from copy import deepcopy
from pathlib import Path
from types import SimpleNamespace

import pytest

from takler_test_suite.harness.runtime import EnvironmentBlocked, RunError
from takler_test_suite.recovery import package_handoff as packages
from takler_test_suite.recovery import transfer
from takler_test_suite.recovery.review_handoff import verify_direction


def test_package_cases_keep_both_apis_and_the_repair_order():
    trials = transfer.package_cases()
    assert [r.name for r in trials] == [f"P{i:02d}" for i in range(1, 13)]
    assert [r.expected for r in trials] == (
        ["eligible"] * 3 + ["protected_only", "blocked", "blocked"]
    ) * 2
    for origin, cases in (("S5", trials[:6]), ("S6", trials[6:])):
        assert [q.variant for q in cases[:3]] == [
            "primary",
            "only_backup",
            "bad_primary",
        ]
        assert cases[3].missing and cases[4].failure and cases[5].cancel
        assert cases[5].continuation == cases[5].name + "-settled"
        for q in cases:
            assert q.source == origin
            assert {q.source, q.target} == {"S5", "S6"}
            assert transfer.api(q.source) == transfer.api(q.target) == 10
            assert {transfer.label(q.source), transfer.label(q.target)} == {
                "old",
                "new",
            }
    assert transfer.cases()[12].continuation == "H14"


@pytest.mark.parametrize(
    "key", ["SCENARIO_S5_DIR", "SCENARIO_S6_CHECKOUT", "SCENARIO_S6_MEDIA"]
)
def test_no_implicit_package_paths(monkeypatch, key):
    monkeypatch.delenv(key, raising=False)
    with pytest.raises(EnvironmentBlocked, match=key):
        packages.setting(key)
    monkeypatch.setenv(key, ".")
    with pytest.raises(EnvironmentBlocked, match=key):
        packages.setting(key)


@pytest.fixture
def pair(tmp_path, monkeypatch):
    pins = dict(
        commit="a" * 40,
        index_sha256="b" * 64,
        targets={"3.14": {"S5": "c" * 64, "S6": "d" * 64}},
    )
    old = dict(
        targets={
            "3.14": {"packages": {"takler_core_native": {"library_sha256": "e" * 64}}}
        },
        distributions={"takler": "s5"},
        files={
            f"s5/bin/{k}": "g"
            for k in ("takler_client", "query_probe", "monitor_probe")
        },
    )
    controls = {"s5-release.json": old, "s6-release.json": pins}
    monkeypatch.setattr(packages, "read", lambda p: controls[p.name])
    data = {}
    for name, ref, tag, lib in (
        ("old", "S5", "0.1.5", "e"),
        ("new", "S6", "0.1.6", "f"),
    ):
        prefix = tmp_path / name
        origin = prefix / "site-packages/takler"
        files = {
            k: dict(path=str(prefix / "bin" / k))
            for k in ("python", "takler-server", "takler-client-py", "takler-tui")
        }
        files.update({k: dict(sha256="g") for k in ("cli", "probe", "monitor")})
        files["manifest"] = dict(
            path=str(prefix / "manifest.json"), sha256=pins["targets"]["3.14"][ref]
        )
        data[name] = dict(
            files=files,
            native=lib * 64,
            source=str(origin),
            monitor=True,
            recovery=True,
            distribution=tag,
            api=10,
            summary_api=1 if name == "new" else None,
            verified=dict(
                python="3.14.3",
                commit=pins["commit"],
                index=pins["index_sha256"],
                installed=dict(
                    takler=dict(
                        origin=str(origin / "__init__.py"),
                        version="s5" if name == "old" else "s6+gaaaaaaaaa",
                    ),
                    takler_core_native=dict(version=tag, library_sha256=lib * 64),
                ),
            ),
        )
    packages.verify_pair(data, tmp_path)
    return data


@pytest.mark.parametrize(
    "field",
    [
        "index",
        "commit",
        "python",
        "manifest",
        "library",
        "server",
        "go",
        "main",
        "origin",
        "api",
        "extension",
        "duplicate",
    ],
)
def test_reject_unrelated_package_pair(pair, field, tmp_path):
    right = pair["new"]
    stamp = right["verified"]
    if field in ("index", "commit", "python"):
        stamp[field] = "changed"
    elif field == "manifest":
        right["files"]["manifest"] = pair["old"]["files"]["manifest"]
    elif field == "library":
        right["native"] = "z" * 64
    elif field == "server":
        right["files"]["takler-server"] = pair["old"]["files"]["takler-server"]
    elif field == "go":
        right["files"]["cli"]["sha256"] = "another"
    elif field == "main":
        stamp["installed"]["takler"]["version"] = "candidate"
    elif field == "origin":
        stamp["installed"]["takler"]["origin"] = "shadow"
    elif field == "api":
        right["api"] = 9
    elif field == "extension":
        stamp["installed"]["takler_summary_kernel"] = {}
    else:
        pair["new"] = deepcopy(pair["old"])
    with pytest.raises(RunError):
        packages.verify_pair(pair, tmp_path)


@pytest.mark.parametrize("source,target", [("S5", "S6"), ("S6", "S5")])
def test_each_gate_binds_both_digests_and_the_direction(source, target, pair):
    paths = {
        k: dict(manifest=Path(row["files"]["manifest"]["path"]))
        for k, row in pair.items()
    }
    service = SimpleNamespace(pair=pair, installed=paths)
    args = packages.pins(service, transfer.label(source), transfer.label(target))
    assert args["source_api"] == args["target_api"] == 10
    assert args["source_build"] != args["target_build"]
    decision = dict(source_release=source, target_release=target, **args)
    verify_direction(decision, pair, source, False)
    verify_direction(decision, pair, target, True)
    with pytest.raises(RunError):
        verify_direction(decision, pair, source, True)
    for field in (
        "source_api",
        "target_api",
        "source_release",
        "target_release",
        "source_build",
        "target_build",
    ):
        with pytest.raises(RunError):
            verify_direction({**decision, field: "different"}, pair, source, False)
    paths["new"]["manifest"] = paths["old"]["manifest"]
    with pytest.raises(RunError, match="manifest"):
        packages.pins(service, transfer.label(source), transfer.label(target))
