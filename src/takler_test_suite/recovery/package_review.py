"""Compare two installed builds without trusting the servers' pass flags."""

import argparse
from collections import Counter
from hashlib import sha256
import json
from pathlib import Path

from ..cancellation import verify as cancel
from ..cancellation import verify_interruptions as interruptions
from ..harness.monitoring.package_report import check_builds, read
from ..harness.runtime import require
from . import controls, delivery, verify

LEGACY = [f"RCV-{i:03d}" for i in range(1, 5)]


def prior_client(root, report, build, previous):
    """Link refusals to the frozen command even with the same service API."""
    client = report["client"]
    if report["case_id"] in {"RCV-006", "EXE-005"}:
        plan = read(root / "cancel-plan.json")
        command = "cli" if client == "go" else "takler-client-py"
        require(
            plan["prior_client"] == previous[client]
            and plan["client"] == build["files"][command]["sha256"],
            "Wrong cancellation client",
        )
    refusals = [
        event
        for event in verify.lines(root / "events.jsonl")
        if event["kind"] == "s4_resume"
    ]
    require(
        all(
            e["sha256"] == previous[client] and e["response"]["flag"] == 33
            for e in refusals
        ),
        "Wrong old-client refusal",
    )
    return len(refusals)


def services(root, report, build, previous):
    case = report["case_id"]
    exits = [e["returncode"] for e in report["cleanup_history"]]
    require(
        report["profile"] == "local"
        and report["run_id"] == root.name
        and report["result"] == "passed"
        and len(list(root.glob("service-*-lifecycle.json"))) == len(exits) > 0,
        "Incomplete service record",
    )
    if case in LEGACY:
        require(exits == controls.CASES[case][2:], "Unexpected restart sequence")
    elif case == "RCV-006":
        require(set(exits) == {-9, 0}, "Missing interruption")
    elif case == "EXE-005":
        require(set(exits) == {0}, "Unexpected cancellation exit")
    release = {
        "python": build["files"]["python"]["path"],
        "files": {"native": {"sha256": build["native"]}},
    }
    delivery.lifetimes(root, report, release, exits)
    # The injected reader and save barriers use this installation's
    # interpreter. Normal restarts must still go through its CLI entry point.
    for i, start in enumerate(report["server_history"], 1):
        life = read(root / f"service-{i}-lifecycle.json")
        fixture = (
            case in {"EXE-005", "RCV-006"}
            and i > 1
            or case == "RCV-005"
            and (
                start["checkpoint"].startswith("R10/")
                or root.parent.name == "boundaries"
                and i % 2 == 0
            )
        )
        entry = "python" if fixture else "takler-server"
        require(
            life["program"] == build["files"][entry]["path"],
            "Different service executable",
        )
    return dict(
        run=root.name,
        case=case,
        client=report["client"],
        transport=report["transport"],
        services=len(exits),
        old_refusals=prior_client(root, report, build, previous),
        refused=exits.count(1),
        killed=exits.count(-9),
    )


def legacy(root, case):
    jobs, limit, *_ = controls.CASES[case]
    if case == "RCV-002":
        controls.check_backup(root, approved=True)
    else:
        controls.facts(root, case)
    bounds, _ = delivery.intervals(
        root, case, read(root / "process-intervals.json"), jobs, limit
    )
    return dict(
        name=case,
        outcome="verified",
        jobs=jobs,
        kernel_upper=bounds["kernel_upper"],
        polling_upper=bounds["polling_upper"],
    )


def guard(root):
    selection = read(root / "recovery-plan.json")["selection"]
    require(root.parent.name == selection, "Mixed recovery selections")
    for name, result in read(root / f"{selection}.json").items():
        births = sorted((root / name).glob("*/birth"))
        attempts = [read(path)["attempt"] for path in births]
        require(
            all(attempts) and len(attempts) == len(set(attempts)),
            "Repeated external submission",
        )
        yield dict(
            name=name,
            selection=selection,
            outcome=result.get("outcome") or result["reason"],
            jobs=len(attempts),
            generation=result.get("service") or result["generations"],
            selected=result.get("source"),
            attempts=[sha256(a.encode()).hexdigest() for a in attempts],
        )


def cancellation(fact):
    return dict(
        name=fact["name"],
        outcome=fact["outcome"],
        calls=fact["calls"],
        child_reports=fact["child_reports"],
        product=fact["product"],
        source=fact.get("source"),
        boundary=fact.get("boundary"),
        recorded=fact.get("recorded"),
        issues=sorted(fact.get("issues", [])),
        transitions=fact["transitions"],
        competitor=bool(fact["competitor_ns"]),
        retry=bool(fact.get("retry")),
        controls=len(fact.get("controls", [])),
        branch_kills=len(fact.get("killed", [])),
        identity={
            key: sha256(fact[key].encode()).hexdigest()
            for key in ("branch", "attempt", "operation")
        },
    )


def review(roots, build, previous):
    """Accept explicit roots so retries never silently mask a preceding failure."""
    cases = sorted(roots["recovery"].glob("runs/*"))
    guards = sorted(roots["guard"].glob("*/*"))
    verify.verify(guards)
    rows = []
    for path in cases + guards:
        report = read(path / "report.json")
        info = services(path, report, build, previous)
        if path in cases:
            require(info["case"] in LEGACY, "Wrong legacy scenario")
            rows.append(dict(**info, **legacy(path, info["case"])))
        else:
            rows.extend(dict(**info, **row) for row in guard(path))
    for key, checker in (("cancellation", cancel), ("interruptions", interruptions)):
        paths = sorted(roots[key].glob("cases/*"))
        runs = {
            path.name: services(path, read(path / "report.json"), build, previous)
            for path in paths
        }
        for fact in checker.paired(paths):
            rows.append(dict(**runs[fact["run"]], **cancellation(fact)))
    expected = {**dict.fromkeys(LEGACY, 1), "RCV-005": 31, "EXE-005": 20, "RCV-006": 24}
    require(
        Counter((r["case"], r["client"], r["transport"]) for r in rows)
        == {(k, *pair): n for k, n in expected.items() for pair in verify.PAIRS},
        "Incomplete recovery batch",
    )
    return rows


def compare(old, new):
    # Random identities, file bytes and timing bounds belong to a single run.
    local = {"identity", "attempts", "selected", "run", "kernel_upper", "polling_upper"}

    def outcomes(batch):
        return Counter(
            json.dumps({k: v for k, v in r.items() if k not in local}, sort_keys=True)
            for r in batch
        )

    require(outcomes(old) == outcomes(new), "Changed recovery or cancellation")
    require(
        {r["run"] for r in old}.isdisjoint(r["run"] for r in new),
        "Reused evidence",
    )
    for field in ("branch", "attempt", "operation"):
        ids = [r["identity"][field] for r in old + new if "identity" in r]
        require(all(ids) and len(set(ids)) == len(ids), "Reused cancellation identity")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--builds", type=Path, required=True)
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--previous", type=Path, required=True)
    groups = ("recovery", "guard", "cancellation", "interruptions")
    for key in ("old", "new"):
        parser.add_argument(
            "--" + key, type=Path, nargs=len(groups), metavar=groups, required=True
        )
    args = parser.parse_args()
    builds = read(args.builds)
    check_builds(builds, read(args.control))
    previous = read(args.previous)
    result = {
        key: review(
            dict(zip(groups, getattr(args, key), strict=True)), builds[key], previous
        )
        for key in ("old", "new")
    }
    compare(**result)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
