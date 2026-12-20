"""Audit the original query contracts, operator actions and cleanup per pair."""

import argparse
import csv
from pathlib import Path

from ..harness.monitoring.compatibility import CELLS, Cell
from ..harness.monitoring.compatibility_report import (
    check_session,
    check_snapshot,
    comparison,
    lines,
    read,
    result,
    strict_result,
)
from ..harness.monitoring.evidence import require, compare
from .compatibility import verify_builds

EXPECTED = {
    ("old", "old"): "legacy",
    ("old", "new"): "unsupported",
    ("new", "old"): "blocked",
    ("new", "new"): "approved",
}


def closed(events, count):
    lifecycle = [r for r in events if r["kind"] in {"server_start", "server_stop"}]
    starts = [r for r in events if r["kind"] == "server_start"]
    stops = [r for r in events if r["kind"] == "server_stop"]
    require(
        [r["kind"] for r in lifecycle] == ["server_start", "server_stop"] * count
        and [r["pid"] for r in starts] == [r["pid"] for r in stops]
        and len(stops) == count
        and all(
            r["cleanup_verified"]
            and r["port_free"]
            and not r["returncode"]
            and not r["forced"]
            for r in stops
        ),
        "Incomplete cleanup",
    )


def tls_checks(directory, checks):
    events = lines(directory / "events.jsonl")
    audit = lines(directory / "audit.jsonl")
    views = [
        e["reply"]
        for e in events
        if e["kind"] == "recovery" and e["operation"] == "inspect"
    ]
    confirmations = [
        e["reply"]
        for e in events
        if e["kind"] == "recovery" and e["operation"] == "confirm"
    ]
    require(
        [r["approved"] for r in views] == [False, True, False, True]
        and all(not r["unresolved"] and not r["total"] for r in views)
        and len({r["session"] for r in views + confirmations}) == 1
        and len(confirmations) == len({r["operation"] for r in confirmations}) == 2
        and all(r["verified"] and r["phase"] == "approved" for r in confirmations),
        "Expected separate approvals after rotation",
    )
    sequence = [
        (r["command"], r["outcome"])
        for r in audit
        if r["command"] in ("confirm", "server_resume") or r["event"] == "denied"
    ]
    require(
        sequence
        == [
            ("confirm", "success"),
            ("server_resume", "error"),
            ("get_capabilities", "denied"),
            ("confirm", "success"),
            ("server_resume", "success"),
        ]
        and checks
        == dict(
            trusted=True, revoked=True, new_approval=True, tls_exit=4, retired_exit=1
        ),
        "Unexpected access after rotation",
    )
    for name, code in (("untrusted", 4), ("retired", 1)):
        denied = read(directory / (name + ".json"))
        require(
            denied["exit_code"] == code and denied["stderr"] and not denied["stdout"],
            "Unexpected TLS or access refusal",
        )
    closed(events, 2)
    return dict(
        tls_exit=checks["tls_exit"], retired_exit=checks["retired_exit"], tls_stops=2
    )


def operators(cell, root, checks):
    expected = EXPECTED[cell.server, cell.client]
    require(
        checks["recovery"] == expected and checks["child"] == "complete",
        "Incorrect recovery behavior",
    )
    events = lines(root / "events.jsonl")
    rows = [r for r in events if r["kind"] == "recovery"]
    count = 4 if expected == "approved" else 2
    closed(events, count)
    if expected == "unsupported":
        require(
            [r["operation"] for r in rows]
            == ["capabilities", "inspect", "confirm", "resolve", "operation", "cancel"]
            and all(
                r["exit"] == 1
                and r["reply"]["code"] == "unsupported"
                and r["reply"]["flag"] == 13
                for r in rows
            ),
            "Missing capability refusal",
        )
    elif expected == "approved":
        reasons = {r["reply"].get("code") for r in rows if r["exit"]}
        require(
            {
                "stale_session",
                "stale_revision",
                "invalid_cursor",
                "operation_conflict",
                "already_pending",
            }
            <= reasons,
            "Missing refusal",
        )
        for name in ("wrong", "missing", "job"):
            refusal = read(root / ("denied-" + name + ".json"))
            require(
                refusal["exit_code"] in (1, 3) and not refusal["stdout"].strip(),
                "Unauthorized output",
            )
        require(
            {k: v["outcome"] for k, v in checks["branches"].items()}
            == {"C09": "terminate", "C12-stale": "refused"},
            "Cancellation coverage",
        )
        for name, calls in (("C09", 1), ("C12-stale", 0)):
            log = lines(root / name / "server.jsonl")
            require(
                sum(r["kind"] == "call" for r in log) == calls
                and len(list((root / name / "executor").glob("*.request"))) == calls,
                "Repeated or missing request",
            )
    else:
        require(not rows, "Legacy client used recovery")
    return dict(
        disposition=expected,
        service_stops=count,
        operator_calls=len(rows),
        external_calls=int(expected == "approved"),
    )


def review(root):
    report = read(root / "exit.json")
    builds = read(root / "builds.json")
    verify_builds(builds)
    paired = {key for key, cell in CELLS.items() if cell.server == cell.client == "new"}
    require(
        report
        == {
            case + "-" + key: 0
            for case in ("QRY-002", "QRY-003", "WIRE")
            for key in CELLS
        }
        | {"TLS-" + key: 0 for key in paired},
        "Missing client or failed scenario",
    )
    for case in ("QRY-002", "QRY-003", "WIRE"):
        require(
            {p.name for p in (root / case).iterdir()} == set(CELLS), "Unexpected cells"
        )
    require({p.name for p in (root / "TLS").iterdir()} == paired, "Missing TLS cells")
    for cell in CELLS.values():
        session, a = result(root / "QRY-002", cell, "QRY-002")
        snapshot, b = result(root / "QRY-003", cell, "QRY-003")
        wire, c = result(root / "WIRE", cell, "WIRE")
        count = check_session(session, a)
        check_snapshot(snapshot, b)
        baseline, _ = result(
            root / "WIRE", Cell("old", "old", cell.language, cell.transport), "WIRE"
        )
        old, original = comparison(baseline)
        new, observed = comparison(wire)
        compare(old, new)
        require(original == observed, "CLI output changed")
        views = strict_result(cell, wire, c, full_pair=True)
        children = sum(a["child_successes"].values()) + sum(
            b["child_successes"].values()
        )
        require(
            views == 2 and a["jobs"] == 2 and b["jobs"] == 1 and children == 5,
            "Missing callback or monitor",
        )
        tls = (
            tls_checks(*result(root / "TLS", cell, "TLS"))
            if cell.name in paired
            else dict(tls_exit="", retired_exit="", tls_stops=0)
        )
        yield dict(
            server=cell.server,
            client=cell.client,
            language=cell.language,
            transport=cell.transport,
            lease_polls=count,
            full_nodes=b["full_nodes"],
            installs=views,
            tui=c["tui"] or "-",
            query_jobs=a["jobs"] + b["jobs"],
            child_successes=children,
            **operators(cell, wire, c),
            **tls,
        )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("root", type=Path)
    p.add_argument("output", type=Path)
    opts = p.parse_args()
    rows = list(review(opts.root))
    with opts.output.open("x", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
