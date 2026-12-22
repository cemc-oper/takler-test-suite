"""Reconcile the installed package crossings against their same-version references."""

import argparse
import csv
from pathlib import Path

from ..runtime import require
from .compatibility import Cell, monitor_pair
from .compatibility_report import (
    check_session,
    check_snapshot,
    comparison,
    lines,
    read,
    result,
    strict_result,
)
from .compatibility_wire import compare_capture
from .evidence import compare
from .package_matrix import CASES, PAIRS


def check_builds(builds, control):
    frozen = control["targets"]["3.14"]["packages"]
    require(
        builds["old"]["native"] == frozen["takler_core_native"]["library_sha256"],
        "Changed S5 native library",
    )
    for label, version in (("old", "0.1.5"), ("new", "0.1.6")):
        info = builds[label]
        require(
            monitor_pair(info) and info["distribution"] == version,
            "Incompatible installed version",
        )
        for key, name in (
            ("cli", "takler_client"),
            ("probe", "query_probe"),
            ("monitor", "monitor_probe"),
        ):
            require(
                info["files"][key]["sha256"] == control["files"][f"s5/bin/{name}"],
                "Go control changed",
            )
    require(
        builds["old"]["native"] != builds["new"]["native"],
        "Same library in both installations",
    )


def process_check(directory, cell, case, builds):
    server = builds[cell.server]
    client = builds[cell.client]
    count = 2 if case == "WIRE" else 1
    require(
        len(list(directory.glob("service-*-lifecycle.json"))) == count,
        "Wrong service count",
    )
    for i in range(1, count + 1):
        event = read(directory / f"service-{i}-lifecycle.json")
        require(
            event["passed"]
            and event["cleanup_verified"]
            and not event["forced"]
            and event["program"] == server["files"]["takler-server"]["path"]
            and event["native_sha256"] == server["native"],
            "Unexpected server process",
        )
    path = directory / "receiver.jsonl"
    if cell.language == "go" or case == "QRY-003":
        require(not path.exists(), "Unexpected Python summary observation")
        return
    legacy = cell.client == "old"
    events = lines(path)
    require(
        [e["probe"]["query"]["pages"] for e in events]
        == ([2, 1] if case == "QRY-002" else [1]),
        "Incomplete query page accounting",
    )
    for event in events:
        probe = event["probe"]
        require(
            probe["program"] == client["files"]["python"]
            and probe["inputs"]["manifest"] == client["files"]["manifest"]
            and probe["query"]["receiver"] == ("python" if legacy else "combined")
            and probe["published"] is not legacy
            and probe["query"]["fallback"] == 0,
            "Unexpected Python receipt",
        )
        if not legacy:
            require(
                probe["packages"]["takler_core_native"]["library"]["sha256"]
                == client["native"],
                "Unexpected receiver binary",
            )


def check_reconnect(directory, cell):
    path = directory / "reconnect"
    rows = lines(path / "events.jsonl")
    require(
        rows[-1]["event"] == "closed" and all(r["ok"] for r in rows), "Unclosed reader"
    )
    first = next(r for r in rows if r["event"] == "saved")
    down = next(r for r in rows if r.get("state") == "disconnected")
    reset = next(r for r in rows if r.get("state") == "rebuilding")
    final = [r for r in rows if r["event"] == "saved"][-1]
    require(
        first["ns"] < down["ns"] < reset["ns"] < final["ns"]
        and down["stale"]
        and not reset.get("nodes")
        and reset["reason"] == "session_changed"
        and first["session_id"] != final["session_id"]
        and first["monitor_id"] != final["monitor_id"]
        and not final["stale"]
        and final["nodes"] == 4,
        "No complete restart boundary",
    )
    ref = read(directory / "after-restart.json")
    require(
        "recovery" in ref["completion"]["service"]["halt_causes"],
        "Missing recovery protection",
    )
    compare_capture(
        path / f"installed-{final['index']:06d}.ndjson",
        ref,
        final,
        expected_guard="recovery_halt",
    )
    denied = lines(directory / "rejected/events.jsonl")
    require(
        denied[-1]["event"] == "closed"
        and all(r["ok"] and not r.get("index") for r in denied)
        and any(r.get("reason") == "permission_denied" for r in denied),
        "Denied data was installed",
    )
    if cell.language == "python":
        for frame, words in (
            ("pty/initial", ("Monitor current", "4 nodes")),
            ("pty/selected", ("/pair/first",)),
            ("pty/offline", ("Monitor disconnected", "stale")),
            ("pty/online", ("Monitor current", "4 nodes")),
            ("denied-pty/denied", ("Monitor denied", "permission_denied")),
        ):
            text = (directory / (frame + ".txt")).read_text()
            require(all(word in text for word in words), "Missing terminal frame")
        for name in ("pty", "denied-pty"):
            exit_row = read(directory / name / "exit.json")
            require(
                exit_row["status"] == "0" and exit_row["signal"] in ("", "0"),
                "Abnormal PTY exit",
            )


def audit(roots, control):
    builds = read(roots["WIRE"] / "builds.json")
    check_builds(builds, control)
    group = {}
    for case, root in roots.items():
        codes = read(root / "exit.json")
        require(
            read(root / "builds.json") == builds
            and codes == dict.fromkeys(PAIRS, 0)
            and {p.name for p in root.iterdir() if p.is_dir()} == set(PAIRS),
            "Wrong batch, builds or exits",
        )
        for name, cell in PAIRS.items():
            directory, checks = result(root, cell, case, exit_codes=codes)
            process_check(directory, cell, case, builds)
            group[case, name] = (directory, checks)
    for name, cell in PAIRS.items():
        a, checks = group["QRY-002", name]
        b, snapshot = group["QRY-003", name]
        c, wire = group["WIRE", name]
        polls = check_session(a, checks)
        check_snapshot(b, snapshot)
        views = strict_result(cell, c, wire, full_pair=True)
        check_reconnect(c, cell)
        actual, commands = comparison(c)
        for label in ("old", "new"):
            ref = Cell(
                label,
                label if cell.language == "python" else "new",
                cell.language,
                cell.transport,
            )
            sample, expected = comparison(group["WIRE", ref.name][0])
            compare(sample, actual)
            require(commands == expected, "CLI output or exit code drift")
        children = sum(checks["child_successes"].values()) + sum(
            snapshot["child_successes"].values()
        )
        require(
            checks["jobs"] == 2
            and snapshot["jobs"] == 1
            and children == 5
            and views == 2,
            "Missing work",
        )
        yield dict(
            server="S5" if cell.server == "old" else "S6",
            client=(
                "Go"
                if cell.language == "go"
                else "S5 Python"
                if cell.client == "old"
                else "S6 Python"
            ),
            transport=cell.transport,
            receiver="Go"
            if cell.language == "go"
            else "python"
            if cell.client == "old"
            else "combined",
            lease_polls=polls,
            full_nodes=snapshot["full_nodes"],
            views=views,
            show=0,
            sync=0,
            missing=3,
            denied=1,
            terminal="PTY" if cell.language == "python" else "-",
            reconnect="recovery_halt",
            services=4,
            session=a.name,
            snapshot=b.name,
            wire=c.name,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--batches", nargs=3, type=Path, metavar=CASES, required=True)
    parser.add_argument("--control", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rows = list(audit(dict(zip(CASES, args.batches, strict=True)), read(args.control)))
    with args.output.open("x") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)


if __name__ == "__main__":
    main()
