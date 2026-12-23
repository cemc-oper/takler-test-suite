"""Recount each handoff from private process, service and file evidence."""

import argparse
import csv
from dataclasses import asdict
from hashlib import sha256
from itertools import pairwise
import json
from pathlib import Path
from stat import S_IMODE

from ..harness.runtime import require
from .inputs import OTHER
from .delivery import intervals
from .receipts import digest
from .transfer import PEER, api, cases, label, package_cases, sealed
from .compatibility import verify_builds


def read(path):
    return json.loads(path.read_bytes())


def rows(path):
    return [json.loads(line) for line in path.read_bytes().splitlines()]


def of(records, kind):
    return [r for r in records if r["kind"] == kind]


def one(records, kind):
    found = of(records, kind)
    require(len(found) == 1, "Expected one " + kind)
    return found[0]


def archive(folder, key):
    path = folder / "receipt-versions" / key
    require(
        len(key) == 64
        and path.name == key
        and not path.is_symlink()
        and S_IMODE(path.stat().st_mode) == 0o600
        and sha256(path.read_bytes()).hexdigest() == key,
        "Missing or changed handoff evidence",
    )
    return path


def history(folder, entry):
    """Freshness is checked at the original inspection on the same boot."""
    fact = read(archive(folder, entry["receipts"]))
    result = entry["result"]
    revision = fact.pop("revision")
    when = fact.pop("observed_ns")
    fact.pop("utc_ns")
    require(
        0 <= entry["boot_ns"] - when <= 300 * 10**9
        and fact["source"] == "local"
        and fact["fenced"] is True
        and fact["scope"] == folder.parent.name + "/" + folder.name
        and fact["submitter"] == "local"
        and fact["first"] == 1
        and revision == digest(fact) == result["evidence"]
        and fact["through"] == result["through"],
        "Stale or unrelated evidence",
    )
    for checksum in entry["anchors"].values():
        archive(folder, checksum)
    return fact


def verify_direction(result, releases, origin, reverse):
    if origin is None:
        require(
            result["target_build"] == digest(releases[label(result["target_api"])])
            and PEER.get(result["source_api"]) == result["target_api"]
            and result["source_api"] in (9, 10),
            "Unbound decision",
        )
        return
    source = PEER[origin] if reverse else origin
    target = PEER[source]
    require(
        result["source_api"] == result["target_api"] == 10
        and result["source_release"] == source
        and result["target_release"] == target
        and result["source_build"]
        == releases[label(source)]["files"]["manifest"]["sha256"]
        and result["target_build"]
        == releases[label(target)]["files"]["manifest"]["sha256"],
        "Unbound release decision",
    )


def verify_gates(folder, records, releases, *, origin=None):
    pending = []
    inspected = []
    for point in records:
        if point["kind"] == "inspection":
            pending.append(point)
            continue
        if point["kind"] != "gate":
            continue
        answer = point["result"]
        allowed = answer["status"] != "blocked"
        require(len(pending) == (5 if allowed else 2), "Incomplete comparison")
        first, last = pending[0], pending[-1]
        result = last["result"]
        path = folder / last["slot"]
        require(
            path.parent == folder and not path.is_symlink(),
            "Unrelated inspection directory",
        )
        selection = "state.check.b" if answer["selected"] == "backup" else "state.check"
        require(
            result == answer
            and first["expected"] is None
            and last["expected"] == result["revision"]
            and first["files"] == last["files"] == sealed(path)
            and result["sha256"] == last["files"][selection]
            and all(r["anchors"] == last["anchors"] for r in pending)
            and all(r["final"] == last["final"] for r in pending)
            and first["boot_ns"] < last["boot_ns"] < point["boot_ns"],
            "Unbound decision",
        )
        for name in last["files"]:
            file = path / name
            require(
                not file.is_symlink() and S_IMODE(file.stat().st_mode) == 0o600,
                "Unprotected originals",
            )
        for entry in pending:
            verify_direction(
                entry["result"], releases, origin, point["name"] == "reverse"
            )
            history(folder, entry)
        if allowed:
            _, file_change, history_change, fresh, _ = pending
            initial = first["result"]
            require(
                initial["status"] == result["status"]
                and file_change["files"][selection] != result["sha256"]
                and first["receipts"]
                == file_change["receipts"]
                != history_change["receipts"]
                and history_change["files"] == last["files"]
                and history_change["receipts"] == fresh["receipts"] == last["receipts"]
                and all(
                    r["result"]["status"] == "blocked"
                    and "stale_check" in r["result"]["blockers"]
                    and r["expected"] == initial["revision"]
                    for r in (file_change, history_change)
                )
                and fresh["result"] == result
                and initial["revision"] != result["revision"],
                "Stale file or receipt verdict survived",
            )
        else:
            require(
                first["result"] == answer and first["receipts"] == last["receipts"],
                "Inconsistent refusal",
            )
        inspected.append(point)
        pending = []
    require(not pending and inspected, "Missing handoff verdict")
    return inspected


def process(folder, records, trial, rivals):
    ticket = one(records, "target")["identity"]
    path = folder / ticket["ticket"]
    (birth,) = folder.glob("*/birth")
    actual = read(birth)
    at = read(path / "kernel-birth.json")
    end = read(path / "kernel-exit.json")
    code = -15 if trial.cancel else 0
    require(
        birth.parent == path
        and actual["attempt"] == ticket["attempt"]
        and str(actual["pid"]) == at["job"] == end["job"]
        and at["unit"] == end["unit"] == one(records, "bound")["unit"]
        and end["code"] == read(path / "reaped.json")["returncode"] == code
        and end["product"] is (not trial.cancel)
        and at["start"]["boot_ns"] < end["exit"]["boot_ns"]
        and len(list(folder.glob("*/launch"))) == 1,
        "Job or terminal evidence mismatch",
    )
    reports = rows(path / "reports.jsonl")
    terminal = not (trial.cancel or trial.missing and api(trial.target) == 10)
    require(
        [r["name"] for r in reports] == (["init", "complete"] if terminal else ["init"])
        and all(
            r["accepted"]
            and r["exit"] == 0
            and r["attempt"] == actual["attempt"]
            and r["before"] < r["boot_ns"] < end["exit"]["boot_ns"]
            for r in reports
        ),
        "Missing original report",
    )
    requests = list((folder / "executor").glob("*.request"))
    require(len(requests) == int(trial.cancel), "Wrong external call count")
    if trial.cancel:
        operation = one(records, "terminated")["operation"]
        replies = of(records, "lookup")
        require(
            read(requests[0])["operation"] == operation
            and len(list((folder / "executor").glob("*.signal"))) == 1
            and sum(
                r["result"]["phase"] == "accepted" and not r["result"]["verified"]
                for r in replies
            )
            >= 2
            and replies[-1]["result"]["verified"]
            and replies[-1]["result"]["phase"] == "settled"
            and replies[-1]["result"]["backend"] == "terminated"
            and not (path / "product").exists(),
            "Pending cancellation was not verified",
        )
    else:
        require(
            (path / "product").read_text() == actual["attempt"] + "\n",
            "Missing original product",
        )
    if trial.missing and trial.target == 9:
        require(
            not of(records, "competitor") and not one(records, "done")["competitor"],
            "Competitor admitted after refusal",
        )
        return
    rival = one(records, "competitor")
    name = OTHER[1:].replace("/", ".") + "." + rival["attempt"]
    item = rivals.pop(name)
    require(
        one(records, "done")["competitor"]
        and str(item["pid"]) == rival["job"]
        and item["identity_verified"]
        and item["pidfd_exit"]
        and rival["unit"].endswith(f":{item['pid']}:{item['start_ticks']}")
        and end["exit"]["boot_ns"]
        < next(
            v["boot_ns"]
            for v in of(records, "view")
            if v["label"] == "terminal-before-release"
        )
        < item["bound_start_ns"]
        <= item["first_seen_ns"]
        <= item["last_alive_ns"]
        <= item["bound_exit_ns"]
        and item["bound_exit_ns"] <= rival["boot_ns"],
        "Incorrect competitor identity or order",
    )


def binary(build, name, packaged):
    if packaged:
        key = {"client_entry": "takler-client-py", "server_entry": "takler-server"}.get(
            name, name
        )
        return build["files"][key]
    return build["binaries"][name]


def verify_boot(life, releases, report, generation, version, failure, last):
    start = report["server_history"][generation - 1]
    end = report["cleanup_history"][generation - 1]
    build = releases[label(version)]
    require(
        last
        < life["start"]["boot_ns"]
        < life["ready"]["boot_ns"]
        < life["exit"]["boot_ns"]
        and start["generation"] == generation
        and life["ports"] == start["ports"] == report["server_history"][0]["ports"]
        and start["port"] == life["ports"][-1]
        and start["transport"] == report["transport"]
        and life["pid"] == start["pid"] == end["pid"]
        and life["program"]
        == binary(build, "server_entry", isinstance(version, str))["path"]
        and life["native_sha256"] == build["native"]
        and life["returncode"] == end["returncode"] == int(failure)
        and all(
            q["cleanup_verified"] and q["port_free"] and not q["forced"]
            for q in (life, end)
        )
        and life["process_gone"]
        and life["passed"],
        "Service overlap, binary mismatch or incomplete cleanup",
    )
    return life["exit"]["boot_ns"]


def verify_window(records, generation, stop, next_start):
    """Only a stopped source can be checked. The next launch follows the verdict."""
    gates = [r for r in of(records, "gate") if r["generation"] == generation]
    require(len(gates) <= 1, "Repeated decision before launch")
    if not gates:
        return
    gate = gates[0]
    prior = [
        r for r in records if r["kind"] == "gate" and r["boot_ns"] < gate["boot_ns"]
    ]
    since = prior[-1]["boot_ns"] if prior else 0
    probes = [
        r for r in of(records, "inspection") if since < r["boot_ns"] < gate["boot_ns"]
    ]
    require(
        probes
        and stop["boot_ns"] < probes[0]["boot_ns"] < gate["boot_ns"] < next_start,
        "Handoff check outside the stopped interval",
    )
    return probes[-1]


def verify_restore(folder, checked, status, port):
    if not checked or checked["result"]["status"] == "blocked":
        return
    result = checked["result"]
    selected = result["selected"]
    name = "state.check" if selected == "primary" else "state.check.b"
    source = read(folder / checked["slot"] / name)
    restored = status["restore_summary"]
    require(
        source["format_version"] == 3
        and source["source_address"] == {"host": "127.0.0.1", "port": str(port)}
        and restored["source"] == selected
        and restored["saved_at"] == source["saved_at"]
        and restored["in_flight_count"] == result["in_flight"],
        "Target status disagrees with the inspected checkpoint",
    )


def action(records, gates, trial):
    expected = [trial.name]
    if trial.cancel:
        expected.append(trial.continuation)
    if trial.failure:
        expected.append("repaired")
    blocked = trial.missing and trial.target == 9
    if not blocked:
        expected.append("reverse")
    require([g["name"] for g in gates] == expected, "Unexpected decision sequence")
    first = gates[0]["result"]
    require(
        first["source_api"] == api(trial.source)
        and first["status"] == trial.expected
        and first["selected"] == ("primary" if trial.variant == "primary" else "backup")
        and first["in_flight"] == int(not trial.missing),
        "Unexpected first decision",
    )
    if trial.missing:
        require(
            "missing_attempt" in first["blockers"] and first["pending"],
            "Omission missed",
        )
    if trial.cancel:
        require("cancel_pending" in first["blockers"], "Unsettled cancellation ignored")
    if trial.failure:
        require(
            "final_save_unknown" in first["blockers"], "Unreliable final save ignored"
        )
    transfers = of(records, "transfer")
    approved = [g for g in gates if g["result"]["status"] != "blocked"]
    require(
        len(transfers) == len(approved) == (0 if blocked else 2),
        "Handoff skipped or refusal bypassed",
    )
    boots = of(records, "boot")
    for gate in gates:
        result = gate["result"]
        generation = gate["generation"]
        (boot,) = [b for b in boots if b["generation"] == generation + 1]
        require(gate["boot_ns"] < boot["boot_ns"], "Boot before handoff check")
        if result["status"] != "blocked":
            require(
                boot["api"] == result["target_api"]
                and boot["slot"]
                == ("reversed" if gate["name"] == "reverse" else "target"),
                "Different service received the handoff",
            )
        if result["status"] == "blocked":
            require(
                boot["api"] == api(trial.source)
                and boot["slot"] in {"retained", "pending", "repair"},
                "Refused target was launched",
            )
    for item, gate in zip(transfers, approved, strict=True):
        decision = gate["result"]
        n = item["generation"]
        release = [r for r in of(records, "release") if r["generation"] == n]
        require(
            n == gate["generation"] + 1
            and decision["target_api"] == item["api"]
            and decision["revision"] == item["revision"]
            and len(release) == 1
            and release[0]["api"] == item["api"]
            and release[0]["boot_ns"] > item["boot_ns"],
            "Wrong receiver or missing explicit release",
        )
    views = {p["label"]: p for p in of(records, "view")}
    if blocked:
        last = views["retained-terminal"]
        require(
            all(b["api"] == 10 for b in boots)
            and last["status"] == "complete"
            and last["value"] == 0
            and not last["competitor"],
            "Original report unavailable or S4 started",
        )
    else:
        before = views["terminal-before-release"]
        final = views["reverse"]
        terminal = "aborted" if trial.cancel else "complete"
        require(
            before["status"] == final["status"] == terminal
            and before["value"] == final["value"] == 0
            and not before["competitor"]
            and before["boot_ns"]
            < next(
                r["boot_ns"]
                for r in of(records, "release")
                if r["generation"] == transfers[0]["generation"]
            )
            and final["rival"] == "complete"
            and final["competitor"] == one(records, "competitor")["attempt"]
            and views["handover"]["holders"] == [OTHER],
            "Release, occupancy or reverse transfer inconsistent",
        )
    return transfers


def review(run, *, checkout=None):
    report = read(run / "report.json")
    packaged = checkout is not None
    trials = package_cases() if packaged else cases()
    expected = {t.name: t.expected for t in trials}
    expected.update({t.continuation: "eligible" for t in trials if t.cancel})
    require(
        report["result"] == "passed"
        and report["case_id"] == "RCV-007"
        and report["profile"] == "local"
        and report["run_id"] == run.name
        and read(run / "trials.json") == [asdict(t) for t in trials]
        and report["checks"]["handoffs"] == read(run / "matrix.json") == expected
        and report["checks"]["competitors"] == 12,
        "Incomplete transfer batch",
    )
    builds = read(run / "releases.json")
    if packaged:
        from .package_handoff import verify_pair

        verify_pair(builds, checkout)
    else:
        verify_builds(builds)
    journal = read(run / "process-intervals.json")
    rivals = journal["intervals"]
    observed, _ = intervals(run, "RCV-007", journal, 12, 0)
    require(
        observed["lower"] == observed["kernel_upper"] == 1, "Overlapping competitors"
    )
    generation = 1
    last = verify_boot(
        read(run / "service-1-lifecycle.json"),
        builds,
        report,
        1,
        "S6" if packaged else 10,
        False,
        0,
    )
    for trial in trials:
        folder = run / trial.name
        records = rows(folder / "observations.jsonl")
        require(
            all(b["boot_ns"] > a["boot_ns"] for a, b in pairwise(records)),
            "Non-monotone handoff timeline",
        )
        require(
            one(records, "branch")["name"] == trial.name
            and records[-1]["kind"] == "done",
            "Missing trial boundary",
        )
        receiver = read(folder / "receiver.json")
        client = "cli" if report["client"] == "go" else "client_entry"
        sender = binary(builds[label(trial.source)], client, packaged)
        require(
            receiver["address"]
            == [
                "--host",
                "127.0.0.1",
                "--port",
                str(report["server_history"][0]["port"]),
            ]
            and receiver["old"] == receiver["cli"] == sender["path"],
            "Changed original child endpoint or executable",
        )
        gates = verify_gates(
            folder, records, builds, origin=trial.source if packaged else None
        )
        require(
            len({g["result"]["scope"] for g in gates}) == 1, "Changed submission scope"
        )
        transfers = action(records, gates, trial)
        process(folder, records, trial, rivals)
        stops = of(records, "stop")
        require(
            sum(s["failure"] for s in stops) == int(trial.failure),
            "Missing or additional failed shutdown",
        )
        exposed = None
        previous = None
        for b, s in zip(of(records, "boot"), stops, strict=True):
            generation += 1
            require(
                b["generation"] == s["generation"] == generation
                and b["api"] == s["api"]
                and report["server_history"][generation - 1]["checkpoint"]
                == f"{trial.name}/{b['slot']}/state.check",
                "Missing service generation",
            )
            life = read(run / f"service-{generation}-lifecycle.json")
            status = read(run / f"{trial.name}-boot-{generation}.status.json")
            if previous is None:
                require(
                    b["new"]
                    and b["api"] == api(trial.source)
                    and status["status"] == "running",
                    "Unplanned fresh service",
                )
            else:
                require(
                    not b["new"]
                    and status["status"] == "halted"
                    and "recovery" in status["halt_causes"],
                    "Restore did not start halted",
                )
                checked = verify_window(
                    records, generation - 1, previous, life["start"]["boot_ns"]
                )
                verify_restore(folder, checked, status, life["ports"][0])
            previous = s
            version = b["api"]
            if packaged:
                version = trial.target if b["slot"] == "target" else trial.source
                require(
                    b["release"] == version and b["api"] == api(version),
                    "Wrong release booted",
                )
            last = verify_boot(
                life, builds, report, generation, version, s["failure"], last
            )
            require(
                life["ready"]["boot_ns"] <= b["boot_ns"] < last <= s["boot_ns"],
                "Stop outside service lifetime",
            )
            if s["failure"]:
                require(
                    s["before"] == s["files"] == sealed(folder / b["slot"])
                    and s["files"]["state.check"]
                    == one(records, "confirmed")["previous"]
                    and one(records, "uncovered")["value"] == 7,
                    "Lost last reliable file",
                )
                exposed = (last - one(records, "acknowledged")["boot_ns"]) / 1e6
                require(exposed > 0, "No measured exposure")
        require(one(records, "done")["generation"] == generation, "Missing stop")
        for gate in gates:
            info = gate["result"]
            yield dict(
                run=run.name,
                client=report["client"],
                transport=report["transport"],
                case=trial.continuation
                if trial.cancel and gate["name"] != trial.name
                else trial.name,
                **(
                    {
                        k: info[k]
                        for k in ("source_release", "target_release", "source_build")
                    }
                    if packaged
                    else {}
                ),
                check=gate["name"],
                source=info["source_api"],
                target=info["target_api"],
                selected=info["selected"],
                snapshot_sha256=info["sha256"],
                decision_revision=info["revision"],
                target_build=info["target_build"],
                evidence_revision=info["evidence"],
                through=info["through"],
                in_flight=info["in_flight"],
                unresolved=info["pending"],
                decision=info["status"],
                blockers=" ".join(info["blockers"]),
                target_boots=sum(v["revision"] == info["revision"] for v in transfers),
                last_uncovered_ms=exposed if gate == gates[0] else None,
            )
    require(
        not rivals
        and len(report["cleanup_history"])
        == len(report["server_history"])
        == generation,
        "Unexpected service or competitor",
    )


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--s6-checkout", type=Path, help="Trusted service checkout for the S5/S6 matrix"
    )
    parser.add_argument("output", type=Path)
    parser.add_argument("runs", nargs=2, type=Path)
    args = parser.parse_args()
    data = [
        row for path in args.runs for row in review(path, checkout=args.s6_checkout)
    ]
    require(
        {(x["client"], x["transport"]) for x in data}
        == {("python", "grpc"), ("go", "http")}
        and len({r["run"] for r in data}) == 2
        and read(args.runs[0] / "releases.json")
        == read(args.runs[1] / "releases.json"),
        "Missing client, transport or matching builds",
    )
    with args.output.open("x", newline="") as f:
        w = csv.DictWriter(f, fieldnames=list(data[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(data)


if __name__ == "__main__":
    main()
