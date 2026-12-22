"""Run and replay the EXE-004 waiting controls outside the W01–W12 counts."""

import argparse
import asyncio
import csv
from importlib.metadata import version
import json
import os
from pathlib import Path
import re
import time

from ..full_monitor.batch import private
from ..harness.runtime import require
from ..recovery.receipts import digest as receipt_digest
from ..harness.pairing import RELEASES, installed_release, paired_runtime
from .inputs import digest
from .receipts import read
from .wait_handoff import handoff
from .wait_identity import identity
from .wait_records import Records
from .wait_schedule import boundary, overflow, rules

KINDS = ("grpc", "http")
NATIVE = """
before-begin time limit wait-limit wait-time false-completion dependency
wait-dependency suspended-parent withdrawn not-rechecked completion no-child
overflow overflow-exclusion wait-capacity capacity-returned
registered wait-registered cancelled definite-nonstart reregistered
spawned wait-spawned returned no-init
no-planned-retry real-retry attempt-change obsolete current-attempt forced
missing-init old-definition definition-change new-definition denied disconnected stopped
""".split()
LOCAL = """
rejected wait-rejected unknown blocked-competitor wait-unknown manual-halt
restored cross-restart restore-halt init conflict active-timeout original-complete
""".split()


async def native(root, kind):
    records = Records(root)
    for control in (rules, overflow, boundary, identity):
        await control(records, kind)
    require(set(records.items) == set(NATIVE), "Incomplete native checks")


def _approval(root, native, restored):
    """Reconcile the protected restart separately from the historical wait controls."""
    events = [
        json.loads(line) for line in (root / "events.jsonl").read_text().splitlines()
    ]
    decisions = [e for e in events if e["kind"] == "recovery"]
    commands = [
        (e["operation"], e["exit"])
        if e["kind"] == "recovery"
        else (e["command"], e["returncode"])
        for e in events
        if e["kind"] == "recovery"
        or (
            e["kind"] == "client" and e["command"] in ("server-resume", "server-status")
        )
    ]
    require(native in RELEASES, "Unknown waiting runtime")
    if not RELEASES[native].recovery:
        require(
            commands == [("server-resume", 0)] * 2
            and not (root / "recovery-approval.json").exists()
            and not (root / "receipts.json").exists(),
            "Unexpected S4 recovery evidence",
        )
        return
    require(
        commands
        == [
            ("server-resume", 0),  # Cancel the manual halt before restarting.
            ("server-resume", 1),
            ("inspect", 0),
            ("confirm", 0),
            ("inspect", 0),
            ("server-status", 0),
            ("server-resume", 0),
        ]
        and all(e["generation"] == 2 for e in decisions),
        "Missing refusal, approval or explicit resume on the restored service",
    )
    before, approval, after = [e["reply"] for e in decisions]
    require(
        not before["approved"]
        and before["total"] == len(before["entries"]) == 1
        and before["through"] == 3
        and not before["unresolved"]
        and before["evidence"]
        and before["manifest"]
        and after == dict(before, approved=True)
        and approval == read(root, "recovery-approval.json")
        and approval["session"] == before["session"]
        and approval["kind"] == "confirm"
        and approval["flag"] == 0
        and approval["phase"] == "approved"
        and approval["verified"]
        and approval["state"] == "held",
        "Approval did not preserve the paused inventory",
    )
    _approved_job(root, restored, before)


def _approved_job(root, restored, inventory):
    entry = inventory["entries"][0]
    history = read(root, "receipts.json")
    # This is an archived snapshot. Only the live checker can attest freshness.
    core = {
        k: v
        for k, v in history.items()
        if k not in ("observed_ns", "utc_ns", "revision")
    }
    require(
        receipt_digest(core) == history["revision"]
        and history["format"] == 1
        and history["source"] == "local"
        and history["scope"] == root.name
        and history["submitter"] == "controlled"
        and history["fenced"] is True
        and history["first"] == 1
        and history["through"] == inventory["through"]
        and len(history["pages"]) == 1
        and history["pages"][0]["last"]
        and history["pages"][0]["number"] == 1,
        "Incomplete controlled submission history",
    )
    rows = history["pages"][0]["rows"]
    info = restored["receipt"]
    unit = f"{history['boot_id']}:{info['pid']}:{info['start_ticks']}"
    require(
        entry["state"] == "active"
        and entry["reason"] == "live"
        and [(r["seq"], r["event"]) for r in rows]
        == [(1, "intent"), (2, "accepted"), (3, "started")]
        and len({r["ticket"] for r in rows}) == 1
        and all(
            r[key] == restored[key]
            for r in [entry, *rows]
            for key in ("path", "generation", "attempt")
        )
        and rows[0]["proof"] == receipt_digest(info["script_sha256"])
        and all(r["job"] == str(info["pid"]) and r["unit"] == unit for r in rows[1:]),
        "Approved identity differs from the original live job",
    )


def _handoff(root, native):
    report = read(root, "report.json")
    require(
        report["result"] == "passed"
        and report["descendants_collected"]
        and report["checks"]["records"] == LOCAL
        and len(report["cleanup_history"]) == 2
        and all(
            not i["forced"] and i["port_free"] and i["returncode"] == 0
            for i in report["cleanup_history"]
        ),
        "Incomplete restore or cleanup",
    )
    before, after, init, conflict = (
        read(root, label + ".json")
        for label in ("unknown", "restored", "init", "conflict")
    )
    _approval(root, native, after)
    receipt = before["receipt"]
    pid = receipt["pid"]
    [exit_record] = read(root, "kernel-exits.json").values()
    [call] = (root / "data/submit-calls.jsonl").read_text().splitlines()
    require(
        json.loads(call)
        == dict(real_returncode=0, sidecar_exists=True, injected_exit=73)
        and exit_record["code"] == 0
        and exit_record["pid"] == pid
        and exit_record["start_ticks"] == receipt["start_ticks"]
        and all(
            receipt[key] == after["receipt"][key]
            for key in (
                "pid",
                "source",
                "script_sha256",
                "sidecar_sha256",
                "start_ticks",
            )
        )
        and before["session"]
        != after["session"]
        == init["session"]
        == conflict["session"]
        and before["unknown"]
        and after["unknown"]
        and not init["unknown"]
        and after["service"] == init["service"] == "halted"
        and before["rid"] is after["rid"] is None
        and init["rid"] == conflict["rid"] == str(pid)
        and conflict["candidate"] != str(pid)
        and conflict["refusal"] == "zombie",
        "External receipt does not reconcile with the original execution",
    )
    for item in (before, after, init, conflict):
        require(
            item["generation"] == before["generation"]
            and item["attempt"] == before["attempt"]
            and item["try_no"] == 1
            and item["rid"] == item["task_id"],
            "External handoff crossed generations or attempts",
        )
    last = read(root, "original-complete.json")["result"]
    require(
        last["status"] == "success"
        and last["last"]["tasks"][0]["attempt_id"] == before["attempt"],
        "Different job completed",
    )


def _row(kind, group, key, item):
    result = item.get("result")
    if result:
        last = result["last"] or {}
        task = last["tasks"][0] if last else {}
        detail = task.get("reason", "")
        check = task.get("last_check")
        position = last.get("position", {})
        elapsed = round((result["finished_at"] - result["started_at"]) * 1000, 3)
        state = task.get("status", "")
        status = result["status"]
        reason = last.get("reason", result["reason"])
        attempt = bool(task.get("attempt_id"))
        rid = ""
    else:
        detail = status = reason = elapsed = ""
        state = item["status"]
        check = item["check"]
        position = item["position"]
        attempt = bool(item["attempt"])
        rid = bool(item["rid"])
    source = check or {}
    row = dict(
        transport=kind,
        group=group,
        sample=key,
        state=state,
        attempt=attempt,
        rid=rid,
        check=source.get("reason", ""),
        completion=source.get("completion"),
        check_tree=source.get("tree", ""),
        checked_at=source.get("checked_at", ""),
        view_tree=position.get("tree", ""),
        observation=position.get("observation", ""),
        result=status,
        reason=reason,
        task_reason=detail,
        elapsed_ms=elapsed,
    )
    require(
        all(
            re.fullmatch(r"[a-z_-]{0,40}", row[k])
            for k in ("state", "check", "result", "reason", "task_reason")
        ),
        "Unexpected public classification",
    )
    if check:
        require(
            0 < row["check_tree"] <= row["view_tree"]
            and re.fullmatch(r"[0-9T.:-]+Z", row["checked_at"]),
            "Unusable check time",
        )
    return row


def _records(root, kind, native):
    folder = root / kind
    [external] = [p for p in folder.glob("wait-*") if p.is_dir() and not p.is_symlink()]
    require(re.fullmatch(r"wait-[a-z0-9_]{8}", external.name), "Unexpected run name")
    _handoff(external, native)
    rows = []
    for group, directory, cases in (
        ("native", folder, NATIVE),
        ("local", external, LOCAL),
    ):
        for name in cases:
            rows.append(_row(kind, group, name, read(directory, name + ".json")))
    return rows


def _files(root):
    return {
        str(p.relative_to(root)): digest(p)
        for kind in KINDS
        for p in sorted((root / kind).rglob("*"))
        if p.is_file() and not p.is_symlink()
    }


def replay(root):
    root = private(root)
    index = read(root, "index.json")
    require(_files(root) == index["files"], "Missing or changed waiting evidence")
    native = index["packages"]["takler-core-native"]
    # Earlier wait indexes recorded the distribution alone.
    require(native in RELEASES, "Unknown waiting runtime")
    require(
        paired_runtime(
            index.get("native_api", RELEASES[native].service),
            native,
            index.get("summary_api"),
        ),
        "Invalid waiting runtime pairing",
    )
    return [row for kind in KINDS for row in _records(root, kind, native)]


def run(root):
    root = private(root)
    release = installed_release()
    root.mkdir(mode=0o700, parents=True)
    os.environ["TZ"] = "UTC"
    time.tzset()
    for kind in KINDS:
        folder = root / kind
        folder.mkdir(mode=0o700)
        asyncio.run(native(folder, kind))
        handoff(folder, kind)
    index = dict(
        native_api=release.service,
        summary_api=release.summary,
        packages={name: version(name) for name in ("takler", "takler-core-native")},
        controls={
            p.name: digest(p) for p in sorted(Path(__file__).parent.glob("wait*.py"))
        },
        files=_files(root),
    )
    (root / "index.json").write_text(json.dumps(index, indent=2) + "\n")
    rows = replay(root)
    with (root / "waiting.csv").open("x", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=rows[0], lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--verify", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    rows = (replay if args.verify else run)(args.runs_dir)
    if args.verify:
        with (args.runs_dir / "waiting.csv").open(newline="") as stream:
            require(
                list(csv.DictReader(stream))
                == [
                    {k: str(v) if v is not None else "" for k, v in r.items()}
                    for r in rows
                ],
                "Changed waiting export",
            )
    print(f"Checked {len(rows)} observations across {len(KINDS)} transports")


if __name__ == "__main__":
    main()
