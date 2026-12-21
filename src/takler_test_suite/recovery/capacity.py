"""Recheck CAP-006 fault attempts on fresh copies after the measured trial."""

import argparse
import asyncio
import csv
from hashlib import sha256
import json
import os
from pathlib import Path
from stat import S_IMODE
from tempfile import TemporaryDirectory

from takler.core import Bunch
from takler.exceptions import AttemptMismatchError
from takler.logging import configure
from takler.protocol.commands import CompleteCommand, InitCommand
from takler.server.checkpoint import CheckpointManager
from takler.server.scheduler import Scheduler

from ..harness.runtime import require
from ..schedule.audit import read, reconcile
from ..schedule.peer import final_state
from .inputs import private_root

MODES = ("rotate", "primary", "backup", "corrupt")
POSITIONS = (1, *range(21, 37))


def checksum(file):
    require(
        file.is_file()
        and not file.is_symlink()
        and S_IMODE(file.stat().st_mode) == 0o600,
        "Unprotected checkpoint",
    )
    with file.open("rb") as stream:
        return sha256(stream.read()).hexdigest()


def identities(data):
    """Match acceptances to rendered commands independently of restored tasks."""
    rows = [r for r in data["receipts"] if r["id"] in POSITIONS]
    selected = {r["id"]: r for r in rows}
    require(
        len(rows) == len(POSITIONS) == len(selected)
        and set(selected) == set(POSITIONS),
        "Incomplete acceptances",
    )
    expected = {}
    for i in POSITIONS:
        receipt = selected[i]
        (command,) = [r for r in data["commands"] if r["id"] == i]
        require(
            command["outcome"] == ("lost" if i == 1 else "ok")
            and all(
                receipt[k] == command[k]
                for k in ("path", "generation", "attempt", "tries")
            )
            and receipt["tries"] == 1
            and receipt["path"] == data["ready"]["paths"][5 + i]
            and receipt["generation"] == data["ready"]["generations"][5 + i],
            "Mismatched execution",
        )
        expected[receipt["path"]] = receipt
    require(
        len(expected) == len({r["attempt"] for r in rows}) == 17, "Repeated identity"
    )
    return expected


def check_restored(scheduler, data, expected, credentials):
    b = scheduler.bunch
    keys = data["ready"]["paths"]
    final = final_state(scheduler, [b.find_node(p) for p in keys])
    require(
        all(
            final[k] == data["service"]["final"][k]
            for k in ("count", "limits", "tasks")
        ),
        "Different task or capacity",
    )
    require(credentials.keys() == expected.keys(), "Different credential coverage")
    for path, receipt in expected.items():
        node = b.find_node(path)
        binding = credentials[path]
        require(
            node.attempt_id == receipt["attempt"] == binding["attempt_id"]
            and node.job_password == binding["password"]
            and node.job_password
            and node.definition_generation == receipt["generation"]
            and bool(node.submission_unknown_reason) == (receipt["id"] == 1)
            and node.state.node_status.name == "submitted",
            "Incorrect credential, state or attempt",
        )
    remote = b.find_flow("f000").find_limit("remote")
    declined = b.find_flow("f000").find_limit("declined")
    require(
        remote.value == 1
        and set(remote.node_paths) == {keys[6]}
        and declined.value == 0
        and not declined.node_paths,
        "Unexpected ownership",
    )
    return remote


def blocked(scheduler):
    reply = scheduler.run_command_server_resume(None)
    require(
        reply.status == "halted"
        and reply.flag == 33
        and "recovery" in reply.halt_causes,
        "Premature resume",
    )


def reject(scheduler, path, attempt):
    try:
        scheduler.run_command_complete(
            CompleteCommand(node_path=path, attempt_id=attempt)
        )
    except AttemptMismatchError:
        return
    raise ValueError("Accepted a stale or duplicate report")


async def callbacks(scheduler, data, expected, credentials):
    stale = [r for r in data["reports"] if r["stale"]]
    require(
        len(stale) == 2 and all(r["flag"] == 32 for r in stale),
        "Missing original stale reports",
    )
    for item in stale:
        reject(scheduler, item["path"], item["attempt"])
    attempts = [r["attempt"] for r in expected.values()]
    for i, path in enumerate(expected):
        reject(scheduler, path, attempts[i - 1])
    token = check_restored(scheduler, data, expected, credentials)
    outcomes = []
    # Finish the unknown receipt last so every unrelated attempt has to leave
    # its business token alone. The chain never leaves recovery mode.
    for path in reversed(expected):
        original = expected[path]
        attempt = original["attempt"]
        node = scheduler.bunch.find_node(path)
        await scheduler.run_command_init(
            InitCommand(
                node_path=path, attempt_id=attempt, task_id=str(1000 + original["id"])
            )
        )
        require(
            node.state.node_status.name == "active"
            and not node.submission_unknown_reason
            and token.value == 1,
            "Invalid Init",
        )
        scheduler.run_command_complete(
            CompleteCommand(node_path=path, attempt_id=attempt)
        )
        reject(scheduler, path, attempt)
        require(
            node.state.node_status.name == "complete"
            and node.attempt_id == attempt
            and token.value == int(original["id"] != 1),
            "Unexpected release",
        )
        outcomes.append(
            dict(
                position=original["id"],
                attempt=node.attempt_id,
                generation=node.definition_generation,
                path=path,
                status=node.state.node_status.name,
                occupied=token.value,
            )
        )
    require(not token.node_paths, "Remaining remote holder")
    blocked(scheduler)
    return dict(
        stale=len(stale),
        wrong=len(attempts),
        initialized=len(outcomes),
        completed=len(outcomes),
        duplicate=len(outcomes),
        released=1,
        outcomes=outcomes,
    )


async def verify(root, pair, mode):
    input_file = root / "fault.check"
    original = checksum(input_file)
    data = read(root)
    require(
        data["plan"]["window"] == "faults" and len(reconcile(data)) == 39,
        "Wrong fault trial",
    )
    expected = identities(data)
    # The measured peer writes one file. Only a new directory may rotate it.
    main = pair / "state.check"
    backup = pair / "state.check.b"
    if mode == "rotate":
        pair.mkdir(mode=0o700)
        main.write_bytes(input_file.read_bytes())
        require(checksum(main) == original, "Different source")
    else:
        receipt = json.loads((pair / "rotate.json").read_bytes())
        require(
            receipt["original"] == original == checksum(backup)
            and receipt["primary"] == checksum(main) != original,
            "Changed rotation",
        )
    credentials = json.loads(input_file.read_bytes())["secrets"]["job_passwords"]
    report = dict(
        original=original,
        source=mode,
        run=root.name,
        pid=os.getpid(),
        unknown=1,
        flight=16,
    )
    with TemporaryDirectory(dir=pair) as tmp:
        dest = main if mode == "rotate" else Path(tmp) / main.name
        if mode == "primary":
            dest.write_bytes(main.read_bytes())
        elif mode in ("backup", "corrupt"):
            (Path(tmp) / backup.name).write_bytes(backup.read_bytes())
            if mode == "corrupt":
                dest.write_bytes(b"{")
        scheduler = Scheduler(Bunch(port=str(data["ready"]["port"])))
        try:
            manager = CheckpointManager(scheduler.bunch, dest, expect_recovery=True)
            manager.query_scheduler = scheduler
            require(manager.restore(), "Missing checkpoint")
            label = "backup" if mode in ("backup", "corrupt") else "primary"
            require(
                manager.restore_summary["source"] == label
                and manager.restore_summary["in_flight_count"] == 17
                and manager.recovery_source.sha256
                == checksum(main if label == "primary" else backup),
                "Wrong selected file",
            )
            blocked(scheduler)
            check_restored(scheduler, data, expected, credentials)
            if mode == "rotate":
                require(manager.write_checkpoint(), "Unable to rotate isolated pair")
                require(
                    original == checksum(backup) != checksum(main),
                    "Wrong previous version",
                )
                report["primary"] = checksum(main)
            else:
                report.update(await callbacks(scheduler, data, expected, credentials))
                require(
                    checksum(main) == receipt["primary"]
                    and checksum(backup) == original,
                    "Source pair changed",
                )
        finally:
            scheduler.query_service.close()
    require(checksum(input_file) == original, "Measured file changed")
    with (pair / (mode + ".json")).open("x") as f:
        json.dump(report, f)
    return report


def review(root, pairs):
    """Bind each private callback result to the original receipt and content."""
    root = private_root(root)
    pairs = private_root(pairs)
    seen = set()
    trials = json.loads((root / "summary.json").read_bytes())["trials"]
    require(len(trials) == 64, "Incomplete matrix")
    for number in range(4):
        index = 16 * number + 15
        trial = trials[index]
        run = trial["run"]
        folder = root / f"{index:02d}-faults" / run
        require(
            trial["window"] == "faults"
            and trial["round"] == number
            and trial["warmup"] is (number == 0)
            and folder.parent == root / f"{index:02d}-faults"
            and folder.resolve() == folder
            and run not in seen,
            "Mismatched trial",
        )
        seen.add(run)
        expected = identities(read(folder))
        pair = private_root(pairs / str(number))
        source = checksum(folder / "fault.check")
        primary = checksum(pair / "state.check")
        require(
            source == checksum(pair / "state.check.b") != primary, "Mismatched source"
        )
        pids = set()
        for mode in MODES:
            capture = json.loads((pair / (mode + ".json")).read_bytes())
            require(
                capture["run"] == run
                and capture["source"] == mode
                and capture["original"] == source
                and capture["unknown"] == 1
                and capture["flight"] == 16
                and capture["pid"] not in pids,
                "Incorrect source receipt",
            )
            pids.add(capture["pid"])
            if mode == "rotate":
                require(capture["primary"] == primary, "Changed primary")
                continue
            require(
                capture["stale"] == 2
                and capture["released"] == 1
                and all(
                    capture[k] == 17
                    for k in ("wrong", "initialized", "completed", "duplicate")
                ),
                "Callback count",
            )
            for result, (name, original) in zip(
                capture["outcomes"], reversed(expected.items()), strict=True
            ):
                position = original["id"]
                require(
                    result
                    == dict(
                        position=position,
                        attempt=original["attempt"],
                        generation=original["generation"],
                        path=name,
                        status="complete",
                        occupied=int(position != 1),
                    ),
                    "Different completion",
                )
                yield dict(
                    round=number,
                    warmup=number == 0,
                    run=run,
                    source=mode,
                    position=position,
                    role="unknown" if position == 1 else "flight",
                    holder_after=result["occupied"],
                    status=result["status"],
                )


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("mode", choices=(*MODES, "review"))
    p.add_argument("trial", type=Path)
    p.add_argument("pair", type=Path)
    p.add_argument("--output", type=Path)
    a = p.parse_args()
    os.umask(0o077)
    configure(level="CRITICAL")
    if a.mode == "review":
        if not a.output or not a.trial.is_dir() or not a.pair.is_dir():
            p.error("review requires an existing batch, copies and --output")
        rows = list(review(a.trial, a.pair))
        with a.output.open("x", newline="") as output:
            w = csv.DictWriter(output, fieldnames=list(rows[0]), lineterminator="\n")
            w.writeheader()
            w.writerows(rows)
        return
    if a.output:
        p.error("--output is only for review")
    require(
        a.trial.is_dir() and a.pair.parent.is_dir(), "Missing trial or parent directory"
    )
    root = private_root(a.trial)
    parent = private_root(a.pair.parent)
    pair = parent / a.pair.name
    require(
        not pair.is_relative_to(root) and not pair.is_symlink(),
        "Separate copies required",
    )
    if a.mode != "rotate":
        require(pair.is_dir(), "Run rotate first")
        private_root(pair)
    asyncio.run(verify(root, pair, a.mode))


if __name__ == "__main__":
    main()
