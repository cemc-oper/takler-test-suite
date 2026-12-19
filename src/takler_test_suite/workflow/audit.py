"""Offline reconciliation of private EXE-004 evidence, independent of the driver."""

from ..harness.forecast import REQUIREMENTS as SPEC, STEPS, check_outcome
from ..harness.runtime import require
from .ledger import reconcile_processes
from .receipts import read

PATH = {k: v["path"] for k, v in STEPS.items()}


def barriers(scenario):
    yield "loaded", ("unknown",) * 4, (), False, 0
    for name, event, step in (
        ("prepare", False, 0),
        ("ready", True, 0),
        ("step20", True, 20),
        ("step80", True, 80),
    ):
        yield name, ("active", "queued", "queued", "queued"), (), event, step
    yield (
        "parallel",
        ("complete", "active", "active", "queued"),
        ("left", "right"),
        True,
        80,
    )
    held = ("complete", "complete", "active", "queued")
    yield "held", held, ("right",), True, 80
    if scenario == "right_held":
        yield "after-timeout", held, ("right",), True, 80
    if scenario == "right_exit_7":
        yield "final", ("complete", "complete", "aborted", "queued"), (), True, 80
    else:
        yield "merging", ("complete", "complete", "complete", "active"), (), True, 80
        yield "final", ("complete",) * 4, (), True, 80


def _phases(root, scenario, receipts):
    expected = list(barriers(scenario))
    phases = read(root, "phases.json")
    require(
        list(phases) == [row[0] for row in expected],
        "Missing or reordered controller evidence",
    )
    prior_time = prior_tree = prior_fact = 0
    for name, states, holders, event, step in expected:
        phase = read(root, "phase-" + name + ".json")
        nodes = phase["nodes"]
        tree = phase["position"]["tree"]
        observation = phase["position"]["observation"]
        require(
            phase["sampled_ns"] > prior_time
            and tree >= prior_tree
            and observation >= prior_fact
            and all(phase[k] == value for k, value in phases[name].items())
            and phase["states"] == dict(zip(PATH, states, strict=True))
            and phase["holders"] == list(holders)
            and phase["event"] is event
            and phase["step"] == step
            and (tree > prior_tree or name == "after-timeout"),
            "Stale or reordered monitor version",
        )
        prior_time, prior_tree, prior_fact = phase["sampled_ns"], tree, observation
        require(
            phase["service"]["status"] == "running"
            and nodes[SPEC["root"]]["summary"]["definition_generation"]
            == receipts["prepare"]["generation"],
            "Service or generation changed",
        )
        for (task, path), status in zip(PATH.items(), states, strict=True):
            row = nodes[path]
            runtime = row["groups"]["runtime"]
            require(
                row["summary"]["status"] == status == runtime["status"]
                and not row["summary"]["suspended"]
                and not runtime["submission_unknown_reason"],
                "Unexpected monitor state",
            )
            require(
                row["summary"]["definition_generation"]
                == receipts["prepare"]["generation"],
                "Wrong attempt generation",
            )
            if status in ("unknown", "queued"):
                require(
                    row["summary"]["attempt_id"] is None
                    and runtime["try_no"] == 0
                    and runtime["attempt_id"] is None
                    and runtime["task_id"] is None,
                    "Unscheduled task acquired an identity",
                )
            else:
                item = receipts[task]
                require(
                    runtime["attempt_id"]
                    == row["summary"]["attempt_id"]
                    == item["attempt"]
                    and runtime["try_no"] == 1
                    and runtime["task_id"] == str(item["pid"])
                    and runtime["started_at"],
                    "Monitor and local process identity differ",
                )
                if status in ("aborted", "complete"):
                    require(
                        runtime["ended_at"]
                        and (
                            ("exit=7" in (runtime["aborted_reason"] or ""))
                            if status == "aborted"
                            else runtime["aborted_reason"] is None
                        ),
                        "Missing terminal evidence",
                    )
        start = nodes[PATH["prepare"]]["groups"]["runtime"]
        require(
            start["event_values"] == {"ready": event}
            and start["meter_values"] == {"step": step},
            "Unobserved event or meter transition",
        )
        usage = nodes[SPEC["root"]]["groups"]["runtime"]["limit_usage"]["workers"]
        require(
            usage["value"] == len(holders)
            and sorted(usage["node_paths"]) == sorted(PATH[k] for k in holders),
            "Missing or unexpected reservation",
        )
    return phases


def _wait(item, receipts, expected):
    sample = item["last"]
    target = item["target"]
    require(
        item["status"] == expected
        and sample
        and target["scope_path"] == SPEC["root"]
        and target["definition_generation"] == receipts["right"]["generation"]
        and target["session_id"] == sample["session_id"]
        and target["exits"] == [PATH["merge"]]
        and target["required"] == list(PATH.values())[:3]
        and dict(target["attempts"])
        == {PATH[k]: receipts[k]["attempt"] for k in ("prepare", "left", "right")}
        and item["started_at"] <= sample["sampled_at"] <= item["finished_at"]
        and sample["sampled_at"] < item["deadline"]
        and sample["as_of"],
        "Wrong, incomplete or stale result evidence",
    )
    tasks = sample["tasks"]
    require(
        [t["path"] for t in tasks] == list(PATH.values()), "Incomplete result coverage"
    )
    for (key, path), task in zip(PATH.items(), tasks, strict=True):
        if key == "merge" and expected != "success":
            require(
                task["status"] == "queued"
                and task["attempt_id"] is None
                and task["try_no"] == 0
                and task["ended_at"] is None,
                "Blocked merge acquired an attempt",
            )
            continue
        require(
            task["attempt_id"] == receipts[key]["attempt"]
            and task["try_no"] == 1
            and task["started_at"]
            and bool(task["ended_at"]) == (task["status"] in ("aborted", "complete")),
            "Wait switched attempt",
        )
        if key == "right" and expected == "timeout":
            require(
                task["status"] == "active" and task["reason"] == "init",
                "Missing active right branch",
            )
        elif key == "right" and expected == "failed":
            require(
                task["status"] == "aborted" and task["reason"] == "reported_abort",
                "Missing failure proof",
            )
        else:
            require(
                task["status"] == "complete" and task["reason"] == "reported_complete",
                "Incomplete result or forced completion",
            )
    window = item["deadline"] - item["started_at"]
    if expected == "timeout":
        require(
            abs(window - SPEC["controls"]["right_held_seconds"]) < 1e-6
            and item["finished_at"] >= item["deadline"]
            and sample["status"] == "waiting"
            and item["reason"] == "deadline",
            "Short observation was not an actual timeout",
        )
    else:
        require(
            item["finished_at"] < item["deadline"]
            and 0 < window <= SPEC["controls"]["normal_seconds"]
            and sample["status"] == expected
            and item["reason"]
            == ("required_complete" if expected == "success" else "required_failed"),
            "Late or unjustified result",
        )


def _between(sample, earlier, later):
    return all(
        earlier["position"][field]
        <= sample["position"][field]
        <= later["position"][field]
        for field in ("tree", "observation")
    )


def reconcile(root, report):
    row = report["workflow"]
    scenario = row["scenario"]
    expected = SPEC["scenarios"][scenario]
    receipts = read(root, "receipts.json")
    ledger = reconcile_processes(root, report, receipts, row)
    phases = _phases(root, scenario, receipts)
    normal = read(root, "normal.json")
    _wait(normal, receipts, expected["final"])
    progress = read(root, "progress.json")
    require(
        progress
        and progress[0]["status"] == "waiting"
        and progress[0]["session_id"] == normal["last"]["session_id"]
        and progress[0]["tasks"][2]["status"] == "active"
        and progress[0]["tasks"][2]["attempt_id"] == receipts["right"]["attempt"]
        and normal["started_at"]
        <= progress[0]["sampled_at"]
        < normal["last"]["sampled_at"]
        and _between(
            progress[0], phases.get("after-timeout", phases["held"]), normal["last"]
        )
        and _between(normal["last"], progress[0], phases["final"]),
        "Normal wait did not start before release",
    )
    prior = read(root, "preflight.json")
    require(
        prior["before"] == prior["after"]
        and prior["after"]["session"] == normal["last"]["session_id"]
        and not any(prior["effects"].values())
        and prior["files_unchanged"]
        and prior["builder_unchanged"],
        "Preview or observation changed service identity",
    )
    short = None
    if scenario == "right_held":
        short = read(root, "short.json")
        _wait(short, receipts, "timeout")
        require(
            short["target"] == normal["target"]
            and short["finished_at"] <= normal["started_at"]
            and _between(short["last"], phases["held"], phases["after-timeout"])
            and phases["after-timeout"]["sampled_ns"] - phases["held"]["sampled_ns"]
            >= 2_000_000_000,
            "Short observation did not preserve the original execution",
        )
    else:
        require(not (root / "short.json").exists(), "Unexpected timeout sample")
    first = short or normal
    result_file = root / "data/forecast.result.txt"
    product = result_file.read_bytes() if result_file.exists() else None
    sums = {
        name: (root / "data" / f"forecast.{name}.sum").read_bytes()
        for name in ("left", "right")
    }
    check_outcome(
        scenario,
        first=first["status"],
        final=normal["status"],
        starts=ledger["starts"],
        finishes=ledger["finishes"],
        right_exit=ledger["right_exit"],
        sums=sums,
        result=product,
    )
    if not expected["merge_runs"]:
        require(
            not list((root / "jobs" / "forecast").glob("merge.*")),
            "Merge artifacts after right failure",
        )
    return dict(
        first=first["status"],
        final=normal["status"],
        merge_runs=int("merge" in receipts),
        right_exit=ledger["right_exit"],
        overlap_ns=ledger["overlap_ns"],
        child_reports=ledger["child_reports"],
        business_bytes=len(product or b""),
        first_wait_s=first["finished_at"] - first["started_at"],
        normal_wait_s=normal["finished_at"] - normal["started_at"],
        authorizations=len(ledger["authorized"]),
        real_receipts=len(receipts),
        phases=len(phases),
        kernel_reaped=True,
        cleanup_verified=True,
    )
