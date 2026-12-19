"""Check an observed reason against one complete version and its identity."""

from dataclasses import asdict
from datetime import datetime, timedelta
import json
import time

from takler.client.results import ResultTarget, wait_for_result

from ..harness.runtime import require
from .exercise import _result_data


def target(view, path):
    node = view.get(path)
    return ResultTarget(
        path,
        node.definition_generation,
        exits=(path,),
        attempts={path: node.attempt_id} if node.attempt_id else {},
        session_id=view.session_id,
    )


def _utc(value):
    return datetime.fromisoformat(value).utcoffset() == timedelta(0)


def facts(view, path, status, reason):
    node = view.get(path)
    check = node.last_check
    runtime = node.groups["runtime"]
    require(
        node.status == runtime["status"] == status
        and node.attempt_id == runtime["attempt_id"]
        and node.definition_generation
        == view.flow_generations["/" + path.split("/")[1]]
        and (check.reason if check else None) == reason
        and _utc(view.as_of),
        f"Expected {status}/{reason}, got {node.status}/{check.reason if check else None}",
    )
    params = view.parameters(path)
    for name, expected in (
        ("TAKLER_RID", runtime["task_id"]),
        ("TAKLER_ATTEMPT_ID", node.attempt_id),
    ):
        require(
            params[name]["value"] == expected
            and params[name]["source_path"] == path
            and not params[name]["redacted"],
            "Generated identity differs from this task's runtime",
        )
    if check:
        require(
            0 < check.tree <= view.position.tree and _utc(check.checked_at),
            "Missing check time or invalid source version",
        )
    if status in ("queued", "unknown"):
        require(
            node.attempt_id is None and runtime["task_id"] is None,
            "Waiting task acquired an execution identity",
        )
    if status == "submitted":
        require(
            node.attempt_id
            and runtime["task_id"] is None
            and runtime["started_at"] is None,
            "Job identity inferred before Init",
        )
    return dict(
        path=path,
        status=status,
        suspended=node.suspended,
        attempt=node.attempt_id,
        try_no=runtime["try_no"],
        rid=params["TAKLER_RID"]["value"],
        task_id=runtime["task_id"],
        generation=node.definition_generation,
        check=asdict(check) if check else None,
        session=view.session_id,
        position=view.position.model_dump(),
        as_of=view.as_of,
        sampled_ns=time.monotonic_ns(),
        unknown=bool(runtime["submission_unknown_reason"]),
        service=view.service["status"],
        guard=view.scope_guard,
    )


class Records:
    """The run directory is private. No execution identity goes to stdout."""

    def __init__(self, root):
        self.root = root
        self.items = {}

    def write(self, key, **data):
        require(key not in self.items, "Repeated control observation")
        self.items[key] = data
        (self.root / f"{key}.json").write_text(json.dumps(data, indent=2) + "\n")

    def see(self, key, view, path, status, reason, **extra):
        item = facts(view, path, status, reason)
        self.write(key, **item, **extra)
        return item

    def result(self, key, outcome, status, *, reason=None, task=None, progress=None):
        self.write(key, result=_result_data(outcome))
        require(
            outcome.status == status,
            f"Expected {status} at {key}, got {outcome.status}",
        )
        last = outcome.last
        if status == "denied":
            require(last is None, "Revocation retained private evidence")
        if status in ("timeout", "failed", "success"):
            require(
                last
                and last.session_id == outcome.target.session_id
                and len(last.tasks) == 1
                and last.tasks[0].path == outcome.target.exits[0]
                and last.tasks[0].attempt_id
                == dict(outcome.target.attempts).get(last.tasks[0].path)
                and outcome.started_at <= last.sampled_at <= outcome.finished_at
                and last.sampled_at < outcome.deadline
                and _utc(last.as_of),
                "Missing or unbound observation",
            )
            if status == "timeout":
                require(
                    outcome.finished_at >= outcome.deadline
                    and last.status in ("waiting", "retrying"),
                    "Premature timeout or silent success",
                )
            else:
                require(
                    outcome.finished_at < outcome.deadline and last.status == status,
                    "Late result",
                )
        if reason:
            require(
                last and last.reason == reason, "Unexpected result reason at " + key
            )
        if task:
            require(
                last and last.tasks[0].reason == task, "Unexpected task proof at " + key
            )
        if progress:
            require(last and last.status == progress, "Unexpected progress at " + key)

    def observe(self, key, client, binding, status, **expect):
        timeout = 0.65 if status == "timeout" else 5.0
        result = wait_for_result(client, binding, timeout=timeout, interval=0.05)
        self.result(key, result, status, **expect)
        return result
