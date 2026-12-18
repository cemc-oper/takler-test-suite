"""Walk pinned immutable nodes, independently of monitor pagination and merging."""

from hashlib import sha256
from itertools import zip_longest
import json
from pathlib import Path

from takler.server.full_snapshot import _full_node, _service_context

from ..harness.monitoring.evidence import compare, require
from .view import GROUPS, SELECTION, parse


def line(item):
    return (
        json.dumps(item, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        + "\n"
    ).encode()


def project(version, row, fact, *, extension=None):
    full = _full_node(version, row.path, tuple(GROUPS), monitor=extension is not None)
    groups = full["groups"]
    summary = full["summary"]
    parameters = groups["parameters"]
    packed = [
        row.path,
        row.parent,
        list(row.children),
        [
            summary.get(name)
            for name in (
                "name",
                "node_kind",
                "type_id",
                "status",
                "suspended",
                "definition_generation",
                "attempt_id",
            )
        ],
        [
            [
                groups["definition"][key]
                for key in (
                    "trigger",
                    "complete_trigger",
                    "script_path",
                    "times",
                    "repeat",
                    "events",
                    "meters",
                    "limits",
                    "in_limits",
                )
            ],
            [
                [
                    [item["name"], item.get("value"), item["redacted"]]
                    for item in parameters[k]
                ]
                for k in ("user", "generated")
            ],
            [
                groups["runtime"][key]
                for key in (
                    "begun",
                    "calendar",
                    "task_id",
                    "try_no",
                    "attempt_id",
                    "submitted_at",
                    "started_at",
                    "ended_at",
                    "aborted_reason",
                    "submission_unknown_reason",
                    "events",
                    "meters",
                    "limits",
                    "repeat",
                    "status",
                    "event_values",
                    "meter_values",
                    "limit_usage",
                    "time_free",
                    "repeat_value",
                    "trigger_free",
                    "complete_trigger_free",
                )
            ],
            [
                groups["artifacts"][key]
                for key in (
                    "job_ref",
                    "jobout_ref",
                    "orvix_info_path",
                    "not_applicable",
                )
            ],
        ],
    ]
    check = [fact.reason, fact.tree, fact.checked_at, fact.completion] if fact else None
    return line(["put", packed, check, extension])


def save(pins, directory=Path(".")):
    cache = {}
    references = []
    for index, (info, version, facts) in enumerate(pins):
        require(info["target"][0] == version.state_version, "wrong reference version")
        context = _service_context(version)
        guard = None
        if context["status"] == "halted":
            guard = (
                "recovery_halt"
                if "recovery" in context["halt_causes"]
                else "service_halt"
            )
        digest = sha256()
        with (directory / f"reference-{index}.ndjson").open("xb") as output:

            def emit(data):
                output.write(data)
                digest.update(data)

            emit(line(["context", [], context, guard]))
            for row in version.iter_nodes():
                fact = facts.get(row)
                cached = cache.get(row.path)
                # Only plain nodes are independent of ancestor-generated paths.
                if not (cached and cached[0] is row and cached[1] is fact):
                    data = project(version, row, fact)
                    if row.simple:
                        cache[row.path] = (row, fact, data)
                else:
                    data = cached[2]
                emit(data)
        references.append(
            dict(**info, sha256=digest.hexdigest(), nodes=len(version.index))
        )
    (directory / "reference.json").write_text(json.dumps(references))


def compare_record(left, right):
    if left[0] != "put":
        compare(left, right, "context")
        return
    path = left[1][0]
    require(
        len(right) == 4 and right[0] == "put" and len(right[1]) == 5, f"{path}/record"
    )
    compare(left[1][:3], right[1][:3], path + "/structure")
    compare(left[1][3], right[1][3], path + "/summary")
    for name, expected, actual in zip(
        GROUPS[1:5], left[1][4], right[1][4], strict=True
    ):
        compare(expected, actual, path + "/" + name)
    compare(left[2:], right[2:], path + "/observations")


def check_files(directory, index, phase, expected, received):
    left_digest, right_digest = sha256(), sha256()
    with (
        (directory / f"reference-{index}.ndjson").open("rb") as a,
        (directory / f"installed-{phase}.ndjson").open("rb") as b,
    ):
        for left, right in zip_longest(a, b):
            require(left and right, "different record counts")
            if left != right:
                compare_record(parse(left), parse(right))
            left_digest.update(left)
            right_digest.update(right)
    require(left_digest.hexdigest() == expected, "reference changed")
    require(right_digest.hexdigest() == received, "installation changed")


def verify(directory, reports):
    pins = json.loads((directory / "reference.json").read_text())
    hashes = json.loads((directory / "installed.json").read_text())
    require(len(pins) == len(hashes) == len(reports) > 0, "missing target")
    source = None
    for i, (ref, report) in enumerate(zip(pins, reports, strict=True)):
        phase = report["phase"]
        require(
            ref["source"] == source and ref["selection_hash"] == SELECTION,
            "reference discontinuity",
        )
        for key in ("nodes", "target", "session_id", "monitor_id", "selection_hash"):
            compare(ref[key], report[key], phase + "/" + key)
        require(
            reports[0]["monitor_id"] == report["monitor_id"]
            and reports[0]["session_id"] == report["session_id"],
            "reader reset",
        )
        require(
            report["begin"]
            <= ref["ns"]
            <= report["header"]
            <= report["first"]
            <= report["last"]
            <= report["valid"]
            <= report["installed"]
            <= report["confirmed"],
            "target times",
        )
        check_files(directory, i, phase, ref["sha256"], hashes[phase])
        source = ref["target"]
    return pins
