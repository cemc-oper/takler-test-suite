"""Operator entry points on an isolated tree, after the two complete QRY cases."""

import asyncio
from hashlib import sha256
import json
import os
from types import SimpleNamespace
from unittest.mock import patch

from takler.core import Flow
from takler.protocol.full_snapshot_codec import unpack_node

from ...full_monitor.product import Reader
from ...full_monitor.view import GROUPS, SELECTION, parse
from ..online import write_definition
from ..probe import Probe
from ..runner import execute
from ..runtime import require
from .compatibility import audit, check_capabilities, configure
from .evidence import compare

SCOPE = "/pair"
LEAF = SCOPE + "/first"
WIDE = "城市" * 48000


def tree():
    flow = Flow("pair")
    flow.add_parameter("SITE", "west")
    task = flow.add_task("first")
    task.add_event("ready")
    task.add_meter("percent", 0, 100)
    flow.add_task("second").add_parameter("WIDE", WIDE)
    return flow


def v1(evidence, service):
    with Probe(evidence, service) as probe:
        caps = probe.ok(
            "raw", document={"kind": "capabilities_request", "schema_version": 1}
        )
        check_capabilities(caps)
        first = probe.ok("summary", scope=SCOPE)
        paths = [SCOPE, LEAF, SCOPE + "/second"]
        require(first["paths"] == paths, "v1 path order")
        unchanged = probe.ok("since")
        require(unchanged["nodes"] == first["nodes"], "v1 no-op sync")
        detail = probe.ok(
            "detail", path=LEAF, groups=["parameters", "runtime", "definition"]
        )
        require(detail["path"] == LEAF, "wrong detail target")
        evidence.write_json("samples.json", dict(first=first, detail=detail, caps=caps))
    commands = {}
    for label, argv in {
        "show": ["show", "--scope", SCOPE],
        "sync": ["sync", "--scope", SCOPE, "--polls", "2", "--interval", "0"],
        "missing": ["show", "--scope", SCOPE + "/absent"],
        "denied": ["show", "--scope", SCOPE],
    }.items():
        env = service.env.copy()
        if label == "denied":
            env["TAKLER_SECRET_FILE"] = str(service.directory / "security/wrong.secret")
        result = service.client(*argv, env=env, allow_failure=True)
        commands[label] = dict(
            code=result.returncode, out=result.stdout, err=result.stderr
        )
        evidence.write_json("commands.json", commands)
        if label in ("show", "sync"):
            require(
                result.returncode == 0 and "first" in result.stdout, f"failed {label}"
            )
        else:
            require(
                result.returncode != 0 and not result.stdout.strip(),
                f"accepted {label}",
            )
    require(
        not any(x["command"].startswith("monitor") for x in audit(service)),
        "legacy opened a monitor",
    )


def compare_capture(path, reference, row, *, expected_guard=None):
    lines = path.read_bytes().split(b"\n")
    require(lines[-1] == b"" and len(lines) == 6, "incomplete public tree")
    context, outside, service, guard = parse(lines[0])
    require(
        context == "context" and outside == [] and guard == expected_guard,
        "root context",
    )
    full = reference["completion"]
    require(
        row["position"] == {"tree": full["state_version"], "observation": 0}
        and full["session_id"] == row["session_id"]
        and row["selection_hash"] == SELECTION,
        "different monitor version",
    )
    compare(full["service"], service)
    records = []
    for line in lines[1:-1]:
        op, packed, fact, extension = parse(line)
        require(
            op == "put" and fact is None and extension is None, "unexpected tree data"
        )
        node = unpack_node(packed, GROUPS)
        records.append(node["path"])
        expected = dict(reference["nodes_by_path"][node["path"]])
        if node["path"] == SCOPE + "/second":
            # Only v1 exposes the transfer descriptor. Validate its complete
            # pointer, byte length and digest before comparing the actual value.
            [ref] = expected.pop("blob_refs")
            require(
                set(ref) == {"blob_id", "pointer", "total_bytes", "sha256"}
                and ref["blob_id"]
                and ref["pointer"] == "/groups/parameters/user/0/value"
                and ref["total_bytes"] == len(WIDE.encode())
                and ref["sha256"] == sha256(WIDE.encode()).hexdigest()
                and node["groups"]["parameters"]["user"][0]["value"] == WIDE,
                "bad v1 chunk proof",
            )
        compare(expected, node)
    require(records == ["/", SCOPE, LEAF, SCOPE + "/second"], "tree order")


def strict(evidence, service, cell, tools, *, legacy=None):
    if legacy is None:
        legacy = cell.server == "old"
    directory = evidence.directory / "strict"
    with Reader(
        directory,
        service.port,
        cell.transport,
        service.env,
        go=tools[cell.client]["monitor"] if cell.language == "go" else None,
    ) as reader:
        if legacy:
            row = reader.state("unsupported")
            require(
                row["legacy"]
                and row["reason"] == "unsupported_capability"
                and not row["index"],
                "strict reader did not report a verified legacy service",
            )
            return "unsupported"
        for index in (1, 2):
            if index == 2:
                service.client("suspend", LEAF)
            row = reader.state("current", index)
            require(
                row["index"] == index and row["nodes"] == 4 and not row["stale"],
                "unusable view",
            )
            full = json.loads(service.client("snapshot").stdout)
            evidence.write_json(f"reference-{index}.json", full)
            compare_capture(directory / f"installed-{index:06d}.ndjson", full, row)
            require(
                full["nodes_by_path"][LEAF]["summary"]["suspended"] is (index == 2),
                "stale suspension",
            )
        service.client("ping")
    commands = {x["command"] for x in audit(service) if x["outcome"] == "success"}
    require(
        {
            "monitor_" + op
            for op in ("capabilities", "open", "page", "chunk", "poll", "ack", "close")
        }
        <= commands,
        "incomplete monitor audit",
    )
    service.client("resume", LEAF)
    return "full"


async def terminal(evidence, service, legacy):
    from takler.tui.app import TaklerTuiApp
    from takler.tui.service import TaklerTuiService
    from takler.tui.monitor import MonitorTuiView

    async def eventually(test):
        async with asyncio.timeout(12):
            while not test():
                await asyncio.sleep(0.02)

    with patch.dict(os.environ, service.env):
        connection = TaklerTuiService(
            "127.0.0.1", service.port, transport_name=service.transport
        )
        app = TaklerTuiApp(connection)
        async with app.run_test(size=(112, 35)) as pilot:
            await eventually(
                lambda: app._snapshot is not None and not app._status_bar._stale
            )
            require(app._legacy is legacy, "wrong TUI compatibility mode")
            require(
                isinstance(app._snapshot, MonitorTuiView) is not legacy,
                "mistaken full view",
            )
            if legacy:
                app._tree.reveal_query_path(LEAF)
                await pilot.pause()
                app._tree.select_path(LEAF)
                await pilot.press("enter")
            else:
                await pilot.press("slash", "f", "i", "r", "s", "t", "enter")
            await eventually(
                lambda: (
                    app._current_node
                    and app._current_node.path == LEAF
                    and app._current_node.events
                )
            )
            require(
                app._target_identity(LEAF) is not None, "trusted target unavailable"
            )
            before = str(app._monitor_line.render())
            require(
                ("Legacy" in before and "sampled" in before)
                if legacy
                else "v" in before,
                "coverage not visible",
            )
            app.action_suspend()
            await eventually(lambda: app._current_node and app._current_node.suspended)
            await pilot.pause()
            (evidence.directory / "terminal.svg").write_text(app.export_screenshot())
            after = str(app._monitor_line.render())
            evidence.write_json(
                "terminal.json",
                dict(legacy=legacy, before=before, after=after, suspended=True),
            )
        require(connection._connected is False, "TUI left the command connection open")


def run_wire(directory, cell, tools):
    class Wire:
        @staticmethod
        def prepare(evidence, service):
            configure(service, cell, tools)
            evidence.report["compatibility"] = cell.name

        @staticmethod
        def run(evidence, service):
            definition = write_definition(evidence, tree())
            service.client("load", str(definition))
            v1(evidence, service)
            result = "v1"
            tui = None
            if cell.client == "new":
                result = strict(evidence, service, cell, tools)
                if cell.language == "python":
                    asyncio.run(terminal(evidence, service, cell.server == "old"))
                    tui = "legacy" if cell.server == "old" else "full"
            evidence.record_checks(mode=result, tui=tui)

    return execute(
        SimpleNamespace(id="WIRE"),
        "local",
        directory,
        cell.transport,
        cell.language,
        entry=Wire,
    )
