"""Reconcile a live Monitor, CLI and independently painted terminal after restart."""

import asyncio
from contextlib import ExitStack
import json
from types import SimpleNamespace

from ...full_monitor.product import Reader
from ..online import write_definition
from ..runner import execute
from ..runtime import require
from .compatibility import configure
from .compatibility_wire import LEAF, compare_capture, strict, terminal, tree, v1
from .live_terminal import Terminal


def reconnect(evidence, service, cell, tools):
    base = evidence.directory
    go = tools[cell.client]["monitor"] if cell.language == "go" else None
    with ExitStack() as contexts:
        reader = contexts.enter_context(
            Reader(base / "reconnect", service.port, cell.transport, service.env, go=go)
        )
        initial = reader.state("current", 1)
        require(initial["nodes"] == 4 and not initial["stale"], "Missing initial view")
        if go is None:
            ui = contexts.enter_context(
                Terminal(base / "pty", service.port, cell.transport, service.env)
            )
            ui.frame("initial", "Monitor current", "4 nodes", "pair")
            ui.keys("/")
            ui.frame("search", "Find path in this view")
            ui.keys("-l", "first")
            ui.observe(input=True)
            ui.keys("Enter")
            ui.observe(state="current", selected=LEAF, detail=LEAF, controls=True)
            ui.frame("selected", "Path:", LEAF)
        service.stop()
        down = reader.state("disconnected")
        # Graceful shutdown can publish a last complete state before the outage.
        saved = [
            row
            for row in reader.events[: reader.events.index(down)]
            if row["event"] == "saved"
        ]
        require(
            down["stale"]
            and saved
            and all(
                down[k] == saved[-1][k]
                for k in ("index", "position", "session_id", "monitor_id")
            ),
            "Disconnection published a view",
        )
        if go is None:
            ui.frame("offline", "Monitor disconnected", "stale")
            ui.observe(state="disconnected", stale=True, controls=False, files=False)
        service.start()
        rebuilding = reader.state("rebuilding")
        require(
            rebuilding["reason"] == "session_changed" and not rebuilding.get("nodes"),
            "Previous server's view is accessible",
        )
        now = reader.state("current", down["index"] + 1, timeout=20)
        require(
            now["session_id"] != initial["session_id"]
            and now["monitor_id"] != initial["monitor_id"]
            and now["nodes"] == 4
            and not now["stale"],
            "Incomplete Monitor restart",
        )
        reference = json.loads(service.client("snapshot").stdout)
        evidence.write_json("after-restart.json", reference)
        held = reference["completion"]["service"]
        require(
            held["status"] == "halted" and "recovery" in held["halt_causes"],
            "Missing restart protection",
        )
        compare_capture(
            reader.directory / f"installed-{now['index']:06d}.ndjson",
            reference,
            now,
            expected_guard="recovery_halt",
        )
        if go is None:
            ui.frame(
                "online",
                "Monitor current",
                "4 nodes",
                "pair",
                absent=("stale",),
                timeout=20,
            )
            ui.observe(state="current", stale=False, nodes=4)
    wrong = dict(
        service.env, TAKLER_SECRET_FILE=str(service.directory / "security/wrong.secret")
    )
    with Reader(
        base / "rejected", service.port, cell.transport, wrong, go=go
    ) as rejected:
        denied = rejected.state("denied")
        require(
            denied["reason"] == "permission_denied"
            and not denied["index"]
            and not denied.get("nodes"),
            "Rejected reader published a view",
        )
    if go is None:
        with Terminal(base / "denied-pty", service.port, cell.transport, wrong) as ui:
            ui.frame(
                "denied", "Monitor denied", "permission_denied", absent=(LEAF, "second")
            )
            ui.observe(state="denied", nodes=0, controls=False, files=False)


def run(directory, cell, tools):
    class Entry:
        @staticmethod
        def prepare(evidence, service):
            configure(service, cell, tools)
            evidence.report["compatibility"] = cell.name

        @staticmethod
        def run(evidence, service):
            service.client("load", str(write_definition(evidence, tree())))
            v1(evidence, service)
            mode = strict(evidence, service, cell, tools, legacy=False)
            if cell.language == "python":
                asyncio.run(terminal(evidence, service, False))
                service.client("resume", LEAF)
            reconnect(evidence, service, cell, tools)
            evidence.record_checks(
                mode=mode,
                tui="full" if cell.language == "python" else None,
                restarted=True,
                denied=True,
            )

    return execute(
        SimpleNamespace(id="WIRE"),
        "local",
        directory,
        cell.transport,
        cell.language,
        entry=Entry,
    )
