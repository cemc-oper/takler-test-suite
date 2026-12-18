"""Persistent failure, masked inheritance and actions seen through terminal cells."""

from contextlib import ExitStack
import time

from takler.core import Task
from takler.protocol import monitor_v1 as wire

from ..harness.runtime import require
from ..replay.clock import monotonic_ns
from .fault_peer import PATH
from .view import SELECT


def search(ui, term, label):
    ui.keys("/")
    ui.frame(label + "-box", "Find path in this view")
    ui.keys("-l", term)
    ui.observe(input=True)
    ui.keys("Enter")
    return ui.observe(state="current", selected=PATH, matches=1, controls=True)


def failed(flow):
    node = flow.children[1]
    node.increment_try_no()
    node.abort("failed check")


def replacement(flow):
    fresh = Task("hidden")
    fresh.add_parameter("LABEL", "replacement")
    flow.update_child("hidden", fresh)


def current(reader, version):
    return reader.wait(
        lambda row: row.get("state") == "current" and row["position"]["tree"] == version
    )


def saved_views(peer, ui):
    hashes = []
    for row in ui.rows():
        if row["event"] == "open":
            directory = (
                ui.directory
                if row["number"] == 1
                else ui.directory / f"scope-{row['number']}"
            )
        elif row["event"] == "saved":
            hashes.append(peer.verify(directory, row))
    require(
        hashes and not any(s["event"] == "suspend" for s in ui.rows()),
        "stale control reached the service",
    )
    return len(hashes)


def cancel_slow(peer, ui, transport, healthy):
    gate = peer.gate(
        lambda req, reply, reader: (
            reply.index == 1 and reader.current.header.source is None
        )
    )
    with peer.reader("slow", "python", transport) as slow:
        gate.entered()
        peer.slots(4)
        require(slow.state("receiving")["stale"], "partial view readable")
        denied = peer.call(
            transport,
            wire.Open(
                version=1,
                op="open",
                request_id="fifth",
                selection=wire.Selection(**SELECT),
            ),
        )
        require(denied.code == "resource_exhausted", "fifth reader acquired lease")
        version = peer.write(lambda flow: flow.children[0].set_meter("progress", 24))
        for r in healthy:
            peer.verify(r.directory, current(r, version))
        ui.keys("p")
        ui.frame("busy", f"v{version}.0", "pong")
        require(not gate.done.is_set(), "reader stopped before cancellation")
        start = monotonic_ns()
        slow.command("pause")
        state = slow.state("paused")
        require(state["stale"] and not state.get("nodes"), "cancelled page installed")
        peer.slots(3)
        gate.release.set()
        require(gate.done.wait(3), "blocked page not released")
        slow.command("resume")
        fresh = slow.state("current", 1)
        require(fresh["monitor_id"] != gate.monitor, "resumed obsolete reader")
        peer.verify(slow.directory, fresh)
        peer.slots(4)
    peer.slots(3)
    return (gate.end - start) / 1e6


def exercise(peer, transport):
    gate = peer.gate(lambda req, reply, r: reply.index == 1)
    with ExitStack() as stack:
        ui = stack.enter_context(peer.reader("terminal", "tui", transport))
        gate.entered()
        ui.frame("initial", "Monitor receiving", "pages 1")
        ui.observe(state="receiving", nodes=0, controls=False, files=False)
        ui.keys("p")
        ping = ui.frame("ping", "pong", "Monitor receiving")
        gate.release.set()
        base = ui.frame("base", "Monitor current", "5 nodes", "forecast")
        require(ping["ns"] < gate.end, "command queued behind initial view")
        published = next(row for row in ui.rows() if row.get("state") == "confirming")
        first = (base["ns"] - published["ns"]) / 1e6
        require(0 <= first <= 2000, "initial terminal lag")
        healthy = [
            stack.enter_context(peer.reader(lang, lang, transport, "b"))
            for lang in ("python", "go")
        ]
        identities = [r.state("current", 1)["monitor_id"] for r in healthy]
        cancel_ms = cancel_slow(peer, ui, transport, healthy)
        for value in range(5):
            peer.write(lambda flow: flow.children[1].set_meter("progress", value + 1))
            time.sleep(0.085)
        version = peer.write(failed)
        alert = ui.frame("folded", "Alerts 1", "aborted 1", PATH, f"v{version}.0")
        ui.observe(state="current", alerts=1, expanded_alerts=0)
        published = next(
            row
            for row in ui.rows()
            if row.get("state") == "confirming" and row["position"]["tree"] == version
        )
        folded = (alert["ns"] - published["ns"]) / 1e6
        require(0 <= folded <= 2000, "folded failure lag")
        ui.keys("!")
        ui.frame("selected", "failed check", "Path:", PATH, "Attempt ID:")
        selected = ui.observe(state="current", detail=PATH, controls=True)
        require(selected["attempt"], "failure without attempt")
        ui.click(selected["params"])
        ui.frame(
            "values",
            "Parameters of " + PATH,
            "REGION",
            "south",
            "MASKED",
            "<redacted>",
            "/forecast · user",
        )
        ui.click(selected["toggle"])
        ui.frame("paused", "Monitor paused", "stale")
        paused = ui.observe(state="paused", controls=False, files=False)
        peer.slots(2)
        ui.keys("C-s")
        ui.frame("refused", "unavailable or stale")
        version = peer.write(lambda flow: flow.add_parameter("ZONE", "east"))
        ui.keys("r")
        ui.frame("manual", f"v{version}.0", "Monitor paused", "ZONE", "east")
        manual = ui.observe(state="paused", controls=False, index=paused["index"] + 1)
        peer.slots(2)
        ui.click(manual["toggle"])
        ui.frame("resumed", "Monitor current", "ZONE", "east")
        ui.observe(state="current", controls=True)
        ui.click(manual["info"])
        ui.frame("detail", "failed check")
        ui.keys("s")
        ui.observe(scope=PATH, state="current", nodes=1)
        ui.frame("subtree", "1 nodes", "failed check")
        late = peer.gate(
            lambda req, reply, reader: reader.selection.scope_path == "/forecast"
        )
        ui.keys("b")
        late.entered()
        ui.observe(scope="/forecast", state="receiving")
        ui.keys("b")
        ui.observe(scope="/", state="current", nodes=5)
        late.release.set()
        require(late.done.wait(3), "scope response hung")
        ui.frame("parent", "5 nodes", "Alerts 1")
        search(ui, "hidden", "search")
        ui.frame("found", "failed check", PATH)
        version = peer.write(replacement)
        changed = ui.frame(
            "replaced",
            "replacement",
            PATH,
            f"v{version}.0",
            "Attempt ID: none",
            absent=("failed check", selected["attempt"], "Alerts 1"),
        )
        row = ui.observe(state="current", detail=PATH, attempt=None, alerts=0)
        published = next(
            s
            for s in ui.rows()
            if s.get("state") == "confirming"
            and s["monitor_id"] == row["monitor_id"]
            and s["position"] == row["position"]
        )
        lag = (changed["ns"] - published["ns"]) / 1e6
        require(0 <= lag <= 2000 and row["scope"] == "/", "late page or row lag")
        version = peer.write(lambda flow: flow.delete_child("hidden"))
        ui.frame("removed", "4 nodes", f"v{version}.0", absent=(PATH, "replacement"))
        row = ui.observe(state="current", matches=0, nodes=4)
        require(
            PATH not in (row["selected"], row["detail"]), "deleted selection retained"
        )

        def restore(flow):
            task = flow.add_task("hidden")
            task.increment_try_no()
            task.abort("retained failure")

        peer.write(restore)
        ui.frame("restored", "Alerts 1", PATH)
        ui.keys("!")
        ui.frame("before-rotation", "retained failure")
        row = ui.observe(state="current", selected=PATH, detail=PATH, controls=True)
        ui.click(row["params"])
        ui.frame("before-revoke", "Parameters of " + PATH, "REGION")
        rotation = peer.gate(lambda req, reply, r: req.monitor_id == row["monitor_id"])
        version = peer.write(
            lambda flow: flow.add_parameter("NEW_VALUE", "after-rotation")
        )
        rotation.entered()
        peer.authorize("b", "new")
        rotation.release.set()
        ui.frame(
            "denied",
            "Monitor denied",
            "permission_denied",
            absent=(PATH, "REGION", "Alerts 1", "after-rotation"),
        )
        ui.observe(
            state="denied",
            controls=False,
            files=False,
            selected=None,
            detail=None,
            alerts=0,
            matches=0,
            input=False,
            parameters=0,
            cached_rows=0,
            nodes=0,
        )
        peer.slots(2)
        ui.keys("C-s")
        (peer.directory / "a").write_text(peer.keys["new"] + "\n")
        ui.keys("r")
        ui.frame("recovered", "Monitor current", "Alerts 1", f"v{version}.0")
        recovered = ui.observe(state="current", nodes=5)
        require(
            recovered["monitor_id"] != row["monitor_id"], "old identity survived denial"
        )

        def exhaust_rebuilds():
            peer.invalidate_owner = peer.service.readers[recovered["monitor_id"]].owner
            peer.invalidations = 3

        peer.on_loop(exhaust_rebuilds)
        ui.frame("failed", "Monitor failed", "stale", "history_lost")
        ui.observe(state="failed", stale=True, controls=False, files=False)
        ui.keys("r")
        ui.frame("retry", "Monitor current", "Alerts 1")
        ui.observe(state="current", nodes=5)
        for reader, identity in zip(healthy, identities, strict=True):
            state = current(reader, version)
            require(
                state["monitor_id"] == identity and not state["rebuilds"],
                "healthy reader reset",
            )
            for saved in reader.events:
                if saved["event"] == "saved":
                    peer.verify(reader.directory, saved)
    peer.slots()
    return dict(
        first_ms=first,
        folded_ms=folded,
        selected_ms=lag,
        cancel_ms=cancel_ms,
        frames=len(ui.rows("frames")),
        installs=saved_views(peer, ui),
        healthy=sum(s["event"] == "saved" for r in healthy for s in r.events),
    )
