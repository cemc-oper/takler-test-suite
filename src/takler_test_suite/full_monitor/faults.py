"""Exercise real readers against isolated failure windows on both transports."""

import argparse
import asyncio
from hashlib import sha256
import json
import os
from pathlib import Path
import time

from takler.protocol import monitor_v1 as wire

from ..harness.runtime import require
from ..paths import ROOT
from ..replay.clock import monotonic_ns
from .fault_link import Link, drive, verify_retries
from .fault_peer import endpoint
from .fault_terminal import exercise
from .view import SELECT


def opening(name, path="/"):
    selection = wire.Selection(**dict(SELECT, scope_path=path))
    return wire.Open(version=1, op="open", request_id=name, selection=selection)


def replay(peer, transport):
    other = "grpc" if transport == "http" else "http"
    request = opening("cross")
    require(peer.call(transport, request, "bad") == "denied", "unauthorized open")
    head = peer.call(transport, request)
    one = peer.call(
        transport, wire.Page(op="page", cursor=head.cursor, **head.batch_address())
    )
    require(one.next_cursor, "continuation required")
    page = wire.Page(op="page", cursor=one.next_cursor, **head.batch_address())
    require(peer.call(other, page, "bad") == "denied", "unauthorized page")
    require(
        peer.call(other, page, "b").code == "permission_denied",
        "different credential accepted",
    )
    outside = opening("elsewhere", "/forecast")
    wrong = page.model_copy(update={"selection_hash": outside.selection.digest()})
    require(
        peer.call(other, wrong).code == "selection_changed", "cross-scope continuation"
    )
    second = peer.call(other, outside)
    require(
        peer.call(other, opening("excess")).code == "resource_exhausted", "owner limit"
    )
    require(
        peer.call(
            other,
            wire.Page(op="page", cursor=one.next_cursor, **second.batch_address()),
        ).code
        == "conflict",
        "wrong cursor",
    )
    require(peer.call(other, page) == peer.call(transport, page), "different retry")
    for header in (head, second):
        require(
            peer.call(other, wire.Close(op="close", **header.address())).op == "closed",
            "lease stuck",
        )
    return dict(refusals=6)


def plugin(peer, transport, language):
    with peer.reader(language, language, transport) as r:
        if peer.plugin == "private":
            state = r.state("unsupported", timeout=5)
            require(
                state["reason"] == "unsupported_projection"
                and not state["legacy"]
                and not state.get("nodes")
                and not state["index"],
                "private projection accepted",
            )
            return dict(reason=state["reason"])
        row = r.state("current", 1, timeout=5)
        return dict(digest=peer.verify(r.directory, row), nodes=row["nodes"])


def revoke(peer, transport, language, phase):
    gate = peer.gate(
        lambda req, reply, r: (
            (r.current.header.source is None and reply.index == 1)
            if phase == "initial"
            else r.current.header.source is not None
        )
    )
    with peer.reader(language, language, transport) as r:
        if phase == "delta":
            peer.verify(r.directory, r.state("current", 1))
            peer.write(lambda flow: flow.children[0].suspend())
        gate.entered()
        peer.authorize("b", "new")
        gate.release.set()
        denied = r.state("denied", timeout=5)
        now = r.command("status")
        for row in (denied, now):
            require(
                row["state"] == "denied"
                and row["reason"] == "permission_denied"
                and not row["legacy"]
                and row["stale"]
                and not row.get("nodes"),
                "revoked reader exposed data",
            )
        require(
            sum(e["event"] == "saved" for e in r.events) == (phase == "delta"),
            "late page published",
        )
    peer.slots()
    with peer.reader("rotated", language, transport, "new") as r:
        row = r.state("current", 1)
        require(row["monitor_id"] != gate.monitor, "rotated credential kept lease")
        peer.verify(r.directory, row)
    return dict(phase=phase, reason=denied["reason"])


def invalidations(peer, transport, language):
    peer.invalidations = 3
    with peer.reader(language, language, transport) as r:
        failed = r.state("failed", timeout=6)
        for saved in r.events:
            if saved["event"] == "saved":
                peer.verify(r.directory, saved)
        rows = [e for e in r.events if e.get("state") == "rebuilding"]
        require(
            len(rows) == failed["rebuilds"] == 2
            and failed["reason"] == "history_lost"
            and failed["stale"]
            and all(x["stale"] for x in rows),
            "no bounded visible backoff",
        )
        times = [e["ns"] for e in peer.history if e["op"] == "open"]
        gaps = [(end - e["ns"]) / 1e6 for end, e in zip(times[1:], rows, strict=True)]
        require(gaps[0] >= 95 and gaps[1] >= 195, "missing backoff")
    return dict(backoff_ms=gaps, reason=failed["reason"])


def disappearance(peer, transport, language):
    r = peer.reader(language, language, transport)
    try:
        initial = r.state("current", 1)
        peer.verify(r.directory, initial)
        r.process.kill()
        r.process.wait(timeout=3)
        r.thread.join(3)
        require(
            r.done and not any(e["event"] == "closed" for e in r.events),
            "unexpected reader closure",
        )
    finally:
        if r.process.poll() is None:
            r.close()
        r.process.stdin.close()

    def shorten():
        # Leave one second on the dead reader only. Keep the real service timer.
        m = peer.service
        reader = m.readers[initial["monitor_id"]]
        reader.active = m.clock() - wire.IDLE_SECONDS + 1
        m._timer.cancel()
        m._timer = None
        m._schedule()
        return monotonic_ns()

    start = peer.on_loop(shorten)
    reclaimed = peer.slots()
    elapsed = (reclaimed - start) / 1e6
    require(
        950 <= elapsed <= 5000
        and peer.on_loop(lambda: peer.service.retired[initial["monitor_id"]].reason)
        == "expired",
        "silent reader not expired",
    )
    with peer.reader("reuse", language, transport) as again:
        peer.verify(again.directory, again.state("current", 1))
    return dict(expired_ms=elapsed)


PLUGINS = ("none", "unused", "public", "private")
LINKS = ("disconnect", "old_page", "restart", "corrupt", "unknown_version")
CASES = ("initial", "delta", "expiry", "invalidations")


def plan():
    for transport in ("grpc", "http"):
        for name in ("replay", "terminal"):
            yield transport, "multi", name
        for language in ("python", "go"):
            for name in PLUGINS + CASES + (LINKS if transport == "http" else ()):
                yield transport, language, name


async def window(path, transport, language, name):
    kwargs = dict(plugin=name) if name in PLUGINS else dict(wide=True)
    async with endpoint(path, **kwargs) as peer:
        if name in LINKS:
            async with Link(peer, name).run(path / "link.json") as link:
                if name == "restart":
                    async with endpoint(
                        path / "restored", wide=True, keys=peer.keys, recovery=True
                    ) as new:
                        link.replacement = new
                        result = await asyncio.to_thread(drive, peer, link, language)
                        await asyncio.to_thread(new.slots)
                else:
                    result = await asyncio.to_thread(drive, peer, link, language)
            if name == "disconnect":
                verify_retries(link.history)
        elif name in PLUGINS:
            result = await asyncio.to_thread(plugin, peer, transport, language)
        elif name in ("initial", "delta"):
            result = await asyncio.to_thread(revoke, peer, transport, language, name)
        elif name == "expiry":
            result = await asyncio.to_thread(disappearance, peer, transport, language)
        elif name == "invalidations":
            result = await asyncio.to_thread(invalidations, peer, transport, language)
        elif name == "replay":
            result = await asyncio.to_thread(replay, peer, transport)
        else:
            result = await asyncio.to_thread(exercise, peer, transport)
        await asyncio.to_thread(peer.slots)
    return result


def inventory(path):
    return {
        str(p.relative_to(path)): sha256(p.read_bytes()).hexdigest()
        for p in sorted(path.rglob("*"))
        if p.is_file()
    }


async def run(root):
    root = root.resolve()
    require(
        not root.is_relative_to(ROOT), "use a private directory outside the checkout"
    )
    root.mkdir(mode=0o700, parents=True)
    for cell in plan():
        name = "-".join(cell)
        path = root / name
        print(name, flush=True)
        start = time.monotonic()
        checks = await window(path, *cell)
        duration = time.monotonic() - start
        report = dict(name=name, seconds=duration, checks=checks, files=inventory(path))
        (root / (name + ".json")).write_text(json.dumps(report))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", required=True, type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    asyncio.run(run(args.runs_dir))


if __name__ == "__main__":
    main()
