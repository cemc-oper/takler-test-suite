"""Drop a loopback test reply at one of four exact installation boundaries."""

import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import json

import httpx

from ..harness.runtime import require
from ..replay.clock import monotonic_ns

ROUTE = "/v1/query/monitor"
CUTS = ("initial", "before_install", "before_ack", "after_ack")


def verify_retries(rows):
    failures = [i for i, r in enumerate(rows) if r["cut"]]
    require([rows[i]["cut"] for i in failures] == list(CUTS), "missing disconnect")
    for i in failures:
        require(i + 1 < len(rows), "missing retry")
        row, retry = rows[i : i + 2]
        require(
            row["request"] == retry["request"]
            and not retry["cut"]
            and retry["response"]
            and retry["ns"] > row["ns"],
            "different retry or no successful response",
        )
        if row["cut"] == "before_ack":
            require(row["response"] is None, "ack forwarded early")
        else:
            require(row["response"] == retry["response"], "retry changed batch")
        require(
            row["op"] == ("ack" if row["cut"].endswith("ack") else "page"),
            "wrong disconnect stage",
        )
    require(sum(r["op"] == "open" for r in rows) == 1, "disconnected reader restarted")


class Link:
    """One controlled product reader and a fixed, authenticated local fixture."""

    def __init__(self, peer, mode):
        self.peer = peer
        self.mode = mode
        self.history = []
        self.cuts = list(CUTS) if mode == "disconnect" else []
        self.baseline = None
        self.bad = []
        self.installed = 0
        self.tasks = set()

    async def handle(self, reader, writer):
        task = asyncio.current_task()
        self.tasks.add(task)
        try:
            async with asyncio.timeout(10):
                await self.transfer(reader, writer)
        except Exception as exc:
            self.bad.append(type(exc).__name__)
        finally:
            writer.close()
            self.tasks.remove(task)

    async def transfer(self, reader, writer):
        raw = (await reader.readuntil(b"\r\n\r\n")).decode("ascii").split("\r\n")
        require(raw[0] == f"POST {ROUTE} HTTP/1.1", "unexpected test route")
        headers = {
            k.lower(): v.strip()
            for k, v in (line.split(":", 1) for line in raw[1:] if line)
        }
        require(headers["takler-secret"] == self.peer.keys["a"], "invalid fixture key")
        length = int(headers["content-length"])
        require(0 < length < 16384, "invalid fixture request")
        body = await reader.readexactly(length)
        op = json.loads(body)["op"]
        if (
            self.mode == "restart"
            and op == "poll"
            and self.peer is not self.replacement
        ):
            # Change service exactly between the old acknowledgement and the
            # next poll. Do not race an in-flight request to the old listener.
            self.peer.scheduler.query_service.close()
            self.peer = self.replacement
            self.peer.scheduler.travel_bunch()
        cut = self.cuts[0] if self.cuts else None
        if not (
            (op == "page" and cut in CUTS[:2])
            or (op == "ack" and self.installed and cut in CUTS[2:])
        ):
            cut = None
        if cut == "before_install" and not self.installed:
            cut = None
        if cut == "after_ack" and self.installed < 2:
            cut = None
        response = None
        if cut != "before_ack":
            result = await self.client.post(
                f"http://127.0.0.1:{self.peer.ports['http']}{ROUTE}",
                content=body,
                headers={
                    "content-type": "application/json",
                    "takler-user": "fixture",
                    "takler-secret": self.peer.keys["a"],
                },
            )
            result.raise_for_status()
            response = result.content
            if op == "ack" and cut != "after_ack":
                self.installed += 1
            if op == "page" and self.baseline is None:
                self.baseline = response
            if op == "page" and self.installed and self.mode == "old_page":
                response = self.baseline
            if op == "capabilities" and self.mode == "corrupt":
                response = b"{"
            if op == "capabilities" and self.mode == "unknown_version":
                response = json.dumps(dict(result.json(), version=19)).encode()
        self.history.append(
            dict(
                ns=monotonic_ns(),
                op=op,
                cut=cut,
                request=sha256(body).hexdigest(),
                response=sha256(response).hexdigest() if response else None,
            )
        )
        if cut:
            self.cuts.pop(0)
            return
        writer.write(
            f"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nConnection: close\r\nContent-Length: {len(response)}\r\n\r\n".encode()
            + response
        )
        await writer.drain()

    @asynccontextmanager
    async def run(self, path):
        async with httpx.AsyncClient(trust_env=False, timeout=5) as self.client:
            async with await asyncio.start_server(
                self.handle, "127.0.0.1", 0
            ) as server:
                self.port = server.sockets[0].getsockname()[1]
                try:
                    yield self
                finally:
                    server.close()
                    await asyncio.gather(*list(self.tasks))
                    path.write_text(json.dumps(self.history))
            require(not self.bad, "invalid loopback test traffic")


def drive(peer, link, language):
    def verify(reader, index):
        current = reader.state("current", index, timeout=7)
        peer.verify(reader.directory, current)
        return current

    with peer.reader(
        language + "-" + link.mode, language, "http", port=link.port
    ) as reader:
        if link.mode in ("corrupt", "unknown_version"):
            unknown = link.mode == "unknown_version"
            state = reader.state("unsupported" if unknown else "failed", timeout=5)
            require(
                state["reason"]
                == (
                    "unsupported_version"
                    if unknown
                    else "invalid_response"
                    if language == "python"
                    else "invalid_document"
                ),
                "wrong capability error",
            )
            require(
                state["stale"] and not state["legacy"] and not state["index"],
                "invalid capability fallback",
            )
            return dict(reason=state["reason"])
        initial = verify(reader, 1)
        if link.mode == "restart":
            replacement = link.replacement

            stale = reader.state("rebuilding", timeout=5)
            require(
                stale["reason"] == "session_changed" and not stale.get("nodes"),
                "old server view still accessible",
            )
            now = reader.state("current", 2, timeout=5)
            require(
                now["position"] == initial["position"]
                and now["session_id"] != initial["session_id"]
                and now["monitor_id"] != initial["monitor_id"],
                "instance address reused",
            )
            replacement.verify(reader.directory, now)
            require(
                replacement.on_loop(
                    lambda: all(t.try_no == 0 for t in replacement.flow.children)
                ),
                "new attempt while held for recovery",
            )
            return dict(
                reason=stale["reason"], rebuild_ms=(now["ns"] - stale["ns"]) / 1e6
            )
        peer.write(lambda flow: flow.children[0].suspend())
        if link.mode == "old_page":
            state = reader.state("failed", timeout=5)
            require(
                state["stale"]
                and state["index"] == 1
                and not state["legacy"]
                and state["position"] == initial["position"],
                "old response installed",
            )
            return dict(reason=state["reason"])
        verify(reader, 2)
        peer.write(lambda flow: flow.children[0].resume())
        end = verify(reader, 3)
        updates = [r for r in reader.events if r["event"] == "update"]
        failures = [r for r in updates if r["state"] == "disconnected"]
        require(
            [r["reconnects"] for r in failures]
            == sorted(r["reconnects"] for r in failures)
            and {(r["index"], r["reconnects"]) for r in failures}
            == set(enumerate(range(1, 5)))
            and all(r["stale"] for r in failures),
            "missing disconnect or stale transition",
        )
        require(
            [r["index"] for r in updates if r["state"] == "confirming"] == [1, 2, 3]
            and end["monitor_id"] == initial["monitor_id"]
            and not end["rebuilds"],
            "duplicate or lost installation",
        )
        return dict(reconnects=end["reconnects"], installs=end["index"])
