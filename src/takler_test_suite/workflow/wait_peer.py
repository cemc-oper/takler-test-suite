"""Manual native scheduling boundaries served through authenticated loopback."""

import asyncio
from contextlib import asynccontextmanager
import secrets
from threading import Event

from takler.client import TaklerServiceClient
from takler.client.results import wait_for_result
from takler.server.auth import AuthGate, AuthInterceptor, CredentialStore
from takler.server.connect_config import AuthMode
from takler.server.grpc_transport import GrpcTransport
from takler.server.http_transport import HttpTransport
from takler.server.scheduler import Scheduler

from ..harness.runtime import require
from .wait_records import target


async def until(check):
    async with asyncio.timeout(10):
        while not check():
            await asyncio.sleep(0.01)


class Peer:
    """All writes run on the owning event loop. Readers have no scheduling hooks."""

    def __init__(self, root, kind, bunch, records):
        root.mkdir(mode=0o700)
        self.root = root
        self.kind = kind
        self.server = Scheduler(bunch)
        self.records = records
        self.store = root / "store"
        self.credential = root / "key"
        self.listener = self.transport = self.reader = None

    async def start(self):
        self.store.write_text(secrets.token_hex(24) + "\n")
        self.credential.write_bytes(self.store.read_bytes())
        gate = AuthGate(
            auth_mode=AuthMode.ENABLED,
            credential_store=CredentialStore(secret_file=self.store),
        )
        options = dict(host="127.0.0.1", port=0, scheduler=self.server)
        if self.kind == "grpc":
            self.transport = GrpcTransport(
                **options, interceptors=[AuthInterceptor(gate=gate)]
            )
            await self.transport.start()
            port = self.transport.port
        else:
            self.transport = HttpTransport(**options, gate=gate)
            await self.transport.start()
            self.listener = asyncio.create_task(self.transport.run())
            port = self.transport._server.servers[0].sockets[0].getsockname()[1]
        self.client = TaklerServiceClient(
            host="127.0.0.1",
            port=port,
            transport_name=self.kind,
            secret_file=str(self.credential),
            single_timeout=3,
            retry_window=0,
        )
        self.reader = self.client.open_monitor(interval=0.08, max_rebuilds=0)

    async def disconnect(self):
        if self.reader:
            await asyncio.to_thread(self.reader.close)
            self.reader = None
        if self.transport:
            await self.transport.stop()
            if self.listener:
                await self.listener
            self.transport = self.listener = None

    def visit(self, flow, capacity=None):
        self.server._begin_write()
        try:
            list(self.server.core_backend.tree.steps(flow, 32, capacity))
        finally:
            self.server._end_write()

    async def view(self):
        self.server.version_store.flush()
        monitor = self.server.query_service.monitors
        monitor.finish()
        view = await asyncio.to_thread(self.reader.refresh, 8)
        version = self.server.version_store.pin()
        require(
            view.position.tree == version.state_version
            and view.position.observation == monitor.observations.sequence,
            "Control and reader looked at different versions",
        )
        for path in view.ordered_paths:
            node = view.get(path)
            source = monitor.observations.current.get(version.node(path))
            actual = node.last_check
            require(
                (source.record() if source else None)
                == (
                    [actual.reason, actual.tree, actual.checked_at, actual.completion]
                    if actual
                    else None
                ),
                "Reader invented a scheduling fact or sampling time",
            )
        return view

    async def observe(self, key, view, path, status="timeout", **expect):
        result = await asyncio.to_thread(
            self.records.observe, key, self.client, target(view, path), status, **expect
        )
        require(
            result.last.position == view.position, "Observation changed a held version"
        )
        return result

    async def start_wait(self, view, path):
        ready = Event()
        pending = asyncio.create_task(
            asyncio.to_thread(
                wait_for_result,
                self.client,
                target(view, path),
                timeout=8,
                interval=0.05,
                on_progress=lambda sample: ready.set(),
            )
        )
        await until(lambda: ready.is_set() or pending.done())
        require(
            ready.is_set() and not pending.done(), "No active observer before fault"
        )
        return pending


@asynccontextmanager
async def endpoint(records, kind, name, bunch):
    peer = Peer(records.root / name, kind, bunch, records)
    try:
        await peer.start()
        yield peer
    finally:
        try:
            await peer.disconnect()
        finally:
            peer.server.query_service.close()
            require(
                not peer.server.query_service.monitors.readers,
                "Reader survived endpoint shutdown",
            )
