"""Loopback-only fault fixture. Every state change runs on the service loop."""

import asyncio
from concurrent.futures import Future
from contextlib import asynccontextmanager
from hashlib import sha256
import json
import os
import secrets
import threading

import grpc
import httpx
from takler.core import Bunch, Task
from takler.core.bunch import ServerState, HaltCause
from takler.protocol import monitor_v1 as wire
from takler.schema.definition import DefinitionModel
from takler.serialization import builtin_registry, NodeRegistration
from takler.serialization.registry import using_registry
from takler.server.auth import AuthGate, AuthInterceptor, CredentialStore
from takler.server.connect_config import AuthMode
from takler.server.full_snapshot import _service_context, _ancestor_context
from takler.server.grpc_transport import GrpcTransport
from takler.server.http_transport import HttpTransport
from takler.server.protocol.query_adapter import query_to_pb2
from takler.server.protocol.takler_pb2_grpc import TaklerQueryStub
from takler.server.scheduler import Scheduler

from ..harness.monitoring.live_terminal import Terminal
from ..harness.monitoring.process import reader_environment
from ..harness.runtime import require, wait_for
from ..replay.clock import monotonic_ns
from .product import Reader
from .reference import line, project

PATH = "/forecast/hidden"


class Extension(Task):
    def __init__(self, name, command):
        super().__init__(name)
        self.command = command
        self.count = 17


class Definition(DefinitionModel):
    command: str


class Runtime(DefinitionModel):
    count: int


def registry_for(kind):
    registry = builtin_registry()
    if kind != "none":
        registry.register(
            NodeRegistration(
                type_id="example.fixture",
                python_type=Extension,
                kind="task",
                definition_schema=Definition,
                export_definition=lambda n: {"command": n.command},
                construct=lambda name, d: Extension(name, d.command),
                runtime_schema=Runtime,
                export_runtime=lambda n: {"count": n.count},
                restore_runtime=lambda n, d: setattr(n, "count", d.count),
                query=(lambda n: {"count": n.count, "job_password": n.command})
                if kind == "public"
                else None,
                monitor_fields=frozenset({"count"})
                if kind == "public"
                else frozenset(),
            )
        )
    return registry


class Barrier:
    """Stop one ready page before the transport rechecks its authorization."""

    def __init__(self, condition):
        self.condition = condition
        self.waiting = threading.Event()
        self.release = threading.Event()
        self.done = threading.Event()

    async def hold(self, request, reply, reader):
        if self.waiting.is_set() or not self.condition(request, reply, reader):
            return
        self.monitor = request.monitor_id
        self.start = monotonic_ns()
        self.waiting.set()
        self.cancelled = False
        try:
            async with asyncio.timeout(13):
                while not self.release.is_set():
                    await asyncio.sleep(0.005)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        finally:
            self.end = monotonic_ns()
            self.done.set()

    def entered(self):
        require(self.waiting.wait(8), "no page at fault boundary")


class Peer:
    def __init__(self, directory, plugin, wide, secrets_by_identity, recovery):
        self.directory = directory
        self.directory.mkdir(mode=0o700)
        self.plugin = plugin
        self.loop = asyncio.get_running_loop()
        self.keys = secrets_by_identity or {
            k: secrets.token_hex(24) for k in ("a", "b", "new", "bad")
        }
        self.canary = secrets.token_hex(24)
        self.store = directory / "operators"
        self.secrets = [self.canary, *self.keys.values()]
        self.authorize("a", "b")
        for k, value in self.keys.items():
            (directory / k).write_text(value + "\n")
        bunch = Bunch()
        self.flow = flow = bunch.add_flow("forecast")
        flow.add_parameter("REGION", "south")
        flow.add_parameter("MASKED", self.canary)
        flow.add_task("first").add_meter("progress", 0, 1000)
        task = flow.add_task("hidden")
        task.add_meter("progress", 0, 1000)
        task.job_password = self.canary
        if wide:
            flow.add_task("block").add_parameter("WIDE", "x" * 270000)
        if plugin in ("public", "private"):
            flow.add_task(Extension("optional", self.canary))
        if recovery:
            flow.begin()
            bunch.server_state = ServerState.from_causes([HaltCause.recovery])
        self.scheduler = Scheduler(bunch, query_redacted_parameters=("MASKED",))
        self.service = m = self.scheduler.query_service.monitors
        self.barrier = None
        self.audit = []
        self.pins = {}
        self.history = []
        self.ports = {}
        self.invalidations = 0
        self.invalidate_owner = None
        real_open, real_poll, real_page = m.open, m.poll, m.page

        def pin(header):
            if isinstance(header, wire.Batch):
                r = m.readers[header.monitor_id]
                key = header.monitor_id, header.target.tree, header.target.observation
                if key not in self.pins:
                    self.pins[key] = (
                        r.current.version,
                        r.current.evidence,
                        r.selection.scope_path,
                    )
                self.history.append(
                    dict(
                        ns=monotonic_ns(),
                        op="open" if header.source is None else "poll",
                        monitor_id=key[0],
                        position=list(key[1:]),
                        scope=r.selection.scope_path,
                    )
                )
                self.secrets.extend([header.cursor, header.monitor_id, header.batch_id])
            return header

        def poll(request):
            if self.invalidations and (
                self.invalidate_owner is None
                or m.query._owner() == self.invalidate_owner
            ):
                self.invalidations -= 1
                m.discard(request.monitor_id, "history_lost")
            return pin(real_poll(request))

        async def page(request):
            reply = await real_page(request)
            if self.barrier and isinstance(reply, wire.Data):
                await self.barrier.hold(request, reply, m.readers[request.monitor_id])
            return reply

        m.open = lambda request: pin(real_open(request))
        m.poll = poll
        m.page = page

    def authorize(self, *keys):
        next_keys = self.store.with_suffix(".next")
        next_keys.write_text("".join(self.keys[k] + "\n" for k in keys))
        next_keys.replace(self.store)

    def record(self, item):
        self.audit.append(item.to_json_line())

    def on_loop(self, action):
        result = Future()

        def apply():
            try:
                result.set_result(action())
            except Exception as exc:
                result.set_exception(exc)

        self.loop.call_soon_threadsafe(apply)
        return result.result(timeout=6)

    def write(self, action):
        def update():
            self.scheduler._begin_write()
            try:
                action(self.flow)
            finally:
                self.scheduler._end_write()
            self.scheduler.version_store.flush()
            return self.scheduler.query_changes.revision

        return self.on_loop(update)

    def gate(self, condition=lambda req, reply, reader: True):
        self.barrier = Barrier(condition)
        return self.barrier

    def reader(self, label, language, transport, key="a", port=None, scope="/"):
        options = dict(scope=scope)
        if language == "go":
            options["go"] = os.environ["SCENARIO_GO_MONITOR"]
        return (Terminal if language == "tui" else Reader)(
            self.directory / label,
            port or self.ports[transport],
            transport,
            reader_environment(self.directory / key),
            **options,
        )

    def slots(self, count=0):
        m = self.service

        def ready():
            return self.on_loop(
                lambda: (
                    len(m.readers) == len(m.requests) == count
                    and (
                        count
                        or (
                            not m.builders.jobs
                            and not m.budget.retained
                            and m.builders.pool is None
                            and m._timer is None
                            and m.store.on_publish is None
                        )
                    )
                )
            )

        wait_for("reader and pin reclamation", ready, timeout=5, interval=0.02)
        return monotonic_ns()

    def verify(self, directory, event):
        pos = event["position"]
        key = (event["monitor_id"], pos["tree"], pos["observation"])
        version, facts, scope = self.pins[key]
        require(
            version.state_version == key[1]
            and event["session_id"] == self.service.query.session_id,
            "not the pinned instance",
        )
        context = _service_context(version)
        guard = "recovery_halt" if context["status"] == "halted" else None
        if scope != "/":
            guard = "not_begun"
        data = [line(["context", _ancestor_context(version, scope), context, guard])]
        for row in version.iter_nodes():
            if (
                scope != "/"
                and row.path != scope
                and not row.path.startswith(scope + "/")
            ):
                continue
            extension = {"count": 17} if row.path == "/forecast/optional" else None
            data.append(project(version, row, facts.get(row), extension=extension))
        expected = b"".join(data)
        installed = (directory / f"installed-{event['index']:06d}.ndjson").read_bytes()
        require(
            expected == installed and event["nodes"] == len(data) - 1,
            "different authorized content",
        )
        require(
            all(token.encode() not in installed for token in self.secrets),
            "private value in installation",
        )
        (directory / f"expected-{event['index']:06d}.ndjson").write_bytes(expected)
        return sha256(expected).hexdigest()

    def call(self, kind, request, key="a"):
        headers = {"takler-user": "fixture", "takler-secret": self.keys[key]}
        endpoint = f"127.0.0.1:{self.ports[kind]}"
        if kind == "grpc":
            with grpc.insecure_channel(endpoint) as channel:
                try:
                    data = (
                        TaklerQueryStub(channel)
                        .Monitor(
                            query_to_pb2(wire.encode(request)),
                            metadata=tuple(headers.items()),
                            timeout=4,
                        )
                        .json
                    )
                except grpc.RpcError as exc:
                    require(
                        exc.code()
                        in (
                            grpc.StatusCode.UNAUTHENTICATED,
                            grpc.StatusCode.PERMISSION_DENIED,
                        ),
                        "gRPC failure",
                    )
                    require(
                        not any(t in exc.details() for t in self.secrets),
                        "secret in error",
                    )
                    return "denied"
        else:
            response = httpx.post(
                "http://" + endpoint + "/v1/query/monitor",
                content=wire.encode(request),
                headers={"content-type": "application/json", **headers},
                timeout=4,
                trust_env=False,
            )
            if response.status_code in (401, 403):
                require(
                    not any(t in response.text for t in self.secrets), "secret in error"
                )
                return "denied"
            response.raise_for_status()
            data = response.content
        return wire.decode(data, request=False)

    def finish(self):
        audit = "\n".join(self.audit)
        require(
            audit and not any(v in audit for v in self.secrets), "empty or unsafe audit"
        )
        (self.directory / "audit.jsonl").write_text(audit + "\n")
        (self.directory / "pins.json").write_text(json.dumps(self.history))
        for path in self.directory.rglob("*"):
            if path.suffix in (".json", ".jsonl"):
                raw = path.read_bytes()
                require(
                    not any(
                        t.encode() in raw for t in [self.canary, *self.keys.values()]
                    ),
                    "credential in private telemetry",
                )
            if path.suffix in (".txt", ".log", ".ndjson"):
                raw = path.read_bytes()
                require(
                    not any(t.encode() in raw for t in self.secrets),
                    "non-public output",
                )


@asynccontextmanager
async def endpoint(directory, plugin="none", *, wide=False, keys=None, recovery=False):
    with using_registry(registry_for(plugin)):
        peer = Peer(directory, plugin, wide, keys, recovery)
        gate = AuthGate(
            auth_mode=AuthMode.ENABLED,
            credential_store=CredentialStore(secret_file=peer.store),
            audit_logger=peer,
        )
        options = dict(
            scheduler=peer.scheduler, host="127.0.0.1", port=0, audit_logger=peer
        )
        rpc = GrpcTransport(**options, interceptors=[AuthInterceptor(gate=gate)])
        web = HttpTransport(**options, gate=gate)
        await rpc.start()
        await web.start()
        listener = asyncio.create_task(web.run())
        peer.ports.update(
            grpc=rpc.port, http=web._server.servers[0].sockets[0].getsockname()[1]
        )
        try:
            yield peer
        finally:
            if peer.barrier:
                peer.barrier.release.set()
            peer.scheduler.query_service.close()
            await web.stop()
            await listener
            await rpc.stop()
            for k in peer.keys:
                (peer.directory / k).unlink(missing_ok=True)
            peer.store.unlink(missing_ok=True)
        peer.finish()
