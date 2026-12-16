"""Public QueryDocument reads, isolated from the service's private fixture channel."""

import grpc
from takler.client.full_snapshot import FullSnapshotComplete
from takler.client.query_client import QueryClient
from takler.exceptions import QueryResponseError, ServerResponseError
from takler.protocol.query_v1 import decode_query_document
from takler.server.protocol import takler_pb2 as pb
from takler.server.protocol.takler_pb2_grpc import TaklerQueryStub

from takler_test_suite.harness.capacity_query import ROUTES
from takler_test_suite.harness.monitoring.windows import RpcTrace

from .clock import monotonic_ns


class Reader:
    def __init__(self, port):
        self.trace = RpcTrace(clock_ns=monotonic_ns)
        self.channel = grpc.intercept_channel(
            grpc.insecure_channel(
                f"127.0.0.1:{port}",
                options=(("grpc.enable_retries", 0), ("grpc.enable_http_proxy", 0)),
            ),
            self.trace,
        )
        self.stub = TaklerQueryStub(self.channel)
        self.client = QueryClient(self)

    def query(self, document, decode=None):
        rpc = getattr(self.stub, ROUTES[document.kind])
        reply = rpc(
            pb.QueryDocumentPayload(json=document.model_dump_json().encode()),
            timeout=20,
        )
        return (decode or decode_query_document)(reply.json)

    query_summary = query

    def full(self, paths):
        selected = {}
        count = 0
        for node in self.client.iter_full_snapshot(
            field_groups=["summary", "runtime", "parameters"]
        ):
            if isinstance(node, FullSnapshotComplete):
                if node.total_nodes != count:
                    raise ValueError("Incomplete public snapshot")
                return dict(
                    nodes=count,
                    version=node.state_version,
                    sha256=node.sha256,
                    selected=selected,
                )
            count += 1
            if node["path"] in paths:
                groups = node["groups"]
                runtime = groups["runtime"]
                selected[node["path"]] = dict(
                    status=node["summary"]["status"],
                    attempt=runtime["attempt_id"],
                    tries=runtime["try_no"],
                    events={e["name"]: e["value"] for e in runtime["events"]},
                    meters={m["name"]: m["value"] for m in runtime["meters"]},
                    parameters={
                        p["name"]: p["value"] for p in groups["parameters"]["user"]
                    },
                )
        raise ValueError("Missing public snapshot completion")


def observe(ready):
    reader = Reader(ready["port"])
    try:
        return reader.full(set(ready["paths"]) | {ready["idle"]})
    finally:
        reader.channel.close()


class Workload:
    """Each concurrent incremental reader owns its cursor and trace."""

    def __init__(self, ready):
        self.ready = ready
        self.cursors = {}
        self.points = {}
        self.warmup = []

    def prepare(self, steps, phases, attempts):
        for index in sorted({op.index % 8 for op in steps if op.kind == "query"}):
            reader = Reader(self.ready["port"])
            self.points[index] = reader
            view = reader.client.read_snapshot(
                scope_path=self.ready["paths"][0], depth=0
            )
            self.warmup.append(
                dict(point=index, version=view.revision, **reader.trace.evidence())
            )
        for index in sorted({op.index for op in steps if op.kind == "sync"}):
            reader = Reader(self.ready["port"])
            self.cursors[index] = reader
            view = reader.client.read_snapshot(scope_path="/")
            if len(view.nodes) != self.ready["nodes"] + 1:
                raise ValueError("Initial summary size mismatch")
            for actor, (path, phase) in enumerate(
                zip(self.ready["paths"], phases, strict=True)
            ):
                node = view.get(path)
                if (
                    node is None
                    or node.status != ("queued" if phase == "new" else phase)
                    or node.attempt_id != attempts.get(actor)
                ):
                    raise ValueError(f"Initial public state mismatch at actor {actor}")
            self.warmup.append(
                dict(cursor=index, version=view.revision, **reader.trace.evidence())
            )

    def read(self, op):
        if op.kind == "sync":
            reader = self.cursors[op.index]
        elif op.kind == "query":
            reader = self.points[op.index % 8]
        else:
            reader = Reader(self.ready["port"])
        reader.trace.calls = []
        info = {}
        try:
            if op.kind == "query":
                path = self.ready["paths"][0]
                view = reader.client.current
                try:
                    detail = reader.client.read_detail(view, path, ["runtime"])
                except QueryResponseError as error:
                    if error.code not in {"snapshot_expired", "stale_identity"}:
                        raise
                    info["reset"] = error.code
                    view = reader.client.read_snapshot(scope_path=path, depth=0)
                    detail = reader.client.read_detail(view, path, ["runtime"])
                meters = detail.groups.runtime.meters
                if meters != [{"name": "progress", "value": 0}]:
                    raise ValueError("Wrong live meter value")
                return dict(
                    flag=0,
                    path=path,
                    meter=0,
                    as_of=detail.as_of,
                    **info,
                    **reader.trace.evidence(),
                )
            if op.kind == "news":
                view = reader.client.read_snapshot(scope_path="/", depth=0)
                info = dict(version=view.revision, nodes=len(view.nodes))
            elif op.kind == "sync":
                previous = reader.client.current
                try:
                    view = reader.client.read_since(previous)
                except QueryResponseError as error:
                    if error.code not in {
                        "snapshot_expired",
                        "reset_required",
                        "stale_identity",
                    }:
                        raise
                    info["reset"] = error.code
                    view = reader.client.read_snapshot(scope_path="/")
                if view.revision < previous.revision or view.is_stale("/"):
                    raise ValueError("Invalid incremental view")
                info.update(
                    version=view.revision,
                    previous=previous.revision,
                    invalidated_scopes=len(view.stale_scopes),
                    cursor=op.index,
                    nodes=len(view.nodes),
                )
            elif op.kind == "sync_full":
                info = reader.full(set())
            else:
                raise ValueError(op.kind)
            expected = 1 if op.kind == "news" else self.ready["nodes"] + 1
            if info["nodes"] != expected or info["version"] is None:
                raise ValueError("Invalid view size or revision")
            return dict(flag=0, **info, **reader.trace.evidence())
        except (
            QueryResponseError,
            ServerResponseError,
            ValueError,
            grpc.RpcError,
        ) as error:
            code = (
                error.code().name
                if isinstance(error, grpc.RpcError)
                else getattr(error, "code", type(error).__name__)
            )
            if isinstance(error, grpc.RpcError):
                outcome = (
                    "timeout"
                    if error.code() == grpc.StatusCode.DEADLINE_EXCEEDED
                    else "unknown"
                )
            elif isinstance(error, QueryResponseError):
                outcome = "rejected"
            else:
                outcome = "invalid_reply"
            return dict(flag=1, error=code, outcome=outcome, **reader.trace.evidence())
        finally:
            if op.kind not in ("sync", "query"):
                reader.channel.close()

    def close(self):
        for reader in (*self.cursors.values(), *self.points.values()):
            reader.channel.close()
