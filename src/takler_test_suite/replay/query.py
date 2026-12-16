"""Public QueryDocument reads, isolated from the service's private fixture channel."""

import grpc
from takler.exceptions import QueryResponseError, ServerResponseError
from takler.client.full_snapshot import FullSnapshotComplete
from takler.client.query_client import QueryClient
from takler.protocol.query_v1 import decode_query_document
from takler.server.protocol import takler_pb2 as pb
from takler.server.protocol.takler_pb2_grpc import TaklerQueryStub

from takler_test_suite.harness.capacity_query import ROUTES
from takler_test_suite.harness.monitoring.windows import RpcTrace


class Reader:
    def __init__(self, port):
        self.trace = RpcTrace()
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
        self.warmup = []

    def prepare(self, steps):
        for index in sorted({op.index for op in steps if op.kind == "sync"}):
            reader = Reader(self.ready["port"])
            self.cursors[index] = reader
            view = reader.client.read_snapshot(scope_path="/")
            if len(view.nodes) != self.ready["nodes"] + 1:
                raise ValueError("Initial summary size mismatch")
            self.warmup.append(
                dict(cursor=index, version=view.revision, **reader.trace.evidence())
            )

    def read(self, op):
        reader = (
            self.cursors[op.index] if op.kind == "sync" else Reader(self.ready["port"])
        )
        reader.trace.calls = []
        info = {}
        try:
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
            return dict(flag=1, error=code, **reader.trace.evidence())
        finally:
            if op.kind != "sync":
                reader.channel.close()

    def close(self):
        for reader in self.cursors.values():
            reader.channel.close()
