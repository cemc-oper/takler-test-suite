"""Public QueryDocument reads, isolated from the service's private fixture channel."""

import grpc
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
