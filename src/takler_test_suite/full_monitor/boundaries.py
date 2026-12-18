"""Independent edge experiments with actual monitor pages on loopback."""

import asyncio
from contextlib import asynccontextmanager
import json

import grpc
from takler.core import Bunch, Flow
from takler.protocol import monitor_v1 as wire
from takler.protocol.query_v1 import PageRequest, SinceRequest
from takler.server.grpc_transport import GrpcTransport
from takler.server.scheduler import Scheduler

from ..harness.monitoring.evidence import require
from .reader import Reader
from .reference import compare_record, project
from .view import SELECT, parse


class Client(Reader):
    def __init__(self, channel, key):
        super().__init__(channel)
        self.key = key

    def call(self, op, reply, **fields):
        if op == "open":
            fields["request_id"] = self.key
        return super().call(op, reply, **fields)

    async def receive(self, scheduler):
        report = await asyncio.to_thread(self.install, "boundary")
        version = scheduler.version_store.current
        require(
            report["kind"] == "installed"
            and version.state_version == report["target"][0],
            "wrong boundary target",
        )
        require(
            self.view.order == [row.path for row in version.iter_nodes()],
            "wrong boundary order",
        )
        for row in version.iter_nodes():
            compare_record(
                parse(project(version, row, None)),
                parse(self.view.table[row.path].line),
            )
        return report


@asynccontextmanager
async def server(size):
    bunch = Bunch()
    flow = bunch.add_flow(Flow("f"))
    tasks = [flow.add_task(f"t{i}") for i in range(size)]
    tasks[0].add_meter("m", 0, 2049)
    flow.begin()
    scheduler = Scheduler(bunch)
    transport = GrpcTransport(scheduler, host="127.0.0.1", port=0)
    try:
        await transport.start()
        with grpc.insecure_channel(
            f"127.0.0.1:{transport.port}",
            options=(
                ("grpc.enable_retries", 0),
                ("grpc.enable_http_proxy", 0),
            ),
        ) as channel:
            client = Client(channel, "healthy")
            yield scheduler, tasks, channel, client
            await asyncio.to_thread(client.close)
            monitor = scheduler.query_service.monitors
            require(
                not monitor.readers
                and not monitor.budget.retained
                and monitor._timer is None,
                "unreleased reader",
            )
    finally:
        await transport.stop()
        scheduler.query_service.close()


async def history(count, wide):
    async with server(count if wide else 1) as (scheduler, tasks, _, client):
        service = scheduler.query_service
        page = await service.page(
            PageRequest(
                kind="page_request",
                schema_version=1,
                scope_path="/",
                field_groups=["summary"],
            )
        )
        initial = await client.receive(scheduler)
        require(initial["target"][0] == page.base_revision, "legacy start")
        if wide:
            scheduler._begin_write()
            try:
                for task in tasks:
                    task.suspend()
            finally:
                scheduler._end_write()
        else:
            for number in range(1, count + 1):
                tasks[0].set_meter("m", number)
                scheduler.version_store.flush()
        old = scheduler.query_changes.since(page.base_revision)
        since = await service.since(
            SinceRequest(
                kind="since_request",
                schema_version=1,
                session_id=page.session_id,
                query_id=page.query_id,
                scope_path="/",
                field_groups=["summary"],
                since_revision=page.base_revision,
            )
        )
        if wide:
            require(len(old) == 1, "transaction split")
            changes = old[0].changes
            if count == 2049:
                require(
                    len(changes) == 1
                    and changes[0].path == "/"
                    and changes[0].invalidate,
                    "legacy tree hint",
                )
            else:
                require(len(changes) == count, "legacy compacted too soon")
        elif count == 1025:
            require(
                old is None and since.reason == "history_expired",
                "legacy history retained",
            )
        else:
            require(len(old) == count and since.kind == "since", "early legacy expiry")
        delta = await client.receive(scheduler)
        require(
            delta["target"][0] == page.base_revision + (1 if wide else count)
            and delta["proof"]["count"] == 1 + (count if wide else 1),
            "wrong coalescing",
        )
        return dict(
            wide=wide,
            count=count,
            legacy=getattr(since, "reason", since.kind),
            old_changes=sum(len(batch.changes) for batch in old or []),
            updates=delta["proof"]["count"] - 1,
            compared=delta["nodes"],
        )


async def expire(reason):
    async with server(3) as (scheduler, tasks, channel, healthy):
        monitor = scheduler.query_service.monitors
        initial = await healthy.receive(scheduler)
        slow = Client(channel, "stalled")
        header = await asyncio.to_thread(
            slow.call, "open", ("batch",), selection=SELECT
        )
        fields = {
            k: header[k]
            for k in (
                "session_id",
                "monitor_id",
                "selection_hash",
                "batch_id",
                "cursor",
            )
        }
        victim = monitor.readers[header["monitor_id"]]
        transfer = victim.current
        await asyncio.to_thread(slow.call, "page", ("data",), **fields)
        tasks[0].suspend()
        scheduler.version_store.flush()
        require(victim.pending.size and len(victim.pending) == 1, "pending sample")
        if reason == "pending_keys":
            victim.pending.max_keys = 1
        elif reason == "pending_bytes":
            victim.pending.max_bytes = victim.pending.size
        elif reason == "expired":
            # Shorten only this reader's remaining life. The service clock keeps running.
            victim.active = monitor.clock() - wire.IDLE_SECONDS
        else:
            raise ValueError("unknown budget")
        tasks[1].suspend()
        scheduler.version_store.flush()
        failure = await asyncio.to_thread(slow.call, "page", ("error",), **fields)
        require(
            failure["code"] == reason
            and victim.current is None
            and transfer.cancelled.is_set()
            and not victim.pending.size
            and transfer.data is None
            and id(transfer) not in monitor.budget._pins
            and header["monitor_id"] not in monitor.readers,
            "bad expiry or leaked reference",
        )
        changed = await healthy.receive(scheduler)
        require(
            changed["monitor_id"] == initial["monitor_id"]
            and not monitor.budget.retained,
            "healthy stalled",
        )
        rebuilt = Client(channel, "rebuilt")
        fresh = await rebuilt.receive(scheduler)
        require(
            fresh["monitor_id"] != header["monitor_id"]
            and fresh["target"] == changed["target"],
            "failed to rebuild",
        )
        tasks[2].suspend()
        scheduler.version_store.flush()
        left = await healthy.receive(scheduler)
        right = await rebuilt.receive(scheduler)
        require(
            left["target"] == right["target"]
            and left["target"][0] == fresh["target"][0] + 1
            and healthy.view.table == rebuilt.view.table,
            "lost write after rebuild",
        )
        await asyncio.to_thread(rebuilt.close)
        return dict(
            reason=reason,
            released=True,
            rebuilt=True,
            continued=True,
            target=left["target"],
        )


async def exercise():
    return dict(
        history=[
            await history(count, wide)
            for wide, counts in ((False, (1024, 1025)), (True, (2048, 2049)))
            for count in counts
        ],
        limits=[
            await expire(reason)
            for reason in ("pending_keys", "pending_bytes", "expired")
        ],
    )


if __name__ == "__main__":
    print(json.dumps(asyncio.run(exercise())))
