"""Check v1 again on the service under test, independently of its pytest fixtures."""

import asyncio

from takler.core import Bunch, Flow
from takler.protocol.query_v1 import PageRequest, SinceRequest
from takler.server.full_snapshot import _full_node
from takler.server.scheduler import Scheduler


def test_four_node_summary_watermarks():
    async def exercise():
        root = Bunch()
        flow = root.add_flow(Flow("forecast"))
        node = flow.add_container("branches").add_task("left")
        node.add_event("ready")
        node.add_meter("step", 0, 2000)
        scheduler = Scheduler(root)
        service = scheduler.query_service
        try:
            page = await service.page(
                PageRequest(
                    kind="page_request", schema_version=1, field_groups=["summary"]
                )
            )
            assert len(page.nodes) == 4

            def since(revision):
                return service.since(
                    SinceRequest(
                        kind="since_request",
                        schema_version=1,
                        session_id=page.session_id,
                        query_id=page.query_id,
                        since_revision=revision,
                        field_groups=["summary"],
                    )
                )

            current = page.base_revision
            for change, expected in (
                (lambda: node.set_event("ready", True), 0),
                (lambda: node.set_meter("step", 80), 0),
                (node.suspend, 1),
                (node.resume, 1),
            ):
                change()
                reply = await since(current)
                assert reply.complete and len(reply.operations) == expected
                assert reply.target_revision == current + 1
                if expected:
                    assert reply.operations[0].node.suspended == node.state.suspended
                current += 1
            fixed = scheduler.version_store.pin_query()
            full = _full_node(fixed, node.node_path, ("summary", "runtime"))["groups"][
                "runtime"
            ]
            assert full["meter_values"] == {"step": 80} and full["event_values"] == {
                "ready": True
            }
            for value in range(81, 1105):
                node.set_meter("step", value)
            edge = await since(current)
            assert edge.target_revision - current == 1024 and edge.operations == []
            node.set_meter("step", 1105)
            assert (await since(current)).reason == "history_expired"
            assert scheduler.version_store.pin_query().state_version == current + 1025
        finally:
            service.close()

    asyncio.run(exercise())
