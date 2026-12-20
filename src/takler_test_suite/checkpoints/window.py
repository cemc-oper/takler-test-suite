"""Use the original CAP-007 readers, workload and comparison in separate processes."""

import asyncio
import os

from takler.core import Bunch
from takler.server.scheduler import Scheduler

from ..full_monitor.matrix import Observation, prerequisites, scheduling, validate
from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns
from ..schedule.plan import fingerprint
from .plan import cells, workload
from . import exposure, readback


class ObservationWithSave(Observation):
    session_options = dict(
        Observation.session_options, peer="takler_test_suite.checkpoints.peer"
    )

    def start(self, zero):
        super().start(zero)
        self.jobs.append(asyncio.create_task(self.arm(zero)))

    async def arm(self, zero):
        result = await self.request("arm", zero=zero)
        require(result["armed"] == self.cell["offset"], "checkpoint was not armed")

    async def finish(self):
        await super().finish()
        # Both reader drain and the online measurements are now complete.
        self.log["final"] = await self.request("final")


async def run(evidence, name):
    cell, plan = cells()[name], workload()
    prerequisites(cell)
    if policy := os.environ.get("SCENARIO_CHECKPOINT_VALIDATION"):
        require(policy in ("python", "reuse"), "unknown implementation")
        evidence.write_json("validation.json", dict(policy=policy))
    evidence.write_json("matrix.json", cell)
    evidence.write_json("plan.json", plan)
    observer = ObservationWithSave(evidence, cell, plan)
    async with observer.owned():
        stats = await scheduling(observer)
    await asyncio.to_thread(readback.run, evidence.directory)
    await asyncio.to_thread(exposure.summary, evidence.directory)
    return dict(
        configuration=name,
        plan=fingerprint(plan),
        **stats,
        **validate(evidence.directory),
    )


async def small(evidence):
    from .peer import Saves
    from .audit import check_writes

    bunch = Bunch()
    flow = bunch.add_flow("f")
    flow.add_limit("shared", 1)
    task = flow.add_task("t")
    task.add_in_limit("shared", "/f")
    task.add_event("ready")
    task.add_meter("progress", 0, 100)
    task.add_parameter("marker", "initial")
    flow.begin()
    assert task.run()
    scheduler = Scheduler(bunch)
    try:
        saves = Saves(scheduler, evidence.directory, 0, ["/f/t"])

        def update(value):
            scheduler._begin_write()
            try:
                if value == 3:
                    task.init("fixture")
                task.set_meter("progress", value)
                task.set_event("ready", value == 2)
                task.find_user_parameter("marker").value = str(value)
            finally:
                scheduler._end_write()

        update(1)
        update(2)
        zero = monotonic_ns()
        saves.arm(zero)
        result = await saves.task
        update(3)
        end = monotonic_ns()
        await saves.final()
        stats = check_writes(evidence.directory, 0, zero, end)
        require(stats["end"] == result["end"], "different caller timings")
        await asyncio.to_thread(
            readback.run, evidence.directory, exercise_fallback=True
        )
        verified = readback.audit(evidence.directory, exercise_fallback=True)
        return dict(
            configuration="small",
            saves=2,
            version=stats["version"],
            readbacks=len(verified),
        )
    finally:
        scheduler.query_service.close()
