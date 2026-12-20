"""Use the original CAP-007 readers, workload and comparison in separate processes."""

import asyncio

from takler.core import Bunch
from takler.server.scheduler import Scheduler

from ..full_monitor.matrix import Observation, prerequisites, scheduling, validate
from ..harness.monitoring.evidence import require
from ..replay.clock import monotonic_ns
from ..schedule.plan import fingerprint
from .plan import cells, workload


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
    evidence.write_json("matrix.json", cell)
    evidence.write_json("plan.json", plan)
    observer = ObservationWithSave(evidence, cell, plan)
    async with observer.owned():
        stats = await scheduling(observer)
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
    task = flow.add_task("t")
    flow.begin()
    assert task.run()
    scheduler = Scheduler(bunch)
    try:
        saves = Saves(scheduler, evidence.directory, 0)
        zero = monotonic_ns()
        saves.arm(zero)
        result = await saves.task
        task.init("fixture")
        end = monotonic_ns()
        await saves.final()
        stats = check_writes(evidence.directory, 0, zero, end)
        require(stats["end"] == result["end"], "different caller timings")
        return dict(configuration="small", saves=2, version=stats["version"])
    finally:
        scheduler.query_service.close()
