"""Observe the first nonempty paint and a persistent selected-row change."""

from asyncio import to_thread

from ..harness.runtime import require, wait_for
from ..harness.monitoring.live_terminal import Terminal
from ..replay.clock import monotonic_ns, sleep_until


class MatrixTerminal(Terminal):
    def wait(self, predicate, *, after=0, timeout=15):
        def poll():
            nonlocal after
            rows = self.rows()
            while after < len(rows):
                row = rows[after]
                after += 1
                if predicate(row):
                    require(row["ok"], "terminal observation failed")
                    return row

        return wait_for("terminal event", poll, timeout=timeout, interval=0.025)

    def command(self, command, timeout=10):
        require(command == "dump", "unexpected terminal command")
        after = len(self.rows())
        (self.directory / command).touch(exist_ok=False)
        return self.wait(lambda r: r["event"] == command, after=after, timeout=timeout)

    async def observe_target(self, log, ready, plan, zero):
        # Choose a path that fits the info pane and changes after the second sample.
        n = len(plan["rows"])
        chosen = min(
            (r for r in plan["rows"] if 48e9 <= r["offset_ns"] <= 53e9),
            key=lambda r: len(ready["paths"][n + r["id"]]),
        )
        path = ready["paths"][n + chosen["id"]]
        label = f"{ready['nodes'] + 1:,} nodes"
        target = zero + chosen["offset_ns"]
        log.update(path=path, actor=chosen["id"], planned=target)
        await to_thread(self.wait, lambda r: r.get("state") == "confirming", timeout=60)
        log["paint"] = await to_thread(self.frame, "paint", label, "f000", timeout=8)

        def select():
            self.keys("/")
            self.frame("search", "Find path in this view")
            self.keys("-l", path)
            self.observe(input=True)
            self.keys("Enter")
            self.observe(selected=path, detail=path, matches=1)
            return self.frame("selected", path, "■■ queued", label)

        log["selected"] = await to_thread(select)
        require(log["selected"]["ns"] < target, "selection was too late")
        await sleep_until((target - 100_000_000) / 1e9)
        log["changed"] = await to_thread(
            self.frame, "changed", path, "■■ complete", "Attempt ID:", label
        )
        log["detail"] = await to_thread(
            self.observe, selected=path, detail=path, node_state="complete"
        )
        log["end"] = monotonic_ns()
