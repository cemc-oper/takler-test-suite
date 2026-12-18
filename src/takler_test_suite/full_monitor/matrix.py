"""Run a frozen CAP-007 cell with unchanged CAP-005/006 traffic generators."""

import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import json
import secrets
import subprocess

from ..harness.monitoring.evidence import require
from ..harness.monitoring.process import reader_environment
from ..harness.monitoring.qualification import CONFIG, monitoring
from ..replay.clock import monotonic_ns, sleep_until
from ..replay.driver import session
from ..replay.environment import sample_resources
from ..replay.probe import monitor as ping_probe
from ..replay.samples import load
from ..replay.window import run_window
from ..schedule.audit import audit
from ..schedule.plan import fingerprint, inputs
from ..schedule.window import play
from .product import Reader
from .view import position

CELLS = tuple(f"M{i:02d}" for i in range(1, 15))
MIDDLE = (20, 40)


def load_cell(name):
    require(name in CELLS, "unregistered monitor configuration")
    cell = next(r for r in monitoring() if r["id"] == name)
    workload = cell["workload"]
    plan = load()[2][workload] if workload == "eps-reads" else inputs(workload)
    require(fingerprint(plan) == CONFIG["plans"][workload], "workload fingerprint")
    return cell, plan


def check_ready(reader, target):
    def covered(row):
        return row.get("state") in ("failed", "denied", "unsupported") or (
            row.get("state") == "current"
            and row.get("index")
            and list(position(row["position"])) == target
        )

    event = reader.wait(covered, timeout=120)
    require(event["state"] == "current", "reader stopped before covering target")
    return event


class Observation:
    session_options = dict(
        startup=240, shutdown=120, peer="takler_test_suite.full_monitor.matrix_peer"
    )

    def __init__(self, evidence, cell, plan):
        self.evidence = evidence
        self.root = evidence.directory
        self.cell = cell
        self.plan = plan
        self.readers = {}
        self.jobs = []
        self.log = dict(processes={}, snapshots={})
        self.keys = [self.root / "operator-A", self.root / "operator-B"]
        self.store = self.root / "monitor-keys"

    @asynccontextmanager
    async def owned(self):
        try:
            for path in self.keys:
                path.write_text(secrets.token_hex(32) + "\n")
                path.chmod(0o600)
            self.store.write_text("".join(path.read_text() for path in self.keys))
            self.store.chmod(0o600)
            yield
        finally:
            for job in self.jobs:
                job.cancel()
            await asyncio.gather(*self.jobs, return_exceptions=True)
            try:
                if self.readers:
                    await self.close()
            finally:
                for path in [self.store, *self.keys]:
                    path.unlink(missing_ok=True)
                self.evidence.write_json("monitor-driver.json", self.log)

    async def request(self, kind, **data):
        return await self.driver.fixtures.request("monitor-" + kind, None, **data)

    async def prepare(self, driver):
        self.driver = driver
        driver.monitor = self
        self.evidence.write_json("ready.json", driver.ready)
        require(
            driver.ready["nodes"] == CONFIG["leaves"] + CONFIG["ancestors"],
            "wrong shape",
        )
        await self.request("begin")
        if self.cell["start"] == "off":
            return
        await self.launch()
        if self.cell["start"] == "steady":
            self.release()
            await asyncio.gather(
                *(asyncio.to_thread(self.preheated, r) for r in self.readers.values())
            )
            self.log["ready"] = monotonic_ns()

    async def launch(self):
        name = "python-1"
        r = Reader(
            self.root / name,
            self.driver.ready["port"],
            self.cell["transport"],
            reader_environment(self.keys[0]),
            capture="1,2" if "burst" in self.plan else "1",
            armed=True,
        )
        self.readers[name] = r
        self.log["processes"][name] = dict(
            pid=r.process.pid, launch=r.launched, owner=0
        )
        await asyncio.to_thread(r.wait, lambda row: row["event"] == "mounted")

    @staticmethod
    def preheated(reader):
        first = reader.state("current", 1, timeout=45)
        reader.wait(
            lambda row: row.get("state") == "current" and row["ns"] > first["ns"],
            timeout=10,
        )

    def release(self):
        self.log["release"] = monotonic_ns()
        for r in self.readers.values():
            (r.directory / "start").touch(exist_ok=False)

    async def before_start(self):
        if self.cell["start"] == "cold":
            self.release()
            # The fixed offset of the first Event is already in the burst plan.
            lead = CONFIG["cold_lead_ms"] * 10**6 - self.plan.get("burst", {}).get(
                "gate_ns", 0
            )
            await sleep_until((self.log["release"] + lead) / 1e9)

    def start(self, zero):
        self.log["zero"] = zero
        if self.plan["seconds"] == 60:
            self.jobs.append(asyncio.create_task(self.middle(zero)))

    async def middle(self, zero):
        for second in MIDDLE:
            await sleep_until(zero / 1e9 + second)
            await self.snapshot(f"t{second}")

    async def snapshot(self, label, target=None):
        entries = list(self.readers.items())

        def record(reader):
            if target:
                check_ready(reader, target)
            row = reader.command("dump", timeout=10)
            require(
                not row["stale"]
                and row["nodes"] == CONFIG["leaves"] + CONFIG["ancestors"] + 1,
                "ineligible snapshot",
            )
            if target:
                require(
                    list(position(row["position"])) == target,
                    "snapshot passed expected version",
                )
            return row

        start = monotonic_ns()
        events = await asyncio.gather(
            *(asyncio.to_thread(record, r) for _, r in entries)
        )
        installed = {
            row["monitor_id"]: list(position(row["position"])) for row in events
        }
        require(len(installed) == len(entries), "shared reader")
        mark = await self.request("ref", label=label, installed=installed)
        self.log["snapshots"][label] = dict(
            begin=start,
            end=monotonic_ns(),
            service=mark,
            readers={name: row for (name, _), row in zip(entries, events, strict=True)},
        )

    async def close(self):
        names = list(self.readers)
        results = await asyncio.gather(
            *(asyncio.to_thread(r.close) for r in self.readers.values()),
            return_exceptions=True,
        )
        self.readers.clear()
        for name, result in zip(names, results, strict=True):
            if isinstance(result, BaseException):
                raise result
            self.log["processes"][name]["close"] = result

    async def finish(self):
        await asyncio.gather(*self.jobs)
        end = await self.request("end")
        self.log["end"] = end
        await self.snapshot("end", end["target"])
        marker = await self.request("next")
        require(marker["target"][0] > end["target"][0], "no subsequent write")
        await self.snapshot("next", marker["target"])
        await self.close()
        result = await self.request("close")
        require(
            result["readers"] == result["retained"] == 0, "unreleased monitor state"
        )
        self.log["closed"] = result


async def scheduling(observer):
    evidence, plan = observer.evidence, observer.plan
    async with session(
        evidence.directory, plan["window"], **observer.session_options
    ) as driver:
        stop = asyncio.Event()
        sampler = asyncio.create_task(
            sample_resources(evidence.directory, driver.ready["pid"], stop)
        )
        try:
            await observer.prepare(driver)
            async with ping_probe(
                evidence.directory, driver.ready["port"], "load" in plan
            ) as ping:
                await play(evidence, driver, plan, True, ping)
            await observer.finish()
        finally:
            stop.set()
            await sampler
    latency = audit(evidence)
    return dict(authorized=latency["n"], latency_ms=latency)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        h = sha256()
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
        return h.hexdigest()


def validate(root):
    trace = read(root / "monitor-service.json")
    report = read(root / "monitor-driver.json")
    refs = read(root / "reference.json")
    observations = {}
    for name in report["processes"]:
        for line in (root / name / "events.jsonl").read_bytes().splitlines():
            row = json.loads(line)
            if row["event"] in ("saved", "dump"):
                observations[(row["monitor_id"], position(row["position"]))] = (
                    root / name / f"installed-{row['index']:06d}.ndjson"
                )
    checked = 0
    for index, ref in enumerate(refs):
        require(
            ref["nodes"] == CONFIG["leaves"] + CONFIG["ancestors"] + 1
            and digest(root / f"reference-{index}.ndjson") == ref["sha256"],
            "bad reference",
        )
    for sample in trace["samples"]:
        ref = refs[sample["ref"]]
        require(ref["target"] == sample["target"], "wrong reference version")
        if sample["monitor_id"]:
            key = sample["monitor_id"], tuple(sample["target"])
            require(
                digest(observations[key]) == ref["sha256"],
                "installation differs from pinned root",
            )
            checked += 1
    ready = read(root / "ready.json")
    cleanup = read(root / "replay-cleanup.json")
    require(
        cleanup["returncode"] == 0
        and not cleanup["forced"]
        and cleanup["port_free"]
        and not subprocess.check_output(
            ["ss", "-H", "-ltn", f"sport = :{ready['http_port']}"], timeout=3
        ),
        "unclean service exit",
    )
    return dict(
        readers=len(report["processes"]),
        compared=checked,
        pins=len(refs),
        published=len(trace["published"]),
        batches=len(trace["batches"]),
    )


async def run(evidence, name):
    cell, plan = load_cell(name)
    evidence.write_json("matrix.json", cell)
    evidence.write_json("plan.json", plan)
    observer = Observation(evidence, cell, plan)
    async with observer.owned():
        if cell["workload"] == "eps-reads":
            result = await run_window(evidence, "eps-reads", plan, observer=observer)
            require(not result["differences"], "EPS service ledger differs")
            stats = dict(channels=result["summary"]["channels"])
        else:
            stats = await scheduling(observer)
    return dict(
        configuration=name,
        plan=fingerprint(plan),
        **stats,
        **validate(evidence.directory),
    )
