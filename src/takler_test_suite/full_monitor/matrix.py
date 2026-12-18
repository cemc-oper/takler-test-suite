"""Run a frozen CAP-007 cell with unchanged CAP-005/006 traffic generators."""

import asyncio
from contextlib import asynccontextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import secrets
import shutil
import subprocess

from ..harness.monitoring.evidence import require
from ..harness.monitoring.process import reader_environment
from ..harness.monitoring.qualification import CONFIG, monitoring
from ..harness.runtime import EnvironmentBlocked
from ..replay.clock import monotonic_ns, sleep_until
from ..replay.driver import session
from ..replay.environment import sample_resources
from ..replay.probe import monitor as ping_probe
from ..replay.samples import load
from ..replay.window import run_window
from ..schedule.audit import audit
from ..schedule.plan import fingerprint, inputs
from ..schedule.window import play
from .matrix_terminal import MatrixTerminal
from .product import Reader
from .view import position

CELLS = tuple(f"M{i:02d}" for i in range(1, 25))
MIDDLE = (20, 40)


def load_cell(name):
    require(name in CELLS, "unregistered monitor configuration")
    cell = next(r for r in monitoring() if r["id"] == name)
    workload = cell["workload"]
    plan = load()[2][workload] if workload == "eps-reads" else inputs(workload)
    require(fingerprint(plan) == CONFIG["plans"][workload], "workload fingerprint")
    return cell, plan


def prerequisites(cell):
    if cell["go"]:
        value = os.environ.get("SCENARIO_GO_MONITOR")
        if not value or not Path(value).is_file() or not os.access(value, os.X_OK):
            raise EnvironmentBlocked(
                "SCENARIO_GO_MONITOR must select an executable Go monitor probe"
            )
    if cell["tui"] and not shutil.which("tmux"):
        raise EnvironmentBlocked("tmux required for the live Textual monitor")


def matches(row, target, *, exact):
    actual = list(position(row["position"]))
    if exact:
        return actual == target
    return all(a >= b for a, b in zip(actual, target, strict=True))


def check_ready(reader, target, *, exact):
    def covered(row):
        return row.get("state") in ("failed", "denied", "unsupported") or (
            row.get("state") == "current"
            and row.get("index")
            and matches(row, target, exact=exact)
        )

    event = reader.wait(covered, timeout=120 if exact else 15)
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
        transport = self.cell["transport"]
        port = self.driver.ready["http_port" if transport == "http" else "port"]
        capture = "1,2" if "burst" in self.plan else "1"
        for kind in ("python", "go", "tui"):
            for index in range(1, self.cell[kind] + 1):
                name = f"{kind}-{index}"
                owner = len(self.readers) // CONFIG["readers_per_identity"]
                args = (
                    self.root / name,
                    port,
                    transport,
                    reader_environment(self.keys[owner]),
                )
                options = dict(armed=True, capture=capture)
                if kind == "tui":
                    r = await asyncio.to_thread(MatrixTerminal, *args, **options)
                    pid = r.pid
                else:
                    if kind == "go":
                        options["go"] = Path(os.environ["SCENARIO_GO_MONITOR"]).resolve(
                            strict=True
                        )
                    if self.cell["id"] == "M22" and name == "python-2":
                        options["cancel"] = True
                    r = Reader(*args, **options)
                    pid = r.process.pid
                self.readers[name] = r
                self.log["processes"][name] = dict(
                    pid=pid, launcher=r.process.pid, launch=r.launched, owner=owner
                )
        await asyncio.gather(
            *(
                asyncio.to_thread(r.wait, lambda row: row["event"] == "mounted")
                for r in self.readers.values()
            )
        )

    async def cancel_slow(self):
        name = "python-2"
        r = self.readers[name]
        event = await asyncio.to_thread(
            r.wait, lambda row: row["event"] == "barrier", timeout=50
        )
        identity = event["monitor_id"]
        require(event["stale"] and event["pages"] == 1, "slow reader installed early")
        async with asyncio.timeout(5):
            while not (hold := await self.request("slow")).get("begin"):
                await asyncio.sleep(0.01)
        require(
            hold["monitor_id"] == identity and hold["begin"] >= event["ns"],
            "wrong reader stalled",
        )
        await sleep_until((hold["begin"] + 2_000_000_000) / 1e9)
        before = await self.request("slow")
        require(
            before["active"]
            and before["readers"] == 4
            and before["ns"] - before["begin"] >= 2_000_000_000,
            "second page not in flight",
        )
        self.readers.pop(name)
        closed = await asyncio.to_thread(r.close)
        self.log["processes"][name]["close"] = closed
        async with asyncio.timeout(5):
            while True:
                after = await self.request("slow")
                if (
                    after.get("cancelled")
                    and not after["active"]
                    and after["readers"] == 3
                    and after["released"]
                ):
                    break
                await asyncio.sleep(0.01)
        require(
            not any(row.get("index") for row in r.events), "partial reader published"
        )
        self.log["cancel"] = dict(name=name, barrier=event, before=before, after=after)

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
        if self.cell["id"] == "M22":
            self.cancel = asyncio.create_task(self.cancel_slow())
            self.jobs.append(self.cancel)
        if "tui-1" in self.readers:
            self.log["terminal"] = {}
            self.jobs.append(
                asyncio.create_task(
                    self.readers["tui-1"].observe_target(
                        self.log["terminal"], self.driver.ready, self.plan, zero
                    )
                )
            )
        if self.plan["seconds"] == 60 and "fault" not in self.plan:
            self.jobs.append(asyncio.create_task(self.middle(zero)))

    async def middle(self, zero):
        if self.cell["id"] == "M22":
            await self.cancel
        # A late first reader must be recorded as late. Never ask it to dump
        # a partially installed tree, or delay the independent traffic clock.
        await asyncio.gather(
            *(
                asyncio.to_thread(
                    r.wait, lambda row: row.get("state") == "current", timeout=50
                )
                for r in self.readers.values()
            )
        )
        for second in MIDDLE:
            await sleep_until(zero / 1e9 + second)
            await self.snapshot(f"t{second}")

    async def snapshot(self, label, target=None, *, exact=True):
        entries = list(self.readers.items())

        def record(reader):
            if target:
                check_ready(reader, target, exact=exact)
            row = reader.command("dump", timeout=10)
            require(
                not row["stale"]
                and row["nodes"] == CONFIG["leaves"] + CONFIG["ancestors"] + 1,
                "ineligible snapshot",
            )
            if target:
                require(
                    matches(row, target, exact=exact),
                    "snapshot missed expected version",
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

    async def boundary(self, label):
        fixed = await self.request("boundary", label="start-" + label)
        # Pending acknowledgements and observations may advance while a
        # shell command is still running. Keep the first available covering
        # installation and compare its own exact pin, never a newer root.
        await self.snapshot(label, fixed["target"], exact=False)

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
    if "fault" in plan:
        from ..schedule.recovery import restart

        await asyncio.to_thread(
            restart, evidence.directory, plan["fault"]["recovery_seconds"], monitor=True
        )
    latency = audit(evidence)
    authorized = read(evidence.directory / "service.json")["counts"].get(
        "authorized", 0
    )
    return dict(authorized=authorized, latency_ms=latency)


def read(path):
    return json.loads(path.read_bytes())


def digest(path):
    with path.open("rb") as stream:
        h = sha256()
        for block in iter(lambda: stream.read(1 << 20), b""):
            h.update(block)
        return h.hexdigest()


def validate_files(root):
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
        if (
            sample["monitor_id"]
            == report.get("cancel", {}).get("barrier", {}).get("monitor_id")
            and sample["monitor_id"]
        ):
            require(
                sample["label"] == "V"
                and not any(k[0] == sample["monitor_id"] for k in observations),
                "cancelled reader installed",
            )
            continue
        if sample["monitor_id"]:
            key = sample["monitor_id"], tuple(sample["target"])
            require(
                digest(observations[key]) == ref["sha256"],
                "installation differs from pinned root",
            )
            checked += 1
    return dict(
        readers=len(report["processes"]),
        compared=checked,
        pins=len(refs),
        published=len(trace["published"]),
        batches=len(trace["batches"]),
    )


def validate(root):
    stats = validate_files(root)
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
    if read(root / "matrix.json")["workload"] == "faults":
        directory = root / "recovered-monitor"
        recovery = read(directory / "monitor-driver.json")
        pilot = validate_files(directory)
        require(
            recovery["pid"] == read(root / "recovered.json")["pid"]
            and recovery["ready"]["session_id"] != ready["session_id"]
            and recovery["ports_free"]
            and not recovery["closed"]["readers"]
            and not recovery["closed"]["retained"]
            and pilot["compared"] == stats["readers"]
            and pilot["pins"] == 1,
            "recovery not observed",
        )
        with (directory / "reference-0.ndjson").open("rb") as stream:
            context = json.loads(stream.readline())
        require(context[-1] == "recovery_halt", "new service did not stay halted")
        stats["recovered"] = pilot
    return stats


async def run(evidence, name):
    cell, plan = load_cell(name)
    prerequisites(cell)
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
