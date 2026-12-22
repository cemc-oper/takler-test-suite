"""Bind offline capacity evidence to installed wheels and actual service processes."""

from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import file_digest, sha256
import json
from pathlib import Path
import re
from zipfile import ZipFile

from ..replay.clock import CLOCK_NAME
from .monitoring.evidence import require
from .pairing import paired_runtime


def read(path):
    return json.loads(path.read_bytes())


@contextmanager
def wheel(root, spec):
    path = root / spec["wheel"]
    require(path.name == spec["wheel"] and not path.is_symlink(), "Bad wheel path")
    with path.open("rb") as stream:
        require(
            file_digest(stream, "sha256").hexdigest() == spec["sha256"], "Wrong wheel"
        )
        stream.seek(0)
        with ZipFile(stream) as archive:
            yield archive


def sources(archive):
    """Reproduce replay.environment.source_digest using only the pinned wheel."""
    files = [
        Path(name)
        for name in archive.namelist()
        if name.startswith("takler/") and name.endswith(".py")
    ]
    require(files and len(set(files)) == len(files), "Missing or duplicate source")
    digest = sha256()
    for path in sorted(files):
        digest.update(path.relative_to("takler").as_posix().encode() + b"\0")
        digest.update(sha256(archive.read(path.as_posix())).digest())
    return digest.hexdigest()


@dataclass(frozen=True)
class CapacityRelease:
    manifest: str
    service: str
    suite: str
    lock: str
    main: str
    source: str
    core: str
    api: int
    library: str
    binary: str
    python: str

    @classmethod
    def load(cls, path, checksum, suite, lock):
        """The caller supplies trusted digests, independently of the run folder."""
        raw = path.read_bytes()
        require(sha256(raw).hexdigest() == checksum, "Wrong manifest")
        data = json.loads(raw)
        packages = data["packages"]
        require(
            data["format"] == 2
            and set(packages) == {"takler", "takler_core_native"}
            and re.fullmatch("[0-9a-f]{40}", data["commit"])
            and re.fullmatch("[0-9a-f]{40}", suite)
            and re.fullmatch("[0-9a-f]{64}", lock),
            "Incomplete package or suite identity",
        )
        main, core = packages["takler"], packages["takler_core_native"]
        library = Path(core["library"])
        require(
            core["summary_api"] is not None
            and paired_runtime(
                core["service_api"], core["version"], core["summary_api"]
            )
            and not library.is_absolute()
            and ".." not in library.parts
            and library.parent.name == "takler_core_native",
            "Incompatible Core",
        )
        with wheel(path.parent, main) as archive:
            source = sources(archive)
        with wheel(path.parent, core) as archive:
            native = [name for name in archive.namelist() if name.endswith(".so")]
            require(
                native == [f"takler_core_native/{library.name}"]
                and sha256(archive.read(native[0])).hexdigest()
                == core["library_sha256"],
                "Wrong packaged library",
            )
        return cls(
            checksum,
            data["commit"],
            suite,
            lock,
            main["version"],
            source,
            core["version"],
            core["service_api"],
            core["library"],
            core["library_sha256"],
            data["target"]["python"],
        )

    def check(self, env):
        require(
            env["takler"]
            == dict(commit=self.service, dirty=False, manifest_sha256=self.manifest)
            and env["suite"] == dict(commit=self.suite, dirty=False)
            and env["lock_sha256"] == self.lock
            and env["versions"]["takler"] == self.main
            and env["versions"]["takler-core-native"] == self.core
            and env["takler_sha256"] == self.source
            and env["native_sha256"] == self.binary
            and env["service_api"] == self.api
            and env["python"].startswith(self.python + ".")
            and env["clock"] == CLOCK_NAME,
            "Different capacity release, suite or clock",
        )

    def processes(self, path, peer, seen):
        """Verify the harness server and the measured peer, including exits."""
        server = read(path / "service-1-lifecycle.json")
        trial = read(path / "replay-lifecycle.json")
        report = read(path / "report.json")
        cleanup = read(path / "replay-cleanup.json")
        program = Path(server["program"])
        require(
            report["run_id"] == path.name
            and server["role"] == "server"
            and server["pid"] == report["server"]["pid"] == report["cleanup"]["pid"]
            and trial["pid"] == cleanup["pid"] != server["pid"]
            and trial["role"] == "replay"
            and trial["program"] == f"takler_test_suite.{peer}"
            and program.is_absolute()
            and program.name == "takler-server"
            and ".." not in program.parts
            and server["executable"] == trial["executable"],
            "Different service or measurement peer",
        )
        library = program.parent.parent / self.library
        for event in (server, trial):
            key = event["pid"], event["ticks"]
            loaded = [
                Path(name)
                for name in event["libraries"]
                if Path(name).name.startswith(
                    ("takler_core_native.", "takler_summary_kernel.")
                )
            ]
            require(
                event["ready"] is not None
                and not event["exited_before_ready"]
                and not event["expected_refusal"]
                and not event["errors"]
                and event["start"]["boot_ns"]
                < event["ready"]["boot_ns"]
                < event["exit"]["boot_ns"]
                and type(key[1]) is int
                and key[1] > 0
                and key not in seen
                and loaded == [library]
                and event["native_sha256"] == self.binary
                and event["returncode"] == event["expected"] == 0
                and event["signal"] is None
                and not event["forced"]
                and event["process_gone"]
                and event["port_free"]
                and event["cleanup_verified"]
                and event["passed"],
                "Unverified startup, library, exit or cleanup",
            )
            seen.add(key)
        return trial["pid"]
