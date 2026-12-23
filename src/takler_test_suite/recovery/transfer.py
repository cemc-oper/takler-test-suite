"""Select an exact v3 pair while the sole submission service is stopped."""

from dataclasses import asdict, dataclass
from hashlib import sha256
import os
from pathlib import Path
import sys

from takler.server.connect_config import RecoverySettings
from takler.server.recovery.handoff import check

from ..harness.handoff import pidfd_open
from ..harness.runtime import EnvironmentBlocked, require
from .compatibility import versions, identify
from .inputs import install
from .receipts import digest, publish

PEER = {9: 10, 10: 9, "S5": "S6", "S6": "S5"}
RECORDS = ("state.check.ops", "state.check.ops.pending")
FILES = ("state.check", "state.check.b", *RECORDS)


@dataclass(frozen=True)
class Trial:
    name: str
    source: int | str
    variant: str
    missing: bool = False
    failure: bool = False
    cancel: bool = False

    @property
    def target(self):
        return PEER[self.source]

    @property
    def continuation(self):
        return "H14" if self.name == "H13" else self.name + "-settled"

    @property
    def expected(self):
        if self.cancel or self.failure:
            return "blocked"
        if self.missing:
            return "protected_only" if api(self.target) == 10 else "blocked"
        return "eligible"


def cases():
    matrix = [
        Trial(
            f"H{i + 1:02d}",
            9 if i < 6 else 10,
            ("primary", "only_backup", "bad_primary")[i % 3],
            missing=i % 6 >= 3,
        )
        for i in range(12)
    ]
    # H14 continues the exact process and accepted request from H13.
    matrix.append(Trial("H13", 10, "primary", cancel=True))
    matrix.extend(
        [
            Trial("H15", 9, "primary", failure=True),
            Trial("H16", 10, "primary", failure=True),
        ]
    )
    return matrix


def package_cases():
    return [
        Trial(
            f"P{offset + i:02d}",
            source,
            variant,
            missing=i == 4,
            failure=i == 5,
            cancel=i == 6,
        )
        for source, offset in (("S5", 0), ("S6", 6))
        for i, variant in enumerate(
            ("primary", "only_backup", "bad_primary", "primary", "primary", "primary"),
            1,
        )
    ]


def prepare(evidence, service):
    from ..harness.security import secure

    if (service.client_kind, service.transport) not in {
        ("go", "http"),
        ("python", "grpc"),
    }:
        raise EnvironmentBlocked("Use Python/gRPC or Go/HTTP")
    if not sys.platform.startswith("linux") or os.geteuid() == 0:
        raise EnvironmentBlocked(
            "RCV-007 needs Linux and a non-root user for the permission failure"
        )
    try:
        os.close(pidfd_open(os.getpid()))
    except (OSError, AttributeError) as exc:
        raise EnvironmentBlocked("RCV-007 needs Linux pidfds") from exc
    if any(name in os.environ for name in ("SCENARIO_CANCEL", "SCENARIO_RECOVERY")):
        raise EnvironmentBlocked(
            "Unset SCENARIO_CANCEL and SCENARIO_RECOVERY before RCV-007"
        )
    selection = os.environ.get("SCENARIO_HANDOFF", "all")
    if selection == "S6" or selection.startswith("P"):
        from .package_handoff import installations, identify_pair

        trials = [r for r in package_cases() if selection in ("S6", r.name)]
        if not trials:
            raise EnvironmentBlocked("Expected S6 or P01 through P12")
        tools = installations()
        pair = identify_pair(tools)
    else:
        tools, pair, trials = historical(selection)
    service.handoffs = trials
    service.pair = pair
    service.installed = tools
    secure(evidence, service)
    evidence.write_json("releases.json", pair)
    evidence.write_json("trials.json", [asdict(t) for t in trials])


def historical(selection):
    old = Path(os.environ.get("SCENARIO_S4_DIR", ""))
    if not old.is_absolute():
        raise EnvironmentBlocked("Set SCENARIO_S4_DIR to the installed S4 pair")
    for name in ("SCENARIO_GO_CLIENT", "SCENARIO_GO_PROBE", "SCENARIO_GO_MONITOR"):
        if not Path(os.environ.get(name, "")).is_absolute():
            raise EnvironmentBlocked(f"Set {name} to the paired S5 command")
    tools = versions(old.resolve(), Path(sys.executable).absolute())
    for group in tools.values():
        for program in (
            *group.values(),
            group["python"].with_name("takler-server"),
            group["python"].with_name("takler-client-py"),
        ):
            if not program.is_file() or not os.access(program, os.X_OK):
                raise EnvironmentBlocked(f"Missing installed program {program.name}")
    if selection == "H14":
        selection = "H13"
    trials = [row for row in cases() if selection in (row.name, "all")]
    if not trials:
        raise EnvironmentBlocked("Expected H01 through H16")
    return tools, identify(tools), trials


def sealed(directory):
    return {
        name: sha256((directory / name).read_bytes()).hexdigest()
        for name in FILES
        if (directory / name).is_file()
    }


def records(source, dest):
    for name in RECORDS:
        path = source.parent / name
        if path.is_file():
            publish(dest.parent / name, path.read_bytes())


def clone(source, folder, variant="primary", *, selected=None):
    raw = selected if selected is not None else source.read_bytes()
    dest = install(folder, variant, raw)
    records(source, dest)
    return dest


def api(version):
    require(version in PEER, "Unknown version")
    return 9 if version == 9 else 10


def label(version):
    require(version in PEER, "Unknown version")
    return "new" if version in (10, "S6") else "old"


def inspect(case, path, source, *, final=True, revision=None):
    service = case.service
    require(
        service.process is None and not service._listeners(),
        "Still serving at inspection",
    )
    if isinstance(source, str):
        from .package_handoff import pins

        versions = pins(service, label(source), label(PEER[source]))
    else:
        run = service.pair[label(PEER[source])]
        versions = dict(
            source_api=source, target_api=PEER[source], target_build=digest(run)
        )
    before = sealed(path.parent)
    history = case.journal.path.read_bytes()
    receipt_digest = sha256(history).hexdigest()
    receipt_path = case.root / "receipt-versions" / receipt_digest
    receipt_path.parent.mkdir(mode=0o700, exist_ok=True)
    if not receipt_path.exists():
        publish(receipt_path, history)
    require(receipt_path.read_bytes() == history, "Changed receipt version")
    anchors = {}
    for record in case.directory.glob("*.cancellations"):
        raw = record.read_bytes()
        checksum = sha256(raw).hexdigest()
        copy = receipt_path.parent / checksum
        if not copy.exists():
            publish(copy, raw)
        require(copy.read_bytes() == raw, "Wrong cancellation anchor")
        anchors[record.name] = checksum
    verdict = check(
        path,
        RecoverySettings(**case.settings),
        **versions,
        source_stopped=True,
        final_saved=final,
        expected=revision,
    )
    require(
        before == sealed(path.parent) and history == case.journal.path.read_bytes(),
        "Read-only inspection changed a candidate",
    )
    case.mark(
        "inspection",
        slot=path.parent.name,
        files=before,
        final=final,
        expected=revision,
        receipts=receipt_digest,
        anchors=anchors,
        result=asdict(verdict),
    )
    return verdict


def prepare_pair(case, source, path, name, expected, *, final=True):
    service = case.service
    require(
        service.process is None and not service._listeners(), "Submitter still present"
    )
    original = sealed(path.parent)
    shadow = case.root / (name + "-inspection")
    shadow.mkdir(mode=0o700)
    for file in original:
        publish(shadow / file, (path.parent / file).read_bytes())
    copied = shadow / path.name
    a = inspect(case, copied, source, final=final)
    require(
        a.status == expected
        and a.revision
        and a.sha256
        and a.through == len(case.journal.records),
        "Unexpected transfer result",
    )
    if expected != "blocked":
        # Mutate an isolated, otherwise decodable copy. The original revision
        # must fail even if the normalized tree is unchanged.
        changed = shadow / (
            "state.check" if a.selected == "primary" else "state.check.b"
        )
        publish(changed, changed.read_bytes() + b" ")
        expired = inspect(case, copied, source, revision=a.revision)
        require(
            expired.status == "blocked" and "stale_check" in expired.blockers,
            "Stale file permitted",
        )
        publish(changed, (path.parent / changed.name).read_bytes())
        case.journal.snapshot(fenced=True)
        expired = inspect(case, copied, source, revision=a.revision)
        require(
            expired.status == "blocked" and "stale_check" in expired.blockers,
            "Stale history permitted",
        )
        a = inspect(case, copied, source)
        require(a.status == expected, "Changed classification after refreshing facts")
    if isinstance(source, str):
        from .package_handoff import identify_pair

        observed = identify_pair(service.installed)
    else:
        observed = identify(service.installed)
    require(observed == service.pair, "Target pairing changed")
    original_result = inspect(case, path, source, final=final, revision=a.revision)
    require(
        a == original_result and original == sealed(path.parent),
        "Source, records or evidence changed",
    )
    case.mark("gate", name=name, result=asdict(a), generation=service.generation)
    return a
