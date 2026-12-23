"""Review S6 package and scenario evidence without rerunning the scenarios.

The independently pinned index describes a private archive. Only the operator's
environment selects the trusted checkout, media and installed executables.
"""

import argparse
from collections import Counter
from hashlib import sha256
from importlib.metadata import version
import json
import os
import subprocess
from pathlib import Path
import sys
import tarfile

from takler_test_suite.harness.monitoring import package_report
from takler_test_suite.harness.monitoring.qualification import digest
from takler_test_suite.harness.runtime import RunError, require
from takler_test_suite.recovery import (
    delivery,
    package_handoff,
    package_review,
    review_handoff,
)
from takler_test_suite.workflow import waits


def read(path):
    return json.loads(path.read_bytes())


def checked(path, expected):
    raw = path.read_bytes()
    require(sha256(raw).hexdigest() == expected, f"Changed {path.name}")
    return json.loads(raw)


def inside(root, name):
    path = root / name
    require(
        name
        and not Path(name).is_absolute()
        and ".." not in Path(name).parts
        and path.resolve(strict=True) == path,
        "Unexpected archive path",
    )
    return path


def inventory(directory):
    items = {}
    for path in sorted(directory.rglob("*")):
        key = path.relative_to(directory).as_posix()
        if path.is_symlink():
            items[key] = "link " + os.readlink(path)
        elif not path.is_dir():
            require(path.is_file(), "Unexpected archive entry")
            items[key] = digest(path)
    return items


class Archive:
    def __init__(self, root, index):
        self.root = root.resolve(strict=True)
        self.batches = set()
        self.ids = set()
        self.count = 0
        for receipt in index["inventories"]:
            for name, expected in self.record(receipt).items():
                require(
                    Path(name).name == name and name not in self.batches and expected,
                    "Missing or duplicate batch",
                )
                directory = inside(self.root, f"runs/{name}")
                require(inventory(directory) == expected, f"Archive differs in {name}")
                self.batches.add(name)
                self.count += len(expected)

    def record(self, receipt):
        return checked(inside(self.root, receipt["file"]), receipt["sha256"])

    def batch(self, name):
        parts = Path(name).parts
        require(parts and parts[0] in self.batches, "Batch outside inventory")
        return inside(self.root / "runs", name)

    def claim(self, runs, expected):
        ids = list(runs)
        require(
            len(ids) == len(set(ids)) == expected
            and all(ids)
            and self.ids.isdisjoint(ids),
            "Missing or reused run",
        )
        self.ids.update(ids)


def check_load(manifest, receipt, pins, wheel_pins):
    # S5 kept binary digests in the external release record, S6 in the manifest.
    installed = receipt["installed"]
    require(
        receipt["commit"] == pins["commit"]
        and receipt["index"] == pins["index_sha256"]
        and receipt["files"] == pins["files"]
        and receipt["python"] == manifest["python"]
        and installed.keys() == manifest["packages"].keys() == wheel_pins.keys(),
        "Wrong installation report",
    )
    for name, package in manifest["packages"].items():
        actual = installed[name]
        require(
            package["sha256"] == wheel_pins[name]["sha256"]
            and package["wheel"] == wheel_pins[name]["wheel"]
            and actual["version"] == package["version"]
            and actual["origin"].endswith("/" + package["origin"])
            and actual.get("library_sha256") == wheel_pins[name].get("library_sha256")
            and actual["files"] > 0,
            "Unexpected installed package",
        )


def check_targets(archive, targets, media, pins, old):
    require(targets.keys() == pins["targets"].keys(), "Incomplete ABI matrix")
    libraries = {}
    for minor, item in targets.items():
        hashes = pins["targets"][minor]
        new = checked(media / "linux-x86_64" / minor / "manifest.json", hashes["S6"])
        prior = checked(
            media / "rollback/s5/wheels" / minor / "manifest.json", hashes["S5"]
        )
        measured = archive.record(item["measured"])
        core = new["packages"]["takler_core_native"]
        require(
            new["commit"] == pins["commit"]
            and measured["commit"] == pins["measured"]
            and new["locks"] == measured["locks"] == pins["locks"]
            and prior["locks"]
            == {
                "uv.lock": old["locks"]["service_lock"],
                "native/Cargo.lock": old["locks"]["native_lock"],
            }
            and new["target"] == measured["target"] == prior["target"]
            and new["target"]["python"] == minor
            and new["python"] == measured["python"] == prior["python"]
            and core["library_sha256"]
            == measured["packages"]["takler_core_native"]["library_sha256"],
            "Unpaired measurement or ABI",
        )
        check_load(new, archive.record(item["S6"]), pins, new["packages"])
        check_load(
            prior, archive.record(item["S5"]), pins, old["targets"][minor]["packages"]
        )
        libraries[minor] = core["library_sha256"]
    return libraries


def check_suite(root, receipt, release):
    path = inside(root, receipt["file"])
    require(digest(path) == receipt["sha256"], "Different suite archive")
    with tarfile.open(path, "r:") as source:
        require(
            source.pax_headers.get("comment") == receipt["commit"],
            "Wrong suite revision",
        )
        # Read only the tracked Python inputs. Never extract or execute the archive.
        for key, folder in (("suite", "src"), ("cases", "cases")):
            prefix = f"takler-test-suite/{folder}/"
            files = sorted(
                m.name
                for m in source
                if m.name.startswith(prefix) and m.name.endswith(".py")
            )
            result = sha256()
            for name in files:
                require(source.getmember(name).isfile(), "Invalid suite source")
                result.update(name[len(prefix) :].encode() + b"\0")
                with source.extractfile(name) as stream:
                    result.update(sha256(stream.read()).digest())
            require(
                files and result.hexdigest() == release["sources"][key],
                "Suite sources changed",
            )
        for name, key in (
            ("uv.lock", "lock"),
            ("run.py", "entry"),
            ("catalog.toml", "catalog"),
            ("reproduce.py", "runner"),
            ("selections/wsl-delivery.toml", "delivery"),
            ("selections/s5-delivery-precheck.toml", "precheck"),
        ):
            with source.extractfile("takler-test-suite/" + name) as stream:
                require(
                    sha256(stream.read()).hexdigest()
                    == release["files"][key]["sha256"],
                    f"Changed suite input {name}",
                )


def handoffs(archive, runs, checkout, pair):
    rows = []
    for name in runs:
        folder = archive.batch(name)
        require(read(folder / "releases.json") == pair, "Different handoff pair")
        rows.extend(review_handoff.review(folder, checkout=checkout))
    archive.claim({r["run"] for r in rows}, 2)
    require(
        Counter((r["client"], r["transport"]) for r in rows)
        == {("go", "http"): 28, ("python", "grpc"): 28},
        "Missing handoff client",
    )
    return Counter(row["decision"] for row in rows)


def monitoring(archive, roots, old, builds):
    paths = {key: archive.batch(name) for key, name in roots.items()}
    require(read(paths["WIRE"] / "builds.json") == builds, "Different query pair")
    rows = list(package_report.audit(paths, old))
    archive.claim((r[k] for r in rows for k in ("session", "snapshot", "wire")), 36)
    return len(rows)


def recovery(archive, rounds, previous, builds):
    identities = set()
    results = {}
    for label, groups in rounds.items():
        runs = {}
        for side in ("old", "new"):
            folders = {key: archive.batch(name) for key, name in groups[side].items()}
            items = package_review.review(folders, builds[side], previous)
            archive.claim({r["run"] for r in items}, 16)
            for row in items:
                if "identity" in row:
                    for field in ("branch", "attempt", "operation"):
                        key = (field, row["identity"][field])
                        require(key[1] and key not in identities, "Reused operation")
                        identities.add(key)
            runs[side] = items
        # A difference is a failed comparison. Keep reviewing the other rounds.
        try:
            package_review.compare(**runs)
        except RunError as exc:
            results[label] = dict(passed=False, reason=str(exc))
        else:
            results[label] = dict(passed=True, pairs=len(runs["new"]))
    return results


def wsl(archive, rounds, release):
    results = {}
    for label, group in rounds.items():
        require(archive.record(group["inputs"]) == release, "Different WSL inputs")
        rows, pairs = delivery.audit(
            archive.batch(group["pre"]),
            archive.batch(group["formal"]),
            release,
            original_parent=Path(group["original_parent"]),
        )
        archive.claim((r["run"] for r in rows), 53)
        result = {}
        for name in (delivery.PRECHECK, delivery.DELIVERY):
            batch = [r for r in rows if r["batch"] == name]
            result[name] = dict(
                actual=sum(r["verdict"] == "passed" for r in batch),
                polling=sum(r["legacy"] == "passed" for r in batch),
                expected=len(batch),
                transitions=sum(r["batch"] == name for r in pairs),
                clock_flags=sum(bool(r.get("clock_flags")) for r in batch),
            )
        code = int(
            any(r["verdict"] != "passed" or r["legacy"] != "passed" for r in rows)
        )
        require(code == group["exit"], "Changed WSL joint verdict")
        results[label] = dict(passed=not code, selections=result)
    return results


def check_components(data, build, packages):
    require(
        data["packages"] == packages
        and data["native_sha256"] == build["native"]
        and data["native_api"] == build["api"]
        and data["summary_api"] == build["summary_api"],
        "Different workflow packages or APIs",
    )


def workflows(archive, group, build, release, takflow):
    """Match original installed programs without rewriting absolute job receipts."""
    folder = archive.batch(group["forecast"])
    waiting = archive.batch(group["waits"])
    meta = read(waiting / "index.json")
    expected = build["verified"]["installed"]["takler"]["version"]
    require(
        meta["packages"]
        == {"takler": expected, "takler-core-native": build["distribution"]}
        and meta["native_api"] == build["api"]
        and meta["summary_api"] == build["summary_api"]
        and len(waits.replay(waiting)) == 104,
        "Different waiting controls",
    )
    result = {}
    for name, count, jobs in (("runs", 12, 44), ("legacy", 4, 18)):
        paths = list((folder / name).iterdir())
        archive.claim((p.name for p in paths), count)
        cases = set()
        actual = 0
        for path in paths:
            report = read(path / "report.json")
            life = read(path / "service-1-lifecycle.json")
            simple = report["case_id"] == "EXE-002"
            data = (
                {"orvix": read(path / "orvix-version.json")}
                if simple
                else read(path / "components.json")
            )
            require(
                report["result"] == "passed"
                and report["run_id"] == path.name
                and life["passed"]
                and life["cleanup_verified"]
                and not life["forced"]
                and life["native_before_ready"]
                and life["executable"] == build["files"]["python"]["resolved"]
                and life["native_sha256"] == build["native"]
                and data["orvix"]["sha256"] == release["files"]["orvix"]["sha256"],
                "Unpaired workflow execution",
            )
            actual += report["checks"]["jobs"]
            if name == "runs":
                check_components(data, build, dict(meta["packages"], takflow=takflow))
                scenario = report["workflow"]
                cases.add(scenario["id"])
                command = {"go": "cli", "python": "takler-client-py"}[report["client"]]
                require(
                    report["case_id"] == "EXE-004"
                    and report["client"]
                    == data["child"]["client"]
                    == scenario["child_client"]
                    and report["transport"]
                    == data["child"]["transport"]
                    == scenario["child_transport"]
                    and data["child"]["sha256"] == build["files"][command]["sha256"]
                    and data["child"]["binary"] == build["files"][command]["path"],
                    "Different workflow client",
                )
            else:
                cases.add((report["case_id"], report["client"]))
                require(
                    report["case_id"] in {"EXE-002", "EXE-003"}
                    and life["program"] == release["files"]["server"]["path"]
                    and (
                        simple
                        or (
                            data["takler"]["version"] == expected
                            and data["takflow"]["version"] == takflow
                        )
                    ),
                    "Wrong legacy service",
                )
        expected_cases = (
            {f"W{i:02}" for i in range(1, 13)}
            if name == "runs"
            else {
                (case, client)
                for case in ("EXE-002", "EXE-003")
                for client in ("go", "python")
            }
        )
        require(cases == expected_cases and actual == jobs, "Incomplete workflow group")
        result[name] = dict(runs=count, jobs=actual)
    return result


def check_plan(index, pins, old):
    require(
        set(index["monitoring"]) == set(package_report.CASES)
        and len(index["handoffs"]) == 2
        and len(index["inventories"]) > 0,
        "Incomplete scenario index",
    )
    require(
        index["format"] == 1
        and index["versions"]
        == {
            key: pins[key]
            for key in ("commit", "rollback", "measured", "suite_base", "go", "takflow")
        }
        and pins["go"] == old["revisions"]["takler-client"]
        and pins["rollback"] == old["revisions"]["takler"]
        and set(index["wsl"]) == set(index["recovery"]) == {"a", "b"},
        "Different release or missing independent comparison",
    )


def review(root, index):
    checkout = package_handoff.setting("SCENARIO_S6_CHECKOUT")
    media = package_handoff.setting("SCENARIO_S6_MEDIA")
    controls = checkout / "native/tests"
    old = read(controls / "s5-release.json")
    pins = read(controls / "s6-release.json")
    check_plan(index, pins, old)
    pair = package_handoff.identify_pair(package_handoff.installations())
    builds = {
        side: {k: v for k, v in row.items() if k != "verified"}
        for side, row in pair.items()
    }
    release = delivery.candidate()
    require(
        release["files"]["orvix"]["sha256"] == old["files"]["shared/bin/orvix"]
        and all(
            digest(checkout / path) == value for path, value in pins["locks"].items()
        ),
        "Different executor or service locks",
    )
    archive = Archive(root, index)
    check_suite(archive.root, index["suite"], release)
    libraries = check_targets(archive, index["targets"], media, pins, old)
    require(libraries["3.14"] == builds["new"]["native"], "Wrong runtime library")
    query_pairs = monitoring(archive, index["monitoring"], old, builds)
    decisions = handoffs(archive, index["handoffs"], checkout, pair)
    takflow = version("takflow")
    require(
        takflow.endswith("+g" + pins["takflow"][:9])
        and (media / f"scenarios/takflow-{takflow}-py3-none-any.whl").is_file(),
        "Wrong installed takflow",
    )
    forecasts = workflows(archive, index["workflows"], pair["new"], release, takflow)
    restored = recovery(
        archive, index["recovery"], archive.record(index["previous"]), builds
    )
    selections = wsl(archive, index["wsl"], release)
    return dict(
        versions=index["versions"],
        suite=index["suite"]["commit"],
        libraries=libraries,
        files=archive.count,
        monitoring_pairs=query_pairs,
        handoffs=decisions,
        workflows=forecasts,
        recovery=restored,
        wsl=selections,
        comparisons_passed=all(
            row["passed"] for row in (*restored.values(), *selections.values())
        ),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="Private evidence root")
    parser.add_argument("index", type=Path)
    parser.add_argument("--sha256", required=True, help="Independent index digest")
    args = parser.parse_args()
    try:
        report = review(args.root, checked(args.index, args.sha256))
    except (
        RunError,
        subprocess.SubprocessError,
        OSError,
        ValueError,
        KeyError,
        IndexError,
        TypeError,
        AttributeError,
        ImportError,
        tarfile.TarError,
    ) as exc:
        print(f"Invalid release evidence: {exc}", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2, sort_keys=True))
    return int(not report["comparisons_passed"])


if __name__ == "__main__":
    raise SystemExit(main())
