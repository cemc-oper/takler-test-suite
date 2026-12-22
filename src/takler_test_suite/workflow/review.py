"""Replay the frozen forecast inputs, decisions and private process journals."""

from collections import Counter
from dataclasses import asdict
from hashlib import sha256
import json
from pathlib import Path
import re

from takler.preflight import preflight

from ..harness.forecast import REQUIREMENTS as SPEC, STEPS
from ..harness.runtime import require
from ..paths import ASSETS
from .audit import reconcile
from .definitions import Inputs, normalized_digest, validate_graph
from .inputs import digest, paired_runtime
from .ledger import check_schedule
from .preview import _variants
from .receipts import read


def fingerprint(item):
    return sha256(
        json.dumps(item, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()


def report_for(directory, case):
    require(
        directory.is_dir()
        and not directory.is_symlink()
        and re.fullmatch(case.lower() + r"-[a-z0-9_]{8}", directory.name),
        "Unexpected run directory",
    )
    report = read(directory, "report.json")
    require(
        report["case_id"] == case
        and report["profile"] == "local"
        and report["run_id"] == directory.name
        and report["result"] == "passed"
        and report["reason"] is None
        and not report.get("cleanup_error")
        and report["server_history"] == [report["server"]]
        and report["cleanup_history"] == [report["cleanup"]],
        "Failed, interrupted or restarted workflow",
    )
    cleanup = report["cleanup"]
    require(
        cleanup["pid"] == report["server"]["pid"]
        and cleanup["port_free"]
        and cleanup["owned_listener_closed"]
        and not cleanup["forced"]
        and cleanup["returncode"] == 0
        and cleanup["exit_expected"],
        "Service or port leaked",
    )
    return report


def _definition(root, report, components):
    row = report["workflow"]
    original = read(root, "preflight.json")
    info = read(root, "definitions.json")
    templates = root / "templates"
    hashes = {
        str(p.relative_to(templates)): digest(p)
        for p in templates.rglob("*")
        if p.is_file()
    }
    require(
        hashes == info["templates"]
        and len(hashes) == 9
        and info["selected"]
        == report["checks"]["definition"]
        == row["definition"] + ".json"
        and all(
            not (root / key).is_symlink()
            and (root / key).stat().st_mode == meta["mode"]
            and (not meta["sha256"] or digest(root / key) == meta["sha256"])
            for key, meta in original["manifest"].items()
        ),
        "Definition selection, template or preflight inputs changed",
    )
    inputs = Inputs(
        root,
        Path(components["child"]["binary"]),
        report["control_timeouts_seconds"]["child"],
    )
    checked = []
    for name in SPEC["definitions"]:
        file = root / (name + ".json")
        require(digest(file) == info["documents"][name], "Changed v1 definition")
        source = file.read_bytes()
        checked.append(validate_graph(source, inputs))
        current = preflight(source, template_roots=templates)
        require(
            current.ok
            and current.node_count == 6
            and len(current.jobs) == 4
            and json.loads(json.dumps(asdict(current))) == original["success"],
            "Preflight no longer matches the workflow",
        )
        controls = original["controls"][name]
        require(len(controls) == 11, "Missing preflight counterexample")
        for key, _, status, node, field, code in _variants(checked[-1], inputs):
            item = controls[key]
            require(
                (item["status"], item["node"], item["field"], item["code"])
                == (status, node, field, code),
                "Unverified negative preflight outcome",
            )
    require(
        checked[0] == checked[1]
        and normalized_digest(checked[0], inputs)
        == info["normalized_sha256"]
        == report["checks"]["graph_sha256"]
        and original["controls"]["python"] == original["controls"]["takflow"],
        "The two definition builders disagree",
    )
    return info["normalized_sha256"], fingerprint(hashes), original


def _jobs(root, row, receipts, trace, preview):
    starts, finishes, _ = check_schedule(trace, receipts, row)
    zero = starts["prepare"]

    def elapsed(ns):
        return round((ns - zero) / 1e6, 6)

    journal = read(root, "process-intervals.json")["intervals"]
    exits = read(root, "kernel-exits.json")
    handles = read(root, "job-checks.json")
    predicted = {item["node"]: item for item in preview["success"]["jobs"]}
    jobs = []
    for name, step in STEPS.items():
        if name not in receipts:
            continue
        item = receipts[name]
        key = item["key"]
        process = journal[key]
        code = exits[key]["code"]
        require(
            item["script_bytes"] == predicted[step["path"]]["script_bytes"]
            and item["command_bytes"] == predicted[step["path"]]["command_bytes"]
            and handles["child_successes"][key] == (5 if name == "prepare" else 2)
            and handles["outcomes"][key] == ("failure" if code else "success"),
            "Preview, exit or child acknowledgment mismatch",
        )
        jobs.append(
            dict(
                id=row["id"],
                step=name,
                try_no=1,
                tokens=step["tokens"],
                authorized_ms=elapsed(starts[name]),
                first_seen_ms=elapsed(process["first_seen_ns"]),
                receipt_ms=elapsed(item["sampled_ns"]),
                last_live_ms=elapsed(process["last_alive_ns"]),
                terminal_report_ms=elapsed(finishes[name]),
                exit_upper_ms=elapsed(process["exit_upper_ns"]),
                reaped_ms=elapsed(exits[key]["reaped_ns"]),
                exit_code=code,
                child_reports=handles["child_successes"][key],
                script_bytes=item["script_bytes"],
                command_bytes=item["command_bytes"],
            )
        )
    gap = None
    if "merge" in starts:
        gap = round(
            (starts["merge"] - max(finishes["left"], finishes["right"])) / 1e6, 6
        )
        require(gap > 0, "No strict completion-to-authorization gap")
    return jobs, gap


def review(root, report, row):
    require(
        report["workflow"] == row
        and report["client"] == row["child_client"]
        and report["transport"] == row["child_transport"],
        "Wrong matrix route",
    )
    duration = report["workflow_end"] - report["workflow_start"]
    require(
        0 < duration <= SPEC["controls"]["workflow_seconds"], "Missing workflow budget"
    )
    actual = reconcile(root, report)
    require(
        actual == read(root, "verified.json")
        and all(report["checks"][k] == v for k, v in actual.items())
        and actual["first"] == row["first_result"]
        and actual["final"] == row["final_result"]
        and actual["merge_runs"] == int(row["merge_runs"])
        and actual["real_receipts"]
        == actual["authorizations"]
        == report["checks"]["jobs"]
        == 3 + int(row["merge_runs"]),
        "Verification and live ledger disagree",
    )
    components = read(root, "components.json")
    require(
        paired_runtime(
            components["native_api"],
            components["packages"]["takler-core-native"],
            components.get("summary_api"),
        ),
        "Unrecognized workflow native version and service API pair",
    )
    require(
        set(components["inputs"])
        == {
            "controlled.takler",
            "workflow_body.sh",
            "forecast/requirements.toml",
            "full_monitor/workflow-matrix.csv",
        }
        and all(
            digest(ASSETS / name) == value
            for name, value in components["inputs"].items()
        ),
        "Workflow inputs no longer match",
    )
    graph, templates, preview = _definition(root, report, components)
    receipts = read(root, "receipts.json")
    trace = read(root, "scheduler-evidence.json")
    jobs, gap = _jobs(root, row, receipts, trace, preview)
    phases = read(root, "phases.json")
    product = root / "data/forecast.result.txt"
    visible = dict(
        states=[
            (name, s["states"], s["event"], s["step"], s["holders"])
            for name, s in phases.items()
        ],
        first=actual["first"],
        final=actual["final"],
        jobs=[(j["step"], j["exit_code"], j["child_reports"]) for j in jobs],
        result=digest(product) if product.exists() else None,
        sums=[
            digest(root / "data" / f"forecast.{name}.sum") for name in ("left", "right")
        ],
    )
    version = phases["final"]["position"]
    public = dict(
        id=row["id"],
        pair=row["pair"],
        run=root.name,
        definition=row["definition"],
        child=row["child_client"],
        transport=row["child_transport"],
        scenario=row["scenario"],
        jobs=len(jobs),
        reports=actual["child_reports"],
        first=actual["first"],
        final=actual["final"],
        right_exit=actual["right_exit"],
        merge=actual["merge_runs"],
        product_bytes=actual["business_bytes"],
        overlap_ms=round(actual["overlap_ns"] / 1e6, 6),
        merge_gap_ms=gap,
        first_wait_ms=round(actual["first_wait_s"] * 1000, 3),
        normal_wait_ms=round(actual["normal_wait_s"] * 1000, 3),
        preflight_ms=round(preview["elapsed_ns"] / 1e6, 3),
        workflow_s=round(duration, 6),
        peer_cpu_s=round(trace["cpu_seconds"], 6),
        peer_peak_kib=trace["peak_rss_kib"],
        tree=version["tree"],
        observation=version["observation"],
        graph_sha256=graph,
        outcome_sha256=fingerprint(visible),
        cleanup="passed",
    )
    return dict(
        row=public,
        jobs=jobs,
        start=report["workflow_start"],
        end=report["workflow_end"],
        session=preview["before"]["session"],
        generation=receipts["prepare"]["generation"],
        attempts=[i["attempt"] for i in receipts.values()],
        processes=[(i["pid"], i["start_ticks"]) for i in receipts.values()],
        templates=templates,
        components=components,
    )


def compare(trials):
    rows = [t["row"] for t in trials]
    jobs = [j for t in trials for j in t["jobs"]]
    require(
        len(rows) == 12
        and len(jobs) == 44
        and Counter(j["step"] for j in jobs)
        == dict(prepare=12, left=12, right=12, merge=8)
        and sum(j["child_reports"] for j in jobs) == 124
        and Counter(row["first"] for row in rows)
        == dict(success=4, failed=4, timeout=4)
        and Counter(row["final"] for row in rows) == dict(success=8, failed=4),
        "Unexpected counts for W01 to W12",
    )
    require(
        len({t["session"] for t in trials})
        == len({t["generation"] for t in trials})
        == 12
        and len({a for t in trials for a in t["attempts"]}) == 44
        and len({p for t in trials for p in t["processes"]}) == 44
        and all(a["end"] < b["start"] for a, b in zip(trials, trials[1:])),
        "Overlapping runs or reused identity",
    )
    require(
        len({t["templates"] for t in trials}) == 1
        and all(
            {k: v for k, v in t["components"].items() if k != "child"}
            == {k: v for k, v in trials[0]["components"].items() if k != "child"}
            for t in trials
        ),
        "Different template, input, Orvix, package or native library",
    )
    for offset in (0, 6):
        group = trials[offset : offset + 6]
        require(
            all(
                g["components"]["child"] == group[0]["components"]["child"]
                and g["row"]["graph_sha256"] == group[0]["row"]["graph_sha256"]
                for g in group
            ),
            "Client binary or normalized graph changed within a route",
        )
    for i in range(0, 6, 2):
        keys = (i, i + 1, i + 6, i + 7)
        require(
            len({rows[k]["outcome_sha256"] for k in keys}) == 1,
            "Business outcomes differ between routes",
        )
    return rows, jobs
