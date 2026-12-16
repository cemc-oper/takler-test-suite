"""Print a CAP-005 summary without raw paths, credentials or task identities."""

import argparse
import json
import shlex
from pathlib import Path


def goals_ms(window):
    """Use the same per-channel limits for live reports and offline comparisons."""
    goals = {"local_write": {"p95": 500, "p99": 1000}}
    if window in ("post-busy", "post-flash", "eps-progress"):
        goals["child"] = {"p95": 500, "p99": 1000}
    if window == "post-flash":
        goals["ping"] = {"p99": 1000}
    if window == "eps-reads":
        goals["query"] = {"p99": 1000}
    return goals


def evaluate(window, results):
    """Keep behavioral failures separate from proposed engineering targets."""
    if results.get("observation") != "complete" or results.get("differences"):
        return {"status": "unverified"}
    if window.startswith("smoke"):
        return {"status": "small_tree"}
    channels = results.get("summary", {}).get("channels", {})
    goals = goals_ms(window)
    exceeded = []
    small_samples = []
    for name, limits in goals.items():
        sample = results.get("ping", {}) if name == "ping" else channels.get(name, {})
        times = sample.get("total_ms", {})
        if (
            not times.get("n")
            or times["n"] != sample.get("planned")
            or sample.get("outcomes") != {"ok": times["n"]}
        ):
            return {"status": "unverified", "missing": name}
        if times["n"] < 100:
            small_samples.append(name)
        for q, limit in limits.items():
            if times[q] > limit:
                exceeded.append(
                    dict(channel=name, quantile=q, limit_ms=limit, observed_ms=times[q])
                )
    return {
        "status": "missed" if exceeded else "met",
        "exceeded": exceeded,
        "under_100_samples": small_samples,
        "goals_ms": goals,
    }


def read(run, name):
    path = run / name
    return json.loads(path.read_bytes()) if path.exists() else {}


def resource_summary(run):
    path = run / "replay-resources.jsonl"
    if not path.is_file():
        return {"samples": 0}
    rows = [json.loads(line) for line in path.read_text().splitlines()]
    if not rows:
        return {"samples": 0}
    gaps = [b["at"] - a["at"] for a, b in zip(rows, rows[1:])]
    span = rows[-1]["at"] - rows[0]["at"]
    return dict(
        samples=len(rows),
        span_s=round(span, 3),
        max_gap_s=round(max(gaps, default=0), 3),
        peak_rss_bytes=max(
            sum(p["rss_bytes"] for p in row["processes"]) for row in rows
        ),
        clock_delta_ms={
            clock: round(1000 * (rows[-1][clock] - rows[0][clock] - span), 3)
            for clock in ("utc", "raw", "adjusted")
            if clock in rows[-1] and clock in rows[0]
        },
    )


def summary(run):
    report = read(run, "report.json")
    if report.get("case_id") != "CAP-005":
        raise ValueError("Expected a CAP-005 run directory")
    config = read(run, "environment.json")
    window = config.get("window", "unknown")
    variant = config.get("variant", "unknown")
    level = config.get("level", "unknown")
    machine = config.get("environment", {})
    results = read(run, "reconciliation.json")
    replay = read(run, "replay-cleanup.json")
    ping = read(run, "ping-cleanup.json")
    cleanup = dict(
        server=bool(
            report.get("cleanup", {}).get("port_free")
            and report["cleanup"].get("exit_expected")
            and not report["cleanup"].get("forced")
        ),
        replay=bool(
            replay.get("port_free")
            and replay.get("fixture_closed")
            and not replay.get("forced")
            and replay.get("returncode") == 0
        ),
    )
    if window in ("post-flash", "smoke"):
        cleanup["ping"] = ping.get("returncode") == 0
    outcome = evaluate(window, results)
    if not all(cleanup.values()) or report["result"] != "passed":
        outcome = {"status": "unverified"}
    command = [
        f"SCENARIO_REPLAY_WINDOW={window}",
        f"SCENARIO_REPLAY_VARIANT={variant}",
        f"SCENARIO_REPLAY_LEVEL={level}",
    ]
    backend = machine.get("logging_backend") or {}
    logging_args = (
        ["--group", "replay-log"] if backend.get("name") == "LoguruBackend" else []
    )
    if config.get("fault"):
        command.append("SCENARIO_REPLAY_FAULT=" + config["fault"])
    result = dict(
        command=shlex.join(
            [
                "env",
                "-u",
                "SCENARIO_REPLAY_FAULT",
                *command,
                "uv",
                "run",
                "--locked",
                *logging_args,
                "python",
                "-B",
                "run.py",
                "run",
                "CAP-005",
                "--profile",
                "local",
            ]
        ),
        run=report["run_id"],
        result=report["result"],
        window=window,
        level=level,
        variant=variant,
        source=config.get("source"),
        fault=config.get("fault"),
        versions={
            k: machine.get(k)
            for k in (
                "suite",
                "takler",
                "versions",
                "native_sha256",
                "service_api",
                "python",
                "replay_sha256",
                "takler_sha256",
                "lock_sha256",
                "logging_backend",
                "clock",
            )
        },
        background_annotated=machine.get("background", "unknown") != "unknown",
        inputs=read(run, "inputs.json"),
        resources=resource_summary(run),
        cleanup=cleanup,
        performance=outcome,
        observation=results.get("observation", "missing"),
        difference_ids=list(
            dict.fromkeys(d["id"] for d in results.get("differences", []))
        ),
        differences=[
            dict(
                id=d["id"],
                actor=d.get("actor"),
                field=d.get("field"),
                stage=d.get("stage", "operation"),
            )
            for d in results.get("differences", [])
        ],
        **{
            k: results.get(k)
            for k in (
                "balance",
                "matched",
                "timing",
                "reads",
                "uncovered",
                "summary",
                "peak",
                "ping",
                "force",
            )
        },
    )
    requeue = results.get("requeue")
    if requeue and requeue["sent"] is not None:
        result["requeue"] = dict(
            outcome=requeue["outcome"],
            start_relative_to_peak_ms=round(
                1000 * (requeue["sent"] - requeue["due"]) - 50, 3
            ),
            duration_ms=round(1000 * (requeue["finished"] - requeue["sent"]), 3),
        )
    save = results.get("checkpoint")
    if save:
        result["checkpoint"] = dict(
            version=save["version"],
            bytes=save.get("bytes"),
            verified_receipts=save.get("verified_receipts"),
            verified_tasks=save.get("verified_tasks"),
            verified_events=save.get("verified_events"),
            confirmed_children=save.get("confirmed_children"),
            ambiguous_children=save.get("ambiguous_children"),
            precision=save.get("precision", "estimated"),
            window_offsets_s=save.get("window_offsets_s"),
            offsets_ms={
                key: round((save[key] - save["start"]) * 1000, 3)
                for key in ("pinned", "prepared", "published")
                if key in save
            },
            duration_ms=round((save["end"] - save["start"]) * 1000, 3),
            groups={key: group["latency"] for key, group in save["groups"].items()},
        )
    return result


def compare(rows):
    """Pair by round and workload. A warmup never counts as a measured result."""
    measured = [row for row in rows if not row["warmup"]]
    pairs = []
    for item in measured:
        if item["variant"] == "base":
            continue
        base = next(
            (
                r
                for r in measured
                if r["window"] == item["window"]
                and r["variant"] == "base"
                and r["round"] == item["round"]
                and r["level"] == item["level"]
            ),
            None,
        )
        if not base:
            continue

        def metrics(row):
            stats = (row.get("summary") or {}).get("channels", {})
            return {
                name: stat["total_ms"]
                for name, stat in {**stats, "ping": row.get("ping")}.items()
                if stat and "total_ms" in stat
            }

        pairs.append(
            dict(
                round=item["round"],
                variant=item["variant"],
                base_run=base["run"],
                control_run=item["run"],
                base_ms=metrics(base),
                control_ms=metrics(item),
            )
        )
    overlaps = sum(
        r.get("checkpoint", {}).get("groups", {}).get("overlap", {}).get("sent", 0) > 0
        and r["performance"]["status"] != "unverified"
        for r in measured
        if r["variant"] == "checkpoint"
    )
    return dict(trials=rows, pairs=pairs, observed_checkpoint_windows=overlaps)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("run", type=Path)
    print(json.dumps(summary(parser.parse_args().run), indent=2))


if __name__ == "__main__":
    main()
