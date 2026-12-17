"""Score one new-process trial from the underlying records, never matched.json."""

from collections import Counter
from datetime import datetime
import re

from .audit import Difference, distribution, read, reconcile, require
from .evidence import (
    Incomplete,
    cleanup,
    clocks,
    identity,
    idle,
    need,
    probe_evidence,
    read_json,
    resources,
    service_log,
    samples,
)
from .fault_audit import outcomes
from .metrics import groups, latency_rows, performance, responses, shell_capacity
from .plan import fingerprint, inputs

RUN_ID = re.compile(r"cap-006-[a-z0-9_]{8}")


def assess(path, item, machine=None, status=0):
    window = item["window"]
    config = inputs(window)
    trial = dict(
        **item,
        run="",
        expected=config.get("fault", {}).get("authorized", len(config["rows"])),
        targets=len(config["rows"]),
        input_sha256=fingerprint(config),
        behavior="unverified",
        evidence="unverified",
        performance="unverified",
        result="unverified",
        cleanup=False,
    )
    tables = {}
    stage = "manifest"
    try:
        report = read_json(path, "report")
        ready = read_json(path, "ready")
        need(
            report["case_id"] == "CAP-006"
            and report["profile"] == "local"
            and report["client"] == "python"
            and report["transport"] == "grpc"
            and RUN_ID.fullmatch(path.name)
            and report["run_id"] == path.name,
            "run identity",
        )
        trial.update(
            run=path.name,
            started_at=datetime.fromisoformat(report["started_at"]).isoformat(),
            ended_at=datetime.fromisoformat(report["ended_at"]).isoformat(),
        )
        stage = "cleanup"
        cleanup(path, report, ready, window)
        trial["cleanup"] = True
        stage = "environment"
        actual = read_json(path, "environment")
        need(machine is None or machine == actual, "environment changed")
        identity(actual, ready)
        trial.update(
            suite=actual["suite"]["commit"],
            takler=actual["takler"]["commit"],
            binary=actual["native_sha256"],
            api=int(actual["service_api"]),
            clock=actual["clock"],
        )
        data = read(path)
        need(
            data["plan"] == config and ready["plan"] == trial["input_sha256"],
            "plan changed",
        )
        stage = "records"
        service = data["service"]
        counts = samples(service)
        trial.update(
            authorized=counts["authorized"],
            received=len(data["receipts"]),
            inputs=len(data["operations"]),
            reports=len(data["reports"]),
            nodes=service["final"]["count"],
            references=ready["references"],
            dropped=service["dropped"],
            slices=counts["slices"],
            visits=counts["visits"],
            ticks=counts["tick"],
            notified=counts["notified"],
            picked=counts["picked"],
            locked_ms=counts["locked_ns"] / 1e6,
            max_lock_ms=counts["max_locked_ns"] / 1e6,
            calls=service["calls"],
        )
        trial.update(clocks(data, read_json(path, "boundaries")))
        trial.update(resources(path, data))
        need(
            set(service["calendars"]) == set(ready["flows"])
            and all(c["last_real_time"] for c in service["calendars"].values()),
            "calendar evidence",
        )
        if window == "mixed":
            probe_evidence(path, data)
        stage = "log"
        service_log(path, data)
        stage = "accounting"
        rows = list(latency_rows(data, reconcile(data)))
        if window == "idle":
            idle(data, counts)
        if "burst" in config:
            tables["capacity"] = [shell_capacity(data, rows, counts)]
        if window == "faults":
            observed = outcomes(data)
            require(not observed["unexpected"], "faults", "unexpected fault count")
            rec = data["recovered"]
            tables["faults"] = [
                dict(
                    **observed["actual"],
                    unexpected=observed["unexpected"],
                    recovery_ms=(rec["end"] - rec["start"]) / 1e6,
                    requeue_ms=(
                        data["operations"][7]["ack"] - data["operations"][7]["sent"]
                    )
                    / 1e6,
                    replace_ms=(
                        data["operations"][11]["ack"] - data["operations"][11]["sent"]
                    )
                    / 1e6,
                )
            ]
        stage = "runner"
        require(
            report["result"] == "passed" and status == 0,
            "runner",
            "trial execution failed",
        )
        checks = report["checks"]
        latency = distribution(r["latency_ms"] for r in rows)
        need(
            checks["measured"]
            and checks["mode"] == ready["mode"]
            and checks["plan"] == ready["plan"]
            and checks["authorized"] == counts["authorized"] == len(rows)
            and checks["received"] == len(data["receipts"])
            and checks["latency_ms"] == latency
            and not checks["dropped"],
            "runner summary mismatch",
        )
        if window == "faults":
            need(checks["faults"] == observed, "fault totals mismatch")
        trial.update(
            behavior="pass",
            matched=len(rows),
            within_second=sum(r["latency_ms"] <= 1000 for r in rows),
            phases=len({r["phase"] for r in rows if "phase" in r}),
            worst_id=max(rows, key=lambda r: r["latency_ms"])["id"] if rows else None,
            **{k + "_ms": v for k, v in latency.items() if k != "n"},
        )
        tables["latency"] = rows
        tables["groups"] = list(groups(rows))
        stage = "thresholds"
        ok = performance(window, rows)
        if window == "mixed":
            passed, tables["service"] = responses(data)
            ok &= passed
        trial.update(
            evidence="pass",
            performance="pass" if ok else "fail",
            result="pass" if ok else "fail",
            problem="" if ok else "thresholds",
        )
    except Difference as error:
        trial.update(behavior="fail", result="fail", problem=stage)
        if isinstance(error.item, int):
            trial["first_difference"] = error.item
    except (
        OSError,
        KeyError,
        TypeError,
        ValueError,
        IndexError,
        OverflowError,
        ZeroDivisionError,
    ) as error:
        trial["problem"] = stage
        if isinstance(error, Incomplete):
            trial["problem"] = str(error)
        if status or ("report" in locals() and report.get("result") == "failed"):
            trial.update(behavior="fail", result="fail")
    if trial["evidence"] != "pass":
        tables.clear()
    return trial, tables


def verdict(rows, planned):
    totals = Counter(r["result"] for r in rows)
    complete = (
        len(rows) == len(planned)
        and all(r["run"] for r in rows)
        and len({r["run"] for r in rows}) == len(planned)
        and all(
            all(row[k] == item[k] for k in ("window", "round", "warmup"))
            for row, item in zip(rows, planned)
        )
    )
    result = "unverified"
    if totals["fail"]:
        result = "fail"
    elif complete and totals["pass"] == len(planned):
        result = "pass"
    return dict(
        result=result,
        complete=complete,
        planned=len(planned),
        executed=sum(bool(r["run"]) for r in rows),
        warmups=sum(r["warmup"] for r in rows if r["run"]),
        passed=totals["pass"],
        failed=totals["fail"],
        unverified=len(planned) - totals["pass"] - totals["fail"],
        trials=rows,
    )
