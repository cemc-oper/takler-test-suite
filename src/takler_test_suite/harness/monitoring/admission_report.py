"""Reconcile the service's native applied samples and export only safe metrics."""

import argparse
from collections import Counter
import csv
import json
from pathlib import Path
import sys

from ...full_monitor.admission import execute, plan
from ...schedule.audit import token
from .evidence import Sample, Version, distribution, freshness, require


def applied(meters, native, commits):
    require(len(native) == len(meters) == len(commits) == 600, "meter sample count")
    costs = []
    for i, (stamp, receipt, publication) in enumerate(
        zip(native, meters, commits, strict=True)
    ):
        require(
            receipt["planned"]
            <= receipt["sent"]
            <= stamp
            <= publication["ns"]
            <= receipt["ack"]
            and receipt["value"] == publication["meter"] == i + 1,
            "wrong applied sample",
        )
        costs.append(stamp - receipt["planned"])
    return distribution(costs)


def check_installations(directory, receipts, background, references, commits):
    """Also compare against the executor and actual writes, outside both projections."""
    expected = {r["path"].encode(): r for r in receipts}
    key = background["path"].encode()
    require(
        len(expected) == len(receipts) == 516 and key not in expected,
        "executor coverage",
    )
    amounts = []
    for phase, pin in zip(("V", "W", "X", "end"), references, strict=True):
        amount = max((r["meter"] for r in commits if r["ns"] <= pin["ns"]), default=0)
        amounts.append(amount)
        wanted = set(expected) | {key}
        with (directory / f"installed-{phase}.ndjson").open("rb") as stream:
            for line in stream:
                # This frozen tree has ASCII names without quotes or escapes.
                if not line.startswith(b'["put",["'):
                    continue
                path = line.split(b'"', 4)[3]
                if path not in wanted:
                    continue
                wanted.remove(path)
                _, record, _, _ = json.loads(line)
                summary, runtime = record[3], record[4][2]
                status, suspended, generation, attempt = summary[3:]
                require(not suspended, "unexpected suspension")
                if path == key:
                    require(
                        status == "active"
                        and attempt == background["attempt"]
                        and generation == background["generation"]
                        and runtime[16] == {"progress": amount}
                        and runtime[11]
                        == [
                            dict(
                                name="progress",
                                min_value=0,
                                max_value=1000,
                                value=amount,
                            )
                        ],
                        "installed meter or identity",
                    )
                    continue
                external = expected[path]
                require(generation == external["generation"], "executor generation")
                if phase == "V" or status == "queued":
                    require(
                        phase != "end"
                        and status == "queued"
                        and attempt is None
                        and runtime[3] == 0,
                        "premature or missing execution",
                    )
                else:
                    require(
                        attempt == external["attempt"]
                        and runtime[3] == external["tries"] == 1
                        and status in {"submitted", "active", "complete"}
                        and (phase != "end" or status == "complete"),
                        "executor attempt or terminal status",
                    )
        require(not wanted, "missing execution targets")
    require(
        0 == amounts[0] < amounts[1] < amounts[2] < amounts[3] == 600,
        "no intermediate values",
    )
    return amounts


def summarize(directory, item, checks, resources):
    def read(name):
        return json.loads((directory / (name + ".json")).read_text())

    reader = read("reader")
    events = [r for r in reader if r["kind"] == "installed"]
    opened = events[0]["begin"]
    references = read("reference")
    published = read("published")
    ready = read("ready")
    service = read("service")
    response = read("wire-samples")
    counts = Counter(row[0] for row in response)
    require(
        counts
        == dict(
            capabilities=1,
            open=1,
            page=sum(r["pages"] for r in events),
            ack=4,
            poll=3,
            close=1,
        ),
        "missing or repeated batch",
    )
    require(
        reader[-1]["kind"] == "closed"
        and reader[-1]["bytes"] == sum(s[-1] for s in response)
        and reader[-1]["calls"] == len(response)
        and reader[-1]["ns"] <= service["end"]["ns"],
        "missing close or incomplete wire trace",
    )
    require(
        ready["session_id"] == events[0]["session_id"]
        and ready["background"]["path"] not in ready["paths"],
        "background overlap",
    )
    amounts = check_installations(
        directory,
        read("receipts"),
        ready["background"],
        references,
        [r for r in published if r["meter"] is not None],
    )
    key = token(ready["background"]["path"])
    native = [s[0] for s in service["samples"] if s[1] == "applied" and s[2] == key]
    effective = applied(
        read("meters"), native, [r for r in published if r["meter"] is not None]
    )
    require(
        events[2]["confirmed"] < native[-1]
        and any(references[1]["ns"] < t < references[2]["ns"] for t in native),
        "write interleaving",
    )
    require(
        all(
            events[0]["first"] < row["applied"] < events[0]["last"]
            for row in read("matched")
        ),
        "late trigger",
    )
    service_id = ready["session_id"]
    selection = references[0]["selection_hash"]

    def sample(row, installed=False):
        return Sample(
            service_id,
            selection,
            Version(*row["target"]),
            row["installed"] if installed else row["ns"],
            reader=row["monitor_id"] if installed else "",
        )

    lag = freshness(
        sample(references[0]),
        list(map(sample, published)),
        [sample(row, True) for row in events],
    )
    release = read("history").get("release")
    held = next((r for r in reader if r["kind"] == "held"), None)
    require(
        bool(held) == bool(release) == (item["mode"] == "held"), "unexpected barrier"
    )
    row = dict(
        mode=item["mode"],
        round=item["round"],
        warmup=int(item["warmup"]),
        nodes=checks["nodes"],
        pages=checks["pages"],
        receipts=checks["receipts"],
        callbacks=checks["callbacks"],
        meters=len(native),
        requests=len(response),
        response_bytes=reader[-1]["bytes"],
        tree_during=checks["revisions"],
        scheduler=checks["scheduler"],
        extra_meter=checks["meter"],
        crossed=int(checks["crossed"]),
        barrier_ms=round((release["ns"] - held["ns"]) / 1e6, 3) if held else 0,
        changes=len(published),
        backlog=lag["backlog"],
        catch_up_ms=round(lag["catch_up_ns"] / 1e6, 3),
        first_ms=round((events[0]["first"] - opened) / 1e6, 3),
        last_ms=round((events[0]["last"] - opened) / 1e6, 3),
        last_meter_ms=round((native[-1] - opened) / 1e6, 3),
        reader_peak_kib=reader[-1]["peak_kib"],
        server_peak_kib=service["end"]["rss_kib"],
        service_cpu_ms=round(
            (service["end"]["cpu_ns"] - service["start"]["cpu_ns"]) / 1e6, 3
        ),
        **resources,
    )
    row["meter_at_W"], row["meter_at_X"] = amounts[1:3]
    for k in ("p50", "p95", "p99", "maximum"):
        row[f"applied_{k}_ms"] = round(effective[k] / 1e6, 3)
    for event, pin in zip(events, references, strict=True):
        name = event["phase"]
        row[name + "_tree"], row[name + "_observation"] = pin["target"]
        for when, timestamp in [
            ("pin", pin["ns"]),
            ("install", event["installed"]),
            ("ack", event["confirmed"]),
        ]:
            row[f"{name}_{when}_ms"] = round((timestamp - opened) / 1e6, 3)
    return row


def export(root):
    execute(root, offline=True)
    summary = json.loads((root / "summary.json").read_text())
    rows = []
    for index, (item, result) in enumerate(zip(plan(), summary, strict=True)):
        (directory,) = (root / f"{index:02}-{item['mode']}").glob("cap-007-*")
        rows.append(summarize(directory, item, result["checks"], result["resources"]))
    return rows


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--runs-dir", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    rows = export(args.runs_dir)
    with args.output.open("x", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=rows[0].keys(), lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)
    print(f"{len(rows)} verified trials", file=sys.stderr)


if __name__ == "__main__":
    main()
