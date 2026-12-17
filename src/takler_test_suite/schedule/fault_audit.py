"""Check fault outcomes independently of the live scheduler and its executor."""

from collections import Counter

from .audit import one, require, token
from .burst_audit import capacity


def recovery(data, paths):
    stages = data["stages"]
    service = data["service"]
    final = service["final"]
    saved = stages["save"]
    restored = data["recovered"]
    summary = restored["summary"]
    require(
        not saved["flag"]
        and saved["version"] == stages["drained"]["version"] < final["version"]
        and saved["start"]
        <= saved["pinned"]
        <= saved["prepared"]
        <= saved["published"]
        <= saved["end"]
        and saved["saved_at"] == summary["saved_at"]
        and summary["source"] == "primary"
        and not summary["fallback"]
        and restored["private"],
        "checkpoint",
        "save or recovery source",
    )
    require(
        restored["pid"] != data["ready"]["pid"]
        and service["end"]["ns"] <= restored["start"] < restored["end"]
        and restored["status"] == summary["effective_status"] == "halted"
        and restored["causes"] == ["recovery"]
        and not restored["unexpected"]
        and not restored["counts"].get("authorized"),
        "checkpoint",
        "restart gate",
    )
    expected = [paths[1], *paths[21:37]]
    require(
        summary["node_count"] + 1 == final["count"]
        and summary["flow_count"] == len(data["ready"]["flows"])
        and summary["in_flight_count"]
        == len(expected)
        == data["plan"]["fault"]["in_flight"]
        and restored["credentials"] == sorted(expected)
        and sorted(
            p
            for p, t in final["tasks"].items()
            if t["status"] in ("active", "submitted")
        )
        == sorted(expected),
        "checkpoint",
        "in-flight attempts",
    )
    for key in ("tasks", "limits", "count"):
        require(
            final[key] == restored["final"][key] == stages["drained"][key],
            "checkpoint",
            "restored " + key,
        )


def stages_and_controls(data, paths, samples, measure):
    stages = data["stages"]
    service = data["service"]
    ready = data["ready"]
    previous = service["start"]["ns"]
    for name, pending, running in (
        ("reject", 0, 0),
        ("lost", 0, 0),
        ("waiting", 18, 16),
        ("requeued", 19, 16),
        ("resumed", 0, 0),
        ("before_replace", 1, 1),
        ("replaced", 0, 0),
        ("stopping", 17, 16),
        ("stopped", 16, 16),
        ("drained", 0, 0),
    ):
        state = stages[name]
        cap = state["capacity"]
        require(
            previous <= cap["ns"] <= state["ns"] <= service["end"]["ns"]
            and cap["pending"] == pending
            and cap["running"] == cap["open_commands"] == running
            and cap["permits"] == 16 - running
            and cap["queued"] == pending - running
            and not any(cap[k] for k in ("listeners", "cached", "overflow", "flows")),
            name,
            "command occupancy",
        )
        previous = state["ns"]
        pools = {k: v for k, v in state["limits"].items() if v}
        require(
            pools
            == {
                "f000": [
                    dict(name="declined", limit=1, value=0),
                    dict(name="remote", limit=1, value=int(name != "reject")),
                ]
            },
            name,
            "business limit",
        )
        if name != "reject":
            require(
                state["tasks"][paths[1]] == service["final"]["tasks"][paths[1]],
                name,
                "unknown attempt changed",
            )
    require(
        stages["stopping"]["ns"] <= stages["stop"]["ns"] <= stages["stopped"]["ns"],
        "shutdown",
        "stop order",
    )
    require(
        stages["waiting"]["tasks"][paths[18]]["status"] == "submitted"
        and stages["requeued"]["tasks"][paths[18]]["suspended"]
        and stages["stopping"]["tasks"][paths[37]]["status"] == "submitted"
        and stages["stopped"]["tasks"][paths[37]]["status"] == "aborted",
        "shutdown",
        "pending command was not revoked",
    )

    gates = ready["paths"][:5]
    expected = []
    for gate in range(5):
        expected.extend((kind, gates[gate]) for kind in ("event", "done"))
        if gate == 2:
            expected.extend([("suspend", paths[18]), ("requeue", paths[19])])
        if gate == 3:
            expected.extend([("suspend", "/f011"), ("replace", "/f011")])
    ops = data["operations"]
    require(
        [(op["kind"], op["path"]) for op in ops] == expected,
        "controls",
        "control order",
    )
    previous = service["start"]["ns"]
    times = {}
    for op in ops:
        kind, path = op["kind"], op["path"]
        require(
            not op["flag"]
            and previous <= op["sent"] <= op["ack"] <= service["end"]["ns"],
            kind,
            "control result",
        )
        previous = op["ack"]
        if path in gates:
            actor = gates.index(path)
            node = service["final"]["tasks"][path]
            require(
                op["actor"] == actor
                and op["attempt"] == ready["attempts"][actor] == node["attempt"]
                and node["status"] == "complete"
                and node["events"] == [dict(name="e0", value=True)],
                actor,
                "gate identity or result",
            )
        if measure and kind != "replace":
            times[kind, path] = one(
                [
                    s[0]
                    for s in samples[token(path), "applied"]
                    if op["sent"] <= s[0] <= op["ack"]
                ],
                kind,
                "effective action",
            )
    require(
        stages["waiting"]["ns"]
        <= ops[6]["sent"]
        <= ops[7]["ack"]
        <= stages["requeued"]["ns"]
        and stages["before_replace"]["ns"]
        <= ops[11]["sent"]
        <= ops[11]["ack"]
        <= stages["replaced"]["ns"],
        "controls",
        "fault injection order",
    )
    return times


def reports(data, paths, attempts):
    stages = data["stages"]
    stale = {19: stages["waiting"]["tasks"][paths[19]]["attempt"], 20: attempts[20]}
    expected = Counter(
        [(i, k, False) for i in (*range(2, 18), 19, 20) for k in ("init", "done")]
    )
    expected.update([(i, "done", True) for i in stale])
    actual = data["reports"]
    require(
        Counter((r["id"], r["kind"], r["stale"]) for r in actual) == expected,
        "reports",
        "report count",
    )
    clocks = {}
    for report in actual:
        i = report["id"]
        old = report["stale"]
        require(
            report["path"] == paths[i]
            and report["attempt"] == (stale[i] if old else attempts[i])
            and report["flag"] == (32 if old else 0)
            and report["sent"] <= report["ack"],
            i,
            "stale result or report identity",
        )
        if old:
            threshold = (
                stages["requeued"]["ns"] if i == 19 else data["operations"][11]["ack"]
            )
            require(report["sent"] >= threshold, i, "early stale report")
        else:
            clocks[i, report["kind"]] = report
    return clocks


def verify(data, samples, measure):
    spec = data["plan"]["fault"]
    ready = data["ready"]
    paths = ready["paths"][5:]
    service = data["service"]
    final = service["final"]["tasks"]
    stages = data["stages"]
    recovery(data, paths)
    times = stages_and_controls(data, paths, samples, measure)
    attempts = [final[p]["attempt"] for p in paths]
    attempts[20] = stages["before_replace"]["tasks"][paths[20]]["attempt"]
    old = stages["waiting"]["tasks"][paths[19]]["attempt"]
    identities = [*ready["attempts"], *attempts, old]
    require(
        all(identities)
        and len(set(identities)) == len(identities)
        and stages["requeued"]["tasks"][paths[19]]["attempt"] == attempts[19],
        "attempts",
        "reused identity",
    )
    clocks = reports(data, paths, attempts)
    require(
        len(data["commands"]) == spec["spawned"]
        and len(data["receipts"]) == spec["received"],
        "external",
        "unexpected launch or receipt count",
    )
    if measure:
        capacity(service["samples"], dict(running=16, pending=128))
        totals = Counter(s[1] for s in service["samples"])
        for kind, count in dict(
            reserved=39,
            authorized=39,
            enqueued=39,
            submitted=39,
            spawned=36,
            exited=36,
            slot_free=39,
            limit_free=1,
            abort=3,
            init=18,
            complete=23,
        ).items():
            require(totals[kind] == count, kind, "fault sample count")
    results = []
    for row, path in zip(data["plan"]["rows"], paths, strict=True):
        i = row["id"]
        role = row["position"]
        node = final[path]
        gen = ready["generations"][i + 5]
        if role == "replace":
            require(
                node["generation"] != gen
                and node["status"] == "queued"
                and not node["tries"]
                and not node["attempt"]
                and node == stages["replaced"]["tasks"][path],
                i,
                "replacement polluted",
            )
            node = stages["before_replace"]["tasks"][path]
        status = {
            "reject": "aborted",
            "lost": "submitted",
            "pause": "aborted",
            "flight": "submitted",
            "stop": "aborted",
        }.get(role, "complete")
        require(
            node["status"] == status
            and node["unknown"] == (role == "lost")
            and node["aborted"] == (status == "aborted")
            and node["suspended"] == (role == "pause")
            and node["generation"] == gen
            and node["tries"] == 1,
            i,
            "fault state",
        )
        commands = [c for c in data["commands"] if c["id"] == i]
        receipts = [c for c in data["receipts"] if c["id"] == i]
        require(
            len(commands) == row["launches"]
            and len(receipts) == int(bool(commands) and role != "reject"),
            i,
            "external outcome",
        )
        for c in commands + receipts:
            require(
                c["path"] == path
                and c["generation"] == gen
                and c["attempt"] == attempts[i]
                and c["tries"] == 1,
                i,
                "executor identity",
            )
        if commands:
            c = commands[0]
            outcome = {"reject": "reject", "lost": "lost", "replace": "late"}.get(
                role, "ok"
            )
            accepted = receipts[0]["accepted"] if receipts else None
            require(
                c["outcome"] == outcome
                and c["rendered"]
                <= c["arrived"]
                <= (accepted or c["arrived"])
                <= c["released"],
                i,
                "command outcome or clock",
            )
            if role == "replace":
                require(
                    accepted <= clocks[i, "init"]["sent"]
                    and c["released"] >= data["operations"][11]["ack"],
                    i,
                    "late wrapper",
                )
            if role == "flight":
                require(
                    accepted
                    <= stages["stopping"]["ns"]
                    <= stages["stopped"]["ns"]
                    <= c["released"],
                    i,
                    "exit overlap",
                )
        if not measure:
            continue
        key = token(path)
        for kind in (
            "checked",
            "reserved",
            "authorized",
            "enqueued",
            "submitted",
            "slot_free",
        ):
            require(
                len(samples[key, kind]) == row["authorizations"], i, kind + " count"
            )
        for n, auth in enumerate(samples[key, "authorized"]):
            superseded = role == "requeue" and n == 0
            attempt = old if superseded else attempts[i]
            start = (
                times["requeue", path]
                if n
                else times["event", ready["paths"][row["actor"]]]
            )
            instants = {}
            for kind in (
                "checked",
                "reserved",
                "authorized",
                "enqueued",
                "submitted",
                "slot_free",
            ):
                ns, _, _, a, g, _ = samples[key, kind][n]
                if kind in ("authorized", "enqueued", "submitted"):
                    require(
                        (a, g) == (token(attempt), token(gen)), i, kind + " identity"
                    )
                instants[kind] = ns
            order = list(instants.values())
            require(
                auth[5] == 1 and start <= order[0] and order == sorted(order),
                i,
                "authorization sequence",
            )
            if commands and not superseded:
                for kind in ("spawned", "exited"):
                    ns, _, _, a, g, _ = one(samples[key, kind], i, kind)
                    require(
                        (a, g) == (token(attempt), token(gen)), i, kind + " identity"
                    )
                    instants[kind] = ns
                require(
                    instants["submitted"]
                    <= instants["spawned"]
                    <= c["rendered"]
                    <= c["released"]
                    <= instants["exited"]
                    <= instants["slot_free"],
                    i,
                    "command lifetime",
                )
                instants["accepted"] = accepted
                if (i, "init") in clocks:
                    previous = accepted
                    for action, kind in (("init", "init"), ("done", "complete")):
                        report = clocks[i, action]
                        ns, _, _, a, g, _ = one(samples[key, kind], i, kind)
                        require(
                            (a, g) == (token(attempt), token(gen))
                            and previous <= report["sent"] <= ns <= report["ack"],
                            i,
                            "accepted child report",
                        )
                        previous = report["ack"]
                        instants[kind] = ns
            if status == "aborted":
                ns, _, _, a, g, _ = one(samples[key, "abort"], i, "abort")
                require(
                    (a, g) == (token(attempt), token(gen))
                    and instants["submitted"] <= ns <= instants["slot_free"],
                    i,
                    "abort identity",
                )
            results.append(
                dict(
                    id=i,
                    execution=n,
                    position=role,
                    kind="event" if not n else "requeue",
                    ready=start,
                    latency_ms=(auth[0] - start) / 1e6,
                    outcome="superseded"
                    if superseded
                    else "unknown"
                    if role == "lost"
                    else status,
                    **instants,
                )
            )
    return results


def outcomes(data):
    """Publish aggregate counts only. The original identities stay private."""
    state = data["service"]
    commands = data["commands"]
    expected = data["plan"]["fault"]
    actual = dict(
        authorized=state["counts"].get("authorized", 0),
        spawned=len(commands),
        received=len(data["receipts"]),
        rejected=sum(c["outcome"] == "reject" for c in commands),
        unknown=sum(node["unknown"] for node in state["final"]["tasks"].values()),
        skipped=state["counts"].get("authorized", 0) - len(commands),
        stale=sum(r["flag"] == 32 for r in data["reports"]),
        in_flight=data["recovered"]["summary"]["in_flight_count"],
    )
    return dict(
        expected={k: expected[k] for k in actual},
        actual=actual,
        unexpected=sum(abs(n - expected[k]) for k, n in actual.items()),
    )
