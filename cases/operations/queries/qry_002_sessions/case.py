"""QRY-002：增量、长会话与重连。

用长时间运行的查询会话验证增量同步、摘要续页过期和视图重建。
增量须反映任务状态和 attempt，旧续页过期后持续轮询的会话仍须可用。
重连须保留收敛结果，替换流程后客户端须收到失效信号并重建视图。
"""

import time
from datetime import datetime

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.harness.online import write_definition
from takler_test_suite.harness.probe import Probe
from takler_test_suite.harness.runtime import require


def build_flow(jobs):
    flow = jobs.flow("session")
    jobs.task(flow, "producer")
    downstream = jobs.task(flow, "downstream", "/session/producer == complete")
    # Complete is committed before the child CLI and its parent shell exit.
    # Observe the real submission separately before admitting the second shell.
    downstream.add_parameter(
        "TAKLER_SHELL_JOB_CMD",
        "timeout --foreground 60s bash -c "
        '\'until test -f "$1/start-next"; do test ! -f "$1/stop" || exit 1; sleep 0.02; done\' '
        "_ {{ SCENARIO_DATA_SHELL }} && "
        "{{ TAKLER_JOB | shquote }} 1> {{ TAKLER_JOBOUT | shquote }} 2>&1",
    )
    dormant = flow.add_container("dormant")
    for index in range(2100):
        dormant.add_task(f"item{index:04}")
    return flow


# The v1 service retains this snapshot for 120 seconds from capture.
# Measuring from receipt gives a lower bound on its age, even after a UTC step.
PAGE_RETENTION_SECONDS = 120
EXPIRY_MARGIN_SECONDS = 2


def check_expiry(evidence, probe, first, received, producer, downstream):
    deadline = received + PAGE_RETENTION_SECONDS + EXPIRY_MARGIN_SECONDS
    polls = []
    while time.monotonic() < deadline:
        continued = probe.ok("since")
        require(
            continued["nodes"][producer]["status"] == "complete"
            and continued["nodes"][downstream]["status"] == "complete",
            "Long session lost completed states",
        )
        age = time.monotonic() - received
        polls.append(
            {
                "at_epoch": time.time(),
                "elapsed_since_receipt_s": age,
                "revision": continued["revision"],
                "query_id": continued["query_id"],
            }
        )
        evidence.record(
            "session_lease_poll",
            revision=continued["revision"],
            original_page_expires_at=first["expires_at"],
            elapsed_since_receipt_s=age,
        )
        time.sleep(min(10, max(0, deadline - time.monotonic())))

    require(polls, "No evidence of session renewal before the expiry check")
    age = time.monotonic() - received
    expired = probe.ok(
        "raw",
        document={
            "kind": "page_request",
            "schema_version": 1,
            "scope_path": "/session",
            "field_groups": ["summary"],
            "cursor": first["next_cursor"],
        },
    )
    evidence.record(
        "session_expiry",
        elapsed_since_receipt_s=age,
        original_page_expires_at=first["expires_at"],
        response_kind=expired["kind"],
        code=expired.get("code"),
    )
    require(
        expired["kind"] == "error" and expired.get("code") == "snapshot_expired",
        "Expected snapshot_expired after the original page retention period",
    )
    return polls, expired


def run(evidence, service):
    with Jobs(evidence, service) as jobs, Probe(evidence, service) as probe:
        flow = build_flow(jobs)
        jobs.load(flow, begin=False)
        service.client("suspend", "/session/dormant")
        service.client("suspend", "/session/producer")
        service.client("begin", "session")

        first = probe.ok(
            "raw",
            document={
                "kind": "page_request",
                "schema_version": 1,
                "scope_path": "/session",
                "field_groups": ["summary"],
            },
        )
        received = time.monotonic()
        require(
            first["next_cursor"], "Need a real continuation cursor for expiry check"
        )
        initial = probe.ok("summary", scope="/session")
        unchanged = probe.ok("since")
        require(
            initial["nodes"] == unchanged["nodes"]
            and initial["revision"] == unchanged["revision"],
            "Unchanged since altered summary",
        )

        service.client("resume", "/session/producer")
        producer, downstream = "/session/producer", "/session/downstream"
        active = jobs.phase(
            "producer-active", {producer: "active", downstream: "queued"}
        )
        delta1 = probe.ok("since")
        require(
            delta1["nodes"][producer]["status"] == "active"
            and delta1["nodes"][downstream]["status"] == "queued"
            and delta1["nodes"][downstream].get("attempt_id") is None
            and delta1["nodes"][producer]["attempt_id"]
            == active[producer]["groups"]["runtime"]["attempt_id"],
            "Sparse update lost active identity",
        )
        producer_key = jobs.action(active, producer, "success")
        submitted = jobs.phase(
            "downstream-submitted", {producer: "complete", downstream: "submitted"}
        )
        pending = probe.ok("since")
        attempt = submitted[downstream]["groups"]["runtime"]["attempt_id"]
        require(
            attempt
            and pending["nodes"][producer]["status"] == "complete"
            and pending["nodes"][downstream]["status"] == "submitted"
            and pending["nodes"][downstream]["attempt_id"] == attempt
            and "exit_upper_ns" in jobs.intervals[producer_key]
            and jobs.key(downstream, attempt) not in jobs.intervals,
            "Downstream execution was not separated from submission",
        )
        (jobs.data / "start-next").touch()
        active2 = jobs.phase(
            "downstream-active", {producer: "complete", downstream: "active"}
        )
        delta2 = probe.ok("since")
        require(
            delta2["nodes"][producer]["status"] == "complete"
            and delta2["nodes"][downstream]["status"] == "active"
            and delta2["nodes"][downstream]["attempt_id"] == attempt,
            "Dependency transitions did not converge",
        )
        downstream_key = jobs.action(active2, downstream, "success")
        jobs.phase("jobs-complete", {producer: "complete", downstream: "complete"})
        converged = probe.ok("since")

        polls, expired = check_expiry(
            evidence, probe, first, received, producer, downstream
        )
        live = probe.ok("detail", path=producer, groups=["runtime"])
        require(
            live["attempt_id"] == active[producer]["groups"]["runtime"]["attempt_id"],
            "Refreshed query lease lost attempt identity",
        )

        probe.ok("reconnect")
        reconnected = probe.ok("since")
        require(
            reconnected["nodes"] == converged["nodes"],
            "Reconnect lost convergence against the same service",
        )

        service.client("server-halt")
        replacement = jobs.flow("session")
        replacement.add_task("replacement")
        target = write_definition(evidence, replacement, "replacement.json")
        service.client("replace", "/session", str(target))
        stale = probe.call("since")
        require(
            (not stale["ok"] and stale["code"] == "reset_required")
            or (stale["ok"] and stale["value"]["stale_scopes"]),
            "Replacement was silently mixed into the old generation",
        )
        rebuilt = probe.ok("summary", scope="/session")
        require(
            set(rebuilt["paths"]) == {"/session", "/session/replacement"},
            "Fresh summary retained deleted children",
        )
        evidence.write_json(
            "session-contract.json",
            {
                "first_page": first,
                "initial": initial,
                "unchanged": unchanged,
                "active": delta1,
                "submitted": pending,
                "dependency": delta2,
                "converged": converged,
                "lease_polls": polls,
                "expired_page": expired,
                "live_detail": live,
                "reconnected": reconnected,
                "replacement_result": stale,
                "rebuilt": rebuilt,
                "elapsed_since_original_sample_s": time.time()
                - datetime.fromisoformat(
                    first["as_of"].replace("Z", "+00:00")
                ).timestamp(),
            },
        )
        checks = jobs.finish(
            {producer_key: "success", downstream_key: "success"}, capacity=1
        )
        evidence.record_checks(
            **checks,
            unchanged_since=True,
            sparse_changes=True,
            submitted_before_downstream_init=True,
            page_expiry=True,
            scope_lease_continued=True,
            reconnect_same_service=True,
            replacement_reset_and_deletions=True,
        )


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
