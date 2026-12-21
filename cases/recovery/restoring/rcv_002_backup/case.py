"""RCV-002：主备损坏与启动拒绝。

建立两代 checkpoint，依次验证主文件损坏及主备均损坏的启动行为。
主文件损坏时须回到上一代并保持 recovery 暂停，保留已有完成任务的身份。
主备均损坏时须拒绝启动，且不改写损坏文件。
"""

from takler_test_suite.harness.jobs import Jobs
from takler_test_suite.recovery import observed
from takler_test_suite.harness.recovery import (
    checkpoint,
    recovered,
    same_runtime,
    status,
)
from takler_test_suite.harness.runtime import require


def prepare(evidence, service):
    observed.prepare(evidence, service)


def run(evidence, service):
    with Jobs(evidence, service) as jobs:
        seed = jobs.flow("seed")
        jobs.task(seed, "work")
        jobs.load(seed)
        seed_path, primary_path = "/seed/work", "/primary_only/work"
        first_active = jobs.phase("seed-active", {seed_path: "active"})
        observed.active(jobs, first_active, seed_path)
        seed_key = jobs.action(first_active, seed_path, "success")
        observed.finished(jobs, seed_key)
        first_done = jobs.phase("seed-done", {seed_path: "complete"})
        service.stop()
        first_raw, first = checkpoint(
            evidence, service.checkpoint, "first", {seed_path: "complete"}
        )
        observed.fence(jobs)
        service.start()
        recovered(evidence, service, first, in_flight=0)
        observed.confirm(service)
        if service.receipts:
            approved_raw, approved = checkpoint(
                evidence, service.checkpoint, "approved", {seed_path: "complete"}
            )
            same_runtime(approved, first_done, [seed_path])
            require(approved_raw != first_raw, "Approval skipped publication")
        else:
            approved_raw, approved = first_raw, first
        service.client("server-resume")
        primary = jobs.flow("primary_only")
        jobs.task(primary, "work")
        jobs.load(primary)
        active = jobs.phase(
            "primary-active", {seed_path: "complete", primary_path: "active"}
        )
        observed.active(jobs, active, primary_path)
        primary_key = jobs.action(active, primary_path, "success")
        observed.finished(jobs, primary_key)
        jobs.phase("both-done", {seed_path: "complete", primary_path: "complete"})
        service.stop()
        observed.fence(jobs)
        second_raw, second = checkpoint(
            evidence,
            service.checkpoint,
            "second",
            {seed_path: "complete", primary_path: "complete"},
        )
        backup = service.checkpoint.with_name(service.checkpoint.name + ".b")
        backup_raw, backup_info = checkpoint(
            evidence, backup, "first-backup", {seed_path: "complete"}
        )
        require(
            backup_raw == approved_raw and approved_raw != second_raw,
            "Primary/backup generations did not differ as intended",
        )

        corrupt_primary = second_raw[:64]
        service.checkpoint, fallback_backup = write_checkpoint_pair(
            evidence.directory / "fallback", corrupt_primary, backup_raw
        )
        service.start()
        recovered(evidence, service, approved, source="backup", in_flight=0)
        if service.receipts:
            view = observed.inventory(service)
            require(
                view["unresolved"] == 1
                and any(
                    item["reason"] == "missing_definition"
                    and item["path"] == primary_path
                    for item in view["entries"]
                ),
                "Backup hid the primary-only execution",
            )
            observed.resume(service, held=True)
        restored = jobs.view("backup-restored")
        require(
            set(restored) == {"/", "/seed", seed_path},
            "Backup fallback retained primary-only nodes",
        )
        same_runtime(first, restored, [seed_path])
        require(
            restored[seed_path]["groups"]["runtime"]
            == first_done[seed_path]["groups"]["runtime"],
            "Backup changed completed task identity",
        )
        jobs.hold("backup-remains-halted", {seed_path: "complete"})
        halted = status(evidence, service, "fallback-still-halted")
        require(
            halted["halt_causes"] == ["recovery"],
            "Backup recovery did not remain halted",
        )
        require(
            service.checkpoint.read_bytes() == corrupt_primary
            and fallback_backup.read_bytes() == backup_raw,
            "Fallback wrote files before shutdown",
        )
        service.stop()

        corrupt_backup = first_raw[:64]
        service.checkpoint, reject_backup = write_checkpoint_pair(
            evidence.directory / "reject", corrupt_primary, corrupt_backup
        )
        service.start(expect_rejection=True)
        ping = service.client("ping", allow_failure=True)
        require(
            ping.returncode == 4 and ping.stderr.strip(),
            "Refused service did not produce a bounded connection error",
        )
        require(
            service.checkpoint.read_bytes() == corrupt_primary
            and reject_backup.read_bytes() == corrupt_backup,
            "Refused startup changed corrupt files",
        )
        evidence.write_json(
            "startup-refusal.json",
            {
                "exit_code": service.process.returncode,
                "ping_exit_code": ping.returncode,
                "stdout": ping.stdout,
                "stderr": ping.stderr,
                "corrupt_files_unchanged": True,
            },
        )
        service.stop()
        checks = jobs.finish({seed_key: "success", primary_key: "success"}, capacity=1)
        evidence.record_checks(
            **checks,
            backup_is_previous_generation=True,
            primary_saved_at=second["saved_at"],
            backup_saved_at=backup_info["saved_at"],
            backup_fallback_halted=True,
            primary_only_nodes_absent=True,
            both_corrupt_startup_refused=True,
            refused_exit=1,
            refused_ping_exit=4,
        )


def write_checkpoint_pair(directory, primary_bytes, backup_bytes):
    directory.mkdir()
    primary = directory / "takler.check"
    backup = directory / "takler.check.b"
    primary.write_bytes(primary_bytes)
    backup.write_bytes(backup_bytes)
    return primary, backup


if __name__ == "__main__":
    from takler_test_suite.harness.runner import main_case

    raise SystemExit(main_case(__file__))
