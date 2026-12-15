import json
import os
import shlex
import subprocess
import sys
import time
from pathlib import Path

import pytest

from takler_test_suite.harness.catalog import load_catalog
from takler_test_suite.harness.jobs import Jobs, peak, process_identity
from takler_test_suite.harness.runtime import Evidence, RunError, wait_for


def test_process_peak_counts_overlap_and_shared_endpoints():
    intervals = {
        "a": {"start": 1, "end": 5},
        "b": {"start": 2, "end": 4},
        "c": {"start": 5, "end": 8},
    }
    assert peak(intervals, "start", "end") == 2
    with pytest.raises(RunError, match="Empty process observation interval"):
        peak({"bad": {"start": 5, "end": 5}}, "start", "end")


def test_proc_disappearing_during_stat_read_is_an_exited_job(monkeypatch):
    process = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    original = Path.read_text

    def exit_during_read(path, *args, **kwargs):
        if path == Path(f"/proc/{process.pid}/stat"):
            process.terminate()
            process.wait(timeout=3)
            raise ProcessLookupError("process exited after opening proc stat")
        return original(path, *args, **kwargs)

    try:
        assert process_identity(process.pid) is not None
        monkeypatch.setattr(Path, "read_text", exit_during_read)
        assert process_identity(process.pid) is None
        assert process.returncode is not None
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=3)


def test_case_error_releases_owned_job_and_records_exit(tmp_path):
    case = load_catalog(Path(__file__).resolve().parents[1] / "catalog.toml")["RES-001"]
    evidence = Evidence(tmp_path, case, "local")
    process = None
    jobs = Jobs(evidence, None)
    try:
        with pytest.raises(RunError, match="controlled scenario failure"):
            with jobs:
                # A real process waits on the same cleanup gate as scenario Shell jobs.
                process = subprocess.Popen(
                    [
                        sys.executable,
                        "-B",
                        "-c",
                        "import os,time; from pathlib import Path; "
                        "Path('sample.pid').write_text(str(os.getpid())); "
                        "exec('while not Path(\"stop\").exists(): time.sleep(0.01)')",
                    ],
                    cwd=jobs.data,
                )
                wait_for(
                    "sample process observation",
                    lambda: "sample" in jobs.intervals,
                    timeout=3,
                )
                assert jobs.live_processes() == [
                    (process.pid, process_identity(process.pid))
                ]
                raise RunError("controlled scenario failure")
        assert process.wait(timeout=3) == 0
        assert not jobs.live_processes()
        saved = json.loads((evidence.directory / "process-intervals.json").read_text())
        assert saved["observer_error"] is None
        interval = saved["intervals"]["sample"]
        assert interval["pid"] == process.pid
        assert (
            interval["start_floor_ns"]
            <= interval["first_seen_ns"]
            < interval["exit_upper_ns"]
        )
        assert not jobs.thread.is_alive()
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=3)


@pytest.fixture
def polling_jobs(tmp_path):
    case = load_catalog(Path(__file__).resolve().parents[1] / "catalog.toml")["RES-001"]
    return Jobs(Evidence(tmp_path, case, "local"), None)


def test_observer_skips_finished_pid_paths_and_waits_for_publication(
    polling_jobs, monkeypatch
):
    jobs = polling_jobs
    old = "load.worker0.first"
    current = "load.worker0.second"
    (jobs.data / f"{old}.pid").write_text("already finished")
    jobs.intervals[old] = {"exit_upper_ns": 1}
    temporary = jobs.data / f"{current}.pid.tmp"
    temporary.write_text(str(os.getpid()))
    (jobs.data / f"{old}.cmd1").write_text("complete")
    assert jobs.all_exited()
    temporary.replace(jobs.data / f"{current}.pid")
    assert not jobs.all_exited()

    # A completed attempt should never need another full path parse.
    original = Path.stem
    parsed = []

    def record_stem(path):
        if path.parent == jobs.data:
            parsed.append(path.name)
        return original.__get__(path)

    monkeypatch.setattr(Path, "stem", property(record_stem))
    jobs._poll()
    assert f"{old}.pid" not in parsed
    assert set(jobs.intervals) == {old, current}
    interval = jobs.intervals[current]
    assert interval["pid"] == os.getpid()
    assert interval["start_ticks"] == process_identity(os.getpid())
    assert not jobs.all_exited()

    # A reused PID must end this attempt even though the new process is alive.
    monkeypatch.setattr(
        "takler_test_suite.harness.jobs.process_identity",
        lambda pid: interval["start_ticks"] + 1,
    )
    jobs._poll()
    assert interval["last_alive_ns"] <= interval["exit_upper_ns"]
    assert jobs.all_exited()


def test_observer_reports_missing_pid_directory(polling_jobs, monkeypatch):
    polling_jobs.data.rmdir()
    monkeypatch.setattr(
        polling_jobs.done, "wait", lambda timeout: polling_jobs.done.set()
    )
    polling_jobs.observe()
    with pytest.raises(RunError, match="Process observer: FileNotFoundError"):
        polling_jobs.all_exited()


def test_poll_tracks_live_identity_without_reading_pid_history(
    polling_jobs, monkeypatch
):
    jobs = polling_jobs
    calls, scans = [], []
    original = os.listdir

    def listdir(path):
        if path == jobs.data:
            scans.append(path)
        return original(path)

    def identity(pid):
        calls.append(pid)
        return 101 if len(calls) < 3 else None

    monkeypatch.setattr(os, "listdir", listdir)
    monkeypatch.setattr("takler_test_suite.harness.jobs.process_identity", identity)
    monkeypatch.setattr(time, "monotonic", lambda: 1.0)
    key = "load.worker0.current"
    marker = jobs.data / f"{key}.pid"
    marker.write_text("123")
    stamp = jobs.data.stat().st_mtime_ns
    jobs._poll()
    assert jobs.live_processes() == [(123, 101)]

    # Even a different PID with the same start tick cannot take over a sample.
    marker.write_text("456")
    os.utime(jobs.data, ns=(stamp, stamp))
    for _ in range(4):
        jobs._poll()
    assert calls == [123, 123, 123]
    assert len(scans) == 1
    assert jobs.live_processes() == []
    assert jobs.all_exited()


@pytest.mark.parametrize("same_stamp", [False, True])
def test_pid_discovery_after_atomic_publication(polling_jobs, monkeypatch, same_stamp):
    jobs = polling_jobs
    now = 10.0
    monkeypatch.setattr(time, "monotonic", lambda: now)
    marker = jobs.data / "load.worker0.first.pid"
    temporary = jobs.data / "load.worker0.first.pid.tmp"
    temporary.write_text(str(os.getpid()))
    stamp = jobs.data.stat().st_mtime_ns
    jobs._poll()
    assert jobs.intervals == {}
    temporary.replace(marker)
    published = stamp if same_stamp else stamp + 1_000_000_000
    os.utime(jobs.data, ns=(published, published))
    # Shutdown must see a published PID even before the periodic rescan.
    assert not jobs.all_exited()
    if same_stamp:
        now += 0.1
    jobs._poll()
    assert jobs.live_processes() == [(os.getpid(), process_identity(os.getpid()))]
    assert not jobs.all_exited()


def test_equal_counts_cannot_hide_an_unobserved_attempt(polling_jobs):
    jobs = polling_jobs
    jobs.intervals["load.worker0.old"] = {"exit_upper_ns": 10}
    (jobs.data / "load.worker0.new.pid").write_text(str(os.getpid()))
    assert not jobs.all_exited()


def test_finish_checks_attempt_keys_not_just_their_count(polling_jobs):
    jobs = polling_jobs
    jobs.intervals["other"] = {"exit_upper_ns": 10}
    (jobs.data / "other.pid").write_text("100")
    assert jobs.all_exited()
    with pytest.raises(RunError, match="Unexpected extra or missing execution"):
        jobs.finish({"expected": "success"})


def test_stop_file_error_still_joins_the_observer(tmp_path, monkeypatch):
    case = load_catalog(Path(__file__).resolve().parents[1] / "catalog.toml")["RES-001"]
    evidence = Evidence(tmp_path, case, "local")
    jobs = Jobs(evidence, None)
    original = Path.touch

    def refuse_stop(path, *args, **kwargs):
        if path == jobs.data / "stop":
            raise OSError("cannot publish stop")
        return original(path, *args, **kwargs)

    monkeypatch.setattr(Path, "touch", refuse_stop)
    try:
        with pytest.raises(OSError, match="cannot publish stop"), jobs:
            assert jobs.thread.is_alive()
        assert jobs.done.is_set()
        assert not jobs.thread.is_alive()
        assert (evidence.directory / "process-intervals.json").is_file()
    finally:
        jobs.done.set()
        jobs.thread.join(timeout=2)


def test_controlled_template_renders_quoted_path_without_running(tmp_path):
    case = load_catalog(Path(__file__).resolve().parents[1] / "catalog.toml")["DEP-001"]
    evidence = Evidence(tmp_path / "path with spaces and ' quote", case, "local")
    jobs = Jobs(evidence, None)
    flow = jobs.flow("preview")
    assert "&" not in flow.find_parameter("TAKLER_SHELL_JOB_CMD").value[-1:]
    detached = jobs.flow("steady", detached=True)
    command = detached.find_parameter("TAKLER_SHELL_JOB_CMD").value
    assert command.startswith("setsid ") and command.endswith("< /dev/null &")
    task = jobs.task(flow, "work")
    task.create_job_script()
    script = Path(task.find_parameter("TAKLER_JOB").value)
    assert f"cd {shlex.quote(str(jobs.data))}\n" in script.read_text()
    assert not list(jobs.data.glob("*.pid"))
    assert task.attempt_id is None and not flow.begun
    subprocess.run(["bash", "-n", script], check=True, timeout=3)
