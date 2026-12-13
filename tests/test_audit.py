import base64
import json
import os
import runpy
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import zipfile
from pathlib import Path
from types import SimpleNamespace

import pytest

from laptopscheduler import (
    RetryAfter,
    StartupStatus,
    load_config,
    preview_schedule,
    reload_config,
)
from laptopscheduler.cli import main
from laptopscheduler.operator import (
    backup,
    control,
    history_page,
    ledger_status,
    read_ledger,
    request_status,
    restore,
)
from laptopscheduler.storage import Store, as_datetime
from laptopscheduler.windows import Windows, startup


def test_reconcile_finishes_a_bounded_sweep_of_future_jobs(
    make_scheduler, clock, monkeypatch
):
    scheduler = make_scheduler()
    for index in range(10):
        scheduler.interval(id=str(index), minutes=1, first_run="future")(lambda: None)
    scheduler._prepare(clock.now)
    monkeypatch.setattr("laptopscheduler.scheduler.SCAN_LIMIT", 2)

    assert scheduler._reconcile(clock.now)
    assert scheduler._reconcile(clock.now)
    assert not scheduler._reconcile(clock.now)
    assert scheduler.history() == ()


def test_interval_coalescing_summary_ends_before_the_admitted_occurrence(
    make_scheduler, clock
):
    scheduler = make_scheduler()
    scheduler.interval(id="latest", seconds=10)(lambda: None)
    scheduler._prepare(clock.now)
    start = clock.now
    clock.advance(30)
    scheduler._reconcile(clock.now)

    with scheduler._store.reading() as db:
        row = db.execute(
            "SELECT first,last FROM decisions WHERE reason='coalesced_range'"
        ).fetchone()
    assert tuple(row) == (start, start + 20)
    assert scheduler.history()[0].scheduled_time.timestamp() == start + 30


def test_shutdown_during_setup_releases_ownership_after_the_operation(make_scheduler):
    scheduler = make_scheduler()
    with scheduler._lifecycle:
        states = []
        closer = threading.Thread(
            target=lambda: states.append(scheduler.shutdown(timeout=0))
        )
        closer.start()
        closer.join(2)
        assert not closer.is_alive()
        assert states[0].ownership_held

    end = time.monotonic() + 2
    while scheduler.state != "stopped" and time.monotonic() < end:
        time.sleep(0.01)
    assert scheduler.state == "stopped"
    assert make_scheduler().state == "setup"


def test_shutdown_waits_for_an_active_one_shot(make_scheduler, clock):
    scheduler = make_scheduler()
    entered, release, stopped = threading.Event(), threading.Event(), threading.Event()

    @scheduler.date(id="hold")
    def hold():
        entered.set()
        release.wait(5)

    runner = threading.Thread(target=scheduler.run_due)
    closer = threading.Thread(target=lambda: (scheduler.shutdown(), stopped.set()))
    runner.start()
    try:
        assert entered.wait(2)
        closer.start()
        assert scheduler._stop.wait(2)
        assert not stopped.wait(0.1)
    finally:
        release.set()
        runner.join(2)
        if closer.ident is not None:
            closer.join(2)

    assert stopped.is_set() and scheduler.state == "stopped"


def test_control_mailbox_rejects_malformed_requests_without_stalling(
    make_scheduler, clock
):
    scheduler = make_scheduler()
    scheduler.date(id="job")(lambda: None)
    scheduler._prepare(clock.now)
    payload = {"since": "yesterday", "until": clock.now, "limit": 2, "reason": "replay"}

    with pytest.raises(ValueError, match="invalid_replay_range"):
        control(
            scheduler.database, scheduler.app_id, "bad", "replay", "job", payload, 0
        )

    with scheduler._store.transaction() as db:
        db.execute(
            "INSERT INTO requests(id,operation,job_id,requested,payload) VALUES (?,?,?,?,?)",
            ("old", "replay", "job", clock.now, json.dumps(payload)),
        )
    control(scheduler.database, scheduler.app_id, "next", "pause", "job", {}, 0)
    scheduler._apply_controls()

    with read_ledger(scheduler.database) as (db, _, __):
        row = db.execute("SELECT state,result FROM requests WHERE id='old'").fetchone()
        assert row["state"] == "rejected"
        assert json.loads(row["result"]) == {"reason": "invalid_replay_range"}
    assert scheduler.jobs()[0].paused


def test_control_mailbox_applies_commit_order_after_wall_clock_rewind(
    make_scheduler, clock
):
    scheduler = make_scheduler()
    scheduler.date(id="job")(lambda: None)
    scheduler._prepare(clock.now)
    control(scheduler.database, scheduler.app_id, "pause", "pause", "job", {}, 0)
    clock.advance(-60)
    control(scheduler.database, scheduler.app_id, "resume", "resume", "job", {}, 0)
    scheduler._apply_controls()

    assert not scheduler.jobs()[0].paused


@pytest.mark.parametrize("values", [(2**63, 0, 1), (1, 10**100, 1)])
def test_history_rejects_cursor_numbers_outside_the_ledger_range(
    make_scheduler, values
):
    scheduler = make_scheduler()
    token = base64.urlsafe_b64encode(json.dumps([*values, 3, {}]).encode()).decode()
    with read_ledger(scheduler.database) as (db, _, __):
        with pytest.raises(ValueError, match="Invalid history cursor"):
            history_page(db, cursor=token)


def test_restore_can_recover_a_missing_ledger_from_backup(
    make_scheduler, tmp_path, clock
):
    scheduler = make_scheduler()
    scheduler.date(id="job")(lambda: None)
    scheduler._prepare(clock.now)
    pending = scheduler.run_job("job")
    snapshot, destination = (
        tmp_path / "snapshot.sqlite3",
        tmp_path / "recovered.sqlite3",
    )
    backup(scheduler.database, scheduler.app_id, snapshot)
    scheduler.shutdown()

    assert restore(destination, scheduler.app_id, snapshot)["integrity"] == "ok"
    with read_ledger(destination, scheduler.app_id) as (db, _, __):
        assert (
            db.execute("SELECT state FROM runs WHERE id=?", (pending,)).fetchone()[0]
            == "pending"
        )


@pytest.mark.parametrize("failing", [False, True])
def test_corrupt_retry_snapshot_cannot_leave_an_attempt_running(
    make_scheduler, clock, failing
):
    scheduler = make_scheduler()

    @scheduler.date(id="job", catch_up="skip")
    def job():
        if failing:
            raise ValueError("job failed")

    scheduler._prepare(clock.now)
    run_id = scheduler.run_job("job")
    with scheduler._store.transaction() as db:
        db.execute("UPDATE runs SET retries='damaged' WHERE id=?", (run_id,))

    assert scheduler._execute_one()
    (run,) = scheduler.history()
    assert run.outcome == ("failed" if failing else "succeeded")
    assert run.reason == ("invalid_retry_policy" if failing else None)
    assert run.attempts == 1


def test_storage_leaves_legacy_schema_intact_when_wal_is_unavailable(
    tmp_path, monkeypatch
):
    path = tmp_path / "old.sqlite3"
    shutil.copyfile(Path(__file__).with_name("fixtures") / "schema1.sqlite3", path)
    connect = sqlite3.connect

    class WithoutWal(sqlite3.Connection):
        def execute(self, sql, *args):
            return super().execute(
                "PRAGMA journal_mode" if sql == "PRAGMA journal_mode=WAL" else sql,
                *args,
            )

    monkeypatch.setattr(
        sqlite3, "connect", lambda *a, **kw: connect(*a, factory=WithoutWal, **kw)
    )
    with pytest.raises(ValueError, match="requires WAL"):
        Store(path, "schema-one-fixture")
    with read_ledger(path) as (db, version, _):
        assert version == 1
        assert "scan_start" not in {
            row[1] for row in db.execute("PRAGMA table_info(jobs)")
        }


def test_preview_uses_the_job_backfill_age():
    report = preview_schedule(
        "interval", {"seconds": 10}, start=0, until=60, catch_up="all", backfill_age=15
    )
    assert [row["reason"] for row in report["occurrences"]] == [
        "outside_discovery_window"
    ] * 5 + ["queued"] * 2


def test_preview_reads_saved_timezone_and_respects_consumed_date(
    make_scheduler, tmp_path, clock, capsys
):
    scheduler = make_scheduler(timezone="America/Los_Angeles")
    scheduler.date(id="once")(lambda: None)
    scheduler._prepare(clock.now)
    scheduler._reconcile(clock.now)
    assert scheduler._execute_one()
    config = tmp_path / "worker.toml"
    config.write_text(
        f'''version=1
[app]
id="{scheduler.app_id}"
[jobs.once]
trigger="date"
callable="example:run"
''',
        encoding="utf-8",
    )

    args = ["preview", "--config", str(config), "--job", "once"]
    assert main(["--database", str(scheduler.database), *args]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result["timezone"] == "America/Los_Angeles"
    assert result["occurrences"] == []
    assert main(["--database", str(tmp_path / "missing.sqlite3"), *args]) == 3


def test_preview_rejects_continuation_candidate_newer_than_its_window():
    with pytest.raises(ValueError, match="candidate"):
        preview_schedule(
            "interval", {"seconds": 10}, start=0, until=60, cursor=80, candidate=70
        )


def test_terminated_endpoint_probe_releases_its_slot():
    native = Windows()
    wake = threading.Event()
    native.wake = wake.set

    def endpoint():
        raise SystemExit(1)

    job = SimpleNamespace(
        requires_ac=False,
        idle_seconds=0,
        requires_network=False,
        endpoint_probe=endpoint,
    )
    assert not native.ready(job)
    assert wake.wait(2)
    assert native.readiness(job, start_probe=False).reason == "endpoint_probe_error"


@pytest.mark.parametrize("network", [True, False])
def test_probe_thread_start_failure_defers_instead_of_failing_the_worker(
    monkeypatch, network
):
    native = Windows()

    def fail_start(_):
        raise RuntimeError("cannot start new thread")

    monkeypatch.setattr(threading.Thread, "start", fail_start)
    job = SimpleNamespace(
        requires_ac=False,
        idle_seconds=0,
        requires_network=network,
        endpoint_probe=None if network else lambda: True,
    )
    readiness = native.readiness(job)
    assert not readiness.ready
    assert readiness.reason == (
        "network_probe_error" if network else "endpoint_probe_error"
    )
    assert native.readiness(job) == readiness


def test_command_env_key_iterable_is_preserved(
    make_scheduler, clock, tmp_path, monkeypatch
):
    scheduler = make_scheduler(keep_awake=False)
    monkeypatch.setenv("LAPTOPSCHEDULER_AUDIT_VALUE", "present")
    output = tmp_path / "output.txt"
    scheduler.add_command(
        id="command",
        trigger="date",
        working_directory=tmp_path,
        timeout_seconds=5,
        argv=[
            sys.executable,
            "-c",
            "import os,sys; from pathlib import Path; Path(sys.argv[1]).write_text(os.getenv('LAPTOPSCHEDULER_AUDIT_VALUE', 'missing'))",
            str(output),
        ],
        env_keys=iter(["LAPTOPSCHEDULER_AUDIT_VALUE"]),
    )
    assert scheduler.run_due()["succeeded"] == 1
    assert output.read_text() == "present"


def test_concurrent_reload_cannot_release_an_active_resource_group(
    make_scheduler, tmp_path, monkeypatch
):
    scheduler = make_scheduler(max_workers=2, keep_awake=False)
    entered, release, competed = threading.Event(), threading.Event(), threading.Event()

    @scheduler.date(id="first", resource_group="disk")
    def first():
        entered.set()
        release.wait(5)

    config = tmp_path / "reload.toml"
    config.write_text(
        f'''version=1
[app]
id="{scheduler.app_id}"
[jobs.second]
trigger="date"
callable="example:second"
catch_up="skip"
resource_group="disk"
''',
        encoding="utf-8",
    )
    monkeypatch.setattr("laptopscheduler.config._callable", lambda _: competed.set)
    runner = threading.Thread(target=scheduler.run)
    runner.start()
    try:
        assert entered.wait(2)
        reload_config(scheduler, config)
        scheduler.run_job("second")
        assert not competed.wait(0.3)
        release.set()
        assert competed.wait(2)
    finally:
        release.set()
        scheduler.shutdown()
        runner.join(2)


@pytest.mark.parametrize("field", ["args", "kwargs"])
def test_damaged_invocation_shape_is_held_without_crashing(
    make_scheduler, clock, field
):
    scheduler = make_scheduler()
    scheduler.date(id="job", catch_up="skip", args=("ok",))(
        lambda value: pytest.fail(value)
    )
    pending = scheduler.run_job("job")
    payload = '{"invalid":1}' if field == "args" else "[]"
    with scheduler._store.transaction() as db:
        db.execute(f"UPDATE runs SET {field}=? WHERE id=?", (payload, pending))
    scheduler._prepare(clock.now)

    assert not scheduler._execute_one()
    (row,) = scheduler.history()
    assert row.attempts == 0 and row.reason == "invocation_incompatible"


def test_a_recovered_prerequisite_clears_persisted_deferral(make_scheduler, clock):
    scheduler = make_scheduler()
    scheduler.date(id="job", catch_up="skip")(lambda: None)
    scheduler.run_job("job")
    scheduler._prepare(clock.now)
    scheduler._windows.ready = lambda job: False
    assert not scheduler._execute_one()
    scheduler.shutdown()

    scheduler = make_scheduler()
    scheduler.date(id="job", catch_up="skip")(lambda: None)
    scheduler._prepare(clock.now)
    assert scheduler._execute_one()
    with read_ledger(scheduler.database) as (db, version, app):
        assert ledger_status(db, version, app)["jobs"][0]["blocked"] is None


def test_bad_config_cannot_replace_the_saved_timezone(
    make_scheduler, tmp_path, monkeypatch
):
    scheduler = make_scheduler(timezone="UTC")
    ledger, app = scheduler.database, scheduler.app_id
    scheduler.shutdown()

    config = tmp_path / "invalid.toml"
    config.write_text(
        f'''version=1
[app]
id="{app}"
database="{ledger.as_posix()}"
timezone="America/Los_Angeles"
[jobs.report]
trigger="cron"
callable="example:report"
[jobs.report.schedule]
hour=9
''',
        encoding="utf-8",
    )

    def missing(_):
        raise ImportError("report unavailable")

    monkeypatch.setattr("laptopscheduler.config._callable", missing)
    with pytest.raises(ValueError, match="jobs.report"):
        load_config(config)
    with read_ledger(ledger, app) as (db, version, _):
        assert ledger_status(db, version, app)["timezone"] == "UTC"

    monkeypatch.setattr("laptopscheduler.config._callable", lambda _: lambda: None)
    with load_config(config) as replacement:
        replacement.run_due()
    with read_ledger(ledger, app) as (db, version, _):
        assert ledger_status(db, version, app)["timezone"] == "America/Los_Angeles"


def test_event_hook_survives_subscriber_system_exit(make_scheduler):
    stopped_once, notified = threading.Event(), threading.Event()

    def hook(event):
        if not stopped_once.is_set():
            stopped_once.set()
            raise SystemExit(1)
        if event.category == "run_outcome":
            notified.set()

    scheduler = make_scheduler(event_hook=hook)
    scheduler.date(id="job")(lambda: None)
    assert scheduler.run_due()["succeeded"] == 1
    assert stopped_once.wait(2) and notified.wait(2)


def test_last_success_uses_completion_time_after_a_delayed_retry(make_scheduler, clock):
    scheduler = make_scheduler()
    first = None

    @scheduler.date(
        id="job", catch_up="skip", retries=(100,), with_context=True, max_success_age=20
    )
    def job(*, run_context):
        if run_context.run_id == first and run_context.attempt == 1:
            raise RetryAfter(100)

    first = scheduler.run_job("job")
    scheduler._prepare(clock.now)
    assert scheduler._execute_one()
    clock.advance(10)
    scheduler.run_job("job")
    assert scheduler._execute_one()
    clock.advance(100)
    assert scheduler._execute_one()
    scheduler._heartbeat(clock.now)

    with read_ledger(scheduler.database) as (db, version, app):
        status = ledger_status(db, version, app)["jobs"][0]
    assert status["last_succeeded"]["run_id"] == first
    assert status["success_overdue"] is False


def test_completed_one_shot_retires_its_active_heartbeat(make_scheduler):
    scheduler = make_scheduler()
    scheduler.date(id="job")(lambda: None)
    assert scheduler.run_due()["succeeded"] == 1

    with read_ledger(scheduler.database) as (db, version, app):
        assert ledger_status(db, version, app)["worker"]["state"] == "setup"


def test_keep_awake_refusal_delivers_a_committed_failure_notification(make_scheduler):
    delivered = threading.Event()
    observed = []

    def hook(event):
        if event.category == "run_outcome":
            with read_ledger(scheduler.database) as (db, _, __):
                row = db.execute(
                    "SELECT state,reason FROM runs WHERE id=?", (event.run_id,)
                ).fetchone()
                observed.append(tuple(row))
            delivered.set()

    scheduler = make_scheduler(event_hook=hook)

    def deny_awake():
        raise OSError("denied")

    scheduler._windows.awake = deny_awake
    scheduler.date(id="job")(lambda: pytest.fail("callback should not run"))
    assert scheduler.run_due()["failed"] == 1
    assert delivered.wait(2)
    assert observed == [("failed", "keep_awake_unavailable")]


def test_startup_status_only_probes_pythonw_and_launch_binds_the_preflight(
    tmp_path, monkeypatch
):
    executable = tmp_path / "other.exe"
    executable.touch()
    payloads = []
    task = {
        "registered": True,
        "task_name": "LaptopScheduler-test",
        "owned": True,
        "arguments": "-m sample.worker",
        "python": str(executable),
        "working_directory": str(tmp_path),
        "configuration_matches": True,
    }

    def powershell(payload):
        payloads.append(payload)
        return dict(task)

    def probe(path, directory, module):
        assert Path(path).name == "pythonw.exe"
        return True

    monkeypatch.setattr("laptopscheduler.windows.powershell", powershell)
    monkeypatch.setattr("laptopscheduler.windows._module_resolves", probe)
    assert startup("status", "test", "token").reason == "task_action_drift"
    executable = executable.with_name("pythonw.exe")
    executable.touch()
    task["python"] = str(executable)
    status = startup("status", "test", "token")
    assert status.target_resolves and status.reason is None
    startup("launch", "test", "token", expected=status)
    assert payloads[-1]["python"] == str(executable)
    assert payloads[-1]["arguments"] == task["arguments"]
    assert payloads[-1]["working_directory"] == str(tmp_path)


def test_release_verifier_detects_a_missing_lazy_loaded_module(tmp_path, monkeypatch):
    verifier = runpy.run_path(
        str(Path(__file__).parents[1] / "tools" / "verify_release.py")
    )["verify"]
    monkeypatch.chdir(tmp_path)
    package = Path("src/laptopscheduler")
    package.mkdir(parents=True)
    sources = {
        "__init__.py": '__version__ = "1.0.1"',
        "py.typed": "",
        "startup.ps1": "",
    }
    for name, value in sources.items():
        (package / name).write_text(value, encoding="utf-8")
    (package / "dashboard.py").touch()
    (tmp_path / "app.tar.gz").touch()
    with zipfile.ZipFile(tmp_path / "app.whl", "w") as wheel:
        wheel.writestr("laptopscheduler-1.0.1.dist-info/METADATA", "Version: 1.0.1\n")
        for name, value in sources.items():
            wheel.writestr("laptopscheduler/" + name, value)

    with pytest.raises(ValueError, match="missing source files.*dashboard.py"):
        verifier(tmp_path, None)


def test_request_queries_track_replay_and_redact_reason(make_scheduler, clock, capsys):
    scheduler = make_scheduler()
    scheduler.date(id="once", catch_up="skip")(lambda: None)
    scheduler._prepare(clock.now)
    body = {
        "since": clock.now,
        "until": clock.now,
        "limit": 2,
        "reason": "private note",
    }
    control(scheduler.database, scheduler.app_id, "token", "replay", "once", body, 0)
    scheduler._apply_controls()
    assert scheduler._execute_one()

    cli = ["--database", str(scheduler.database), "request", "token"]
    assert main(cli) == 0
    response = json.loads(capsys.readouterr().out)
    assert response["state"] == "completed"
    assert "replay_reason" not in response
    assert main([*cli, "--details"]) == 0
    assert json.loads(capsys.readouterr().out)["replay_reason"] == "private note"

    control(scheduler.database, scheduler.app_id, "another", "replay", "once", body, 0)
    scheduler._apply_controls()
    with read_ledger(scheduler.database) as (db, _, __):
        assert request_status(db, "another")["result"] == {"run_ids": []}

    (run_id,) = response["outcomes"]
    with scheduler._store.transaction() as db:
        db.execute("DELETE FROM events WHERE run_id=?", (run_id,))
        db.execute("DELETE FROM runs WHERE id=?", (run_id,))
    with read_ledger(scheduler.database) as (db, _, __):
        orphaned = request_status(db, "token")
        assert orphaned["state"] == "applied"
        assert orphaned["outcomes"] == {run_id: "missing"}


def test_queue_quota_drop_appears_in_operator_alerts(make_scheduler, clock):
    scheduler = make_scheduler()
    scheduler.interval(
        id="queue", seconds=10, catch_up="skip", overlap="queue", max_pending=1
    )(lambda: None)
    scheduler._prepare(clock.now)
    for _ in range(2):
        clock.advance(10)
        scheduler._reconcile(clock.now)

    with read_ledger(scheduler.database) as (db, version, app):
        alerts = ledger_status(db, version, app)["alerts"]
    assert [(alert["job_id"], alert["reason"]) for alert in alerts] == [
        ("queue", "queue_full")
    ]


@pytest.mark.parametrize("catch_up", ["all", "latest"])
def test_replay_leaves_undiscovered_windows_to_catch_up(
    make_scheduler, clock, catch_up
):
    at = clock.now + 10
    calls = []

    def declare(scheduler):
        @scheduler.date(
            id="report", catch_up=catch_up, run_date=as_datetime(at), with_context=True
        )
        def report(*, run_context):
            calls.append(run_context.scheduled_time)

    scheduler = make_scheduler()
    declare(scheduler)
    assert scheduler.run_due()["processed"] == 0
    scheduler.shutdown()
    clock.advance(20)

    scheduler = make_scheduler()
    declare(scheduler)
    body = {"since": at, "until": at, "limit": 1, "reason": "missed report"}
    control(scheduler.database, scheduler.app_id, "repair", "replay", "report", body, 0)
    assert scheduler.run_due()["succeeded"] == 1
    assert calls == [as_datetime(at)]
    with read_ledger(scheduler.database) as (db, _, __):
        request = request_status(db, "repair")
    assert request["state"] == "rejected"
    assert request["result"] == {"reason": "replay_discovery_pending"}


def test_queue_latest_preserves_old_run_when_replacement_would_exceed_cap(
    make_scheduler, clock
):
    scheduler = make_scheduler()
    scheduler.interval(
        id="job", seconds=10, catch_up="skip", overlap="queue_latest", max_pending=1
    )(lambda: None)
    scheduler._prepare(clock.now)
    clock.advance(10)
    scheduler._reconcile(clock.now)
    (old,) = scheduler.history()
    scheduler.run_job("job")
    clock.advance(10)
    scheduler._reconcile(clock.now)

    newest, manual, original = scheduler.history()
    assert newest.reason == "queue_full"
    assert manual.outcome == "pending"
    assert original.run_id == old.run_id and original.outcome == "pending"


def test_replay_respects_an_unfinished_latest_scan_after_clock_rewind(
    make_scheduler, clock, monkeypatch
):
    first = clock.now - 60
    scheduler = make_scheduler()
    scheduler.interval(
        id="job", seconds=10, start_date=as_datetime(first), holidays=["2000-01-01"]
    )(lambda: None)
    monkeypatch.setattr("laptopscheduler.scheduler.SCAN_LIMIT", 2)
    scheduler._prepare(clock.now)
    assert scheduler._reconcile(clock.now)
    assert not scheduler.history()

    clock.advance(-55)
    body = {"since": first, "until": first, "limit": 1, "reason": "missed report"}
    control(scheduler.database, scheduler.app_id, "repair", "replay", "job", body, 0)
    assert scheduler.run_due()["succeeded"] == 1
    assert len(scheduler.history()) == 1
    with read_ledger(scheduler.database) as (db, _, __):
        assert request_status(db, "repair")["result"] == {
            "reason": "replay_discovery_pending"
        }


@pytest.mark.parametrize("network", [False, True])
def test_one_shot_waits_for_a_healthy_probe(make_scheduler, monkeypatch, network):
    scheduler = make_scheduler(keep_awake=False)
    del scheduler._windows.ready

    def endpoint():
        time.sleep(0.03)
        return True

    if network:
        monkeypatch.setattr(
            "laptopscheduler.windows.powershell", lambda _: {"ready": endpoint()}
        )
    scheduler.date(
        id="job",
        catch_up="skip",
        requires_network=network,
        endpoint_probe=None if network else endpoint,
    )(lambda: None)
    scheduler.run_job("job")
    assert scheduler.run_due(timeout=1)["succeeded"] == 1


def test_one_shot_respects_its_budget_for_in_flight_probes(make_scheduler):
    scheduler = make_scheduler(keep_awake=False)
    del scheduler._windows.ready
    release = threading.Event()
    scheduler.date(id="job", catch_up="skip", endpoint_probe=lambda: release.wait(2))(
        lambda: pytest.fail("probe is pending")
    )
    scheduler.run_job("job")
    try:
        report = scheduler.run_due(timeout=0.05)
        assert report["deadline_reached"] and report["deferred"] == 1
        assert scheduler.history()[0].attempts == 0
    finally:
        release.set()


def test_redirected_csv_uses_utf8_and_crlf(make_scheduler):
    scheduler = make_scheduler()
    scheduler.date(id="東京", catch_up="skip")(lambda: None)
    for _ in range(2):
        scheduler.run_job("東京")
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "laptopscheduler",
            "--database",
            str(scheduler.database),
            "history",
            "export",
            "--format",
            "csv",
            "--fields",
            "job_id",
            "--limit",
            "1",
        ],
        env={**os.environ, "PYTHONIOENCODING": "cp1252"},
        check=True,
        capture_output=True,
        timeout=10,
    )
    assert result.stdout.decode("utf-8") == "job_id\r\n東京\r\n東京\r\n"


def test_one_shot_counts_exclude_held_work(make_scheduler, clock):
    at = as_datetime(clock.now + 10)
    scheduler = make_scheduler()
    scheduler.date(id="paused", run_date=at)(lambda: None)
    scheduler.date(id="retired", run_date=at)(lambda: None)
    scheduler.run_job("retired")
    scheduler._prepare(clock.now)
    clock.advance(10)
    scheduler._reconcile(clock.now)
    scheduler.pause_job("paused")
    scheduler.shutdown()

    scheduler = make_scheduler()
    scheduler.date(id="paused", run_date=at)(lambda: pytest.fail("job is paused"))
    report = scheduler.run_due()
    assert report["processed"] == report["deferred"] == report["retry"] == 0
    assert {run.job_id for run in scheduler.history() if run.outcome == "pending"} == {
        "paused",
        "retired",
    }


def test_priority_aging_orders_multiple_runs_of_one_job(make_scheduler, clock):
    scheduler = make_scheduler(priority_aging_seconds=1)
    scheduler.date(id="job", priority=10, catch_up="skip")(lambda: None)
    old = scheduler.run_job("job")
    scheduler.shutdown()
    clock.advance(30)

    calls = []
    scheduler = make_scheduler(priority_aging_seconds=1)
    scheduler.date(id="job", priority=0, catch_up="skip", with_context=True)(
        lambda *, run_context: calls.append(run_context.run_id)
    )
    new = scheduler.run_job("job")
    assert scheduler.run_due()["succeeded"] == 2
    assert calls == [old, new]


def test_cancelled_run_no_longer_reports_a_deferral(make_scheduler, clock):
    scheduler = make_scheduler()
    scheduler.date(id="job", catch_up="skip", max_deferral=1)(lambda: None)
    run_id = scheduler.run_job("job")
    clock.advance(2)
    scheduler._windows.ready = lambda _: False
    assert scheduler.run_due()["deferred"] == 1
    with read_ledger(scheduler.database) as (db, version, app):
        assert (
            ledger_status(db, version, app)["alerts"][0]["reason"]
            == "max_deferral_exceeded"
        )

    control(
        scheduler.database,
        scheduler.app_id,
        "cancel",
        "cancel",
        "job",
        {"run_id": run_id},
        0,
    )
    scheduler._apply_controls()
    with read_ledger(scheduler.database) as (db, version, app):
        status = ledger_status(db, version, app)
    assert not status["alerts"] and status["jobs"][0]["blocked"] is None


@pytest.mark.parametrize(
    ("last_result", "age", "reason"),
    [(1, 0, "task_last_run_failed"), (0, 16, "heartbeat_stale"), (0x41303, 0, None)],
)
def test_doctor_reports_worker_health_and_can_still_launch(
    make_scheduler, clock, monkeypatch, capsys, last_result, age, reason
):
    scheduler = make_scheduler()
    scheduler._heartbeat(clock.now)
    clock.advance(age)
    operations = []

    def native(operation, *_args, **_kwargs):
        operations.append(operation)
        return StartupStatus(True, "task", owned=True, last_task_result=last_result)

    monkeypatch.setattr("laptopscheduler.cli.startup", native)
    cli = ["--database", str(scheduler.database), "doctor"]
    assert main(cli) == int(reason is not None)
    assert json.loads(capsys.readouterr().out)["worker_reason"] == reason
    assert main([*cli, "--launch"]) == 0
    assert json.loads(capsys.readouterr().out)["launch_requested"]
    assert operations == ["status", "status", "launch"]
