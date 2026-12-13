import asyncio
import ctypes
import json
import shutil
import sqlite3
import subprocess
import sys
import threading
import time
import uuid
from contextlib import closing
from ctypes import wintypes
from datetime import datetime
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

import pytest

from laptopscheduler import (
    LaptopScheduler,
    PermanentFailure,
    RetryAfter,
    preview_schedule,
    reload_config,
)
from laptopscheduler.cli import main
from laptopscheduler.operator import (
    backup,
    control,
    history_page,
    read_ledger,
    restore,
)
from laptopscheduler.storage import MIGRATE_3, SCHEMA_VERSION, Store
from laptopscheduler.windows import Windows

FIXTURE = Path(__file__).with_name("fixtures") / "schema1.sqlite3"


def prepare(s, clock):
    s._prepare(clock.now)
    s._reconcile(clock.now)


def wait_for(check, timeout=5):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if value := check():
            return value
        time.sleep(0.01)
    pytest.fail("Timed out waiting for scheduler")


def test_fixture_migration_preserves_outcomes_and_recovers_in_place(tmp_path, clock):
    path = shutil.copyfile(FIXTURE, tmp_path / "old.sqlite3")
    with sqlite3.connect(path) as db:
        db.execute(
            "UPDATE metadata SET value=? WHERE key='app_id'",
            ("fixture-" + uuid.uuid4().hex,),
        )
    with read_ledger(path) as (db, version, app):
        assert version == 1
        previous = {
            row["id"]: (row["job_id"], row["state"], row["attempts"])
            for row in db.execute("SELECT * FROM runs")
        }
        fields = dict(db.execute("SELECT * FROM metadata"))
        jobs = {
            row["id"]: (row["paused"], row["enabled"])
            for row in db.execute("SELECT * FROM jobs")
        }
    assert jobs["paused"] == (1, 1) and jobs["disabled"] == (0, 0)
    with LaptopScheduler(app, database=path) as s:
        current = {row.run_id: row for row in s.history()}
        for run_id, (job, state, attempt) in previous.items():
            assert (current[run_id].job_id, current[run_id].attempts) == (job, attempt)
            assert current[run_id].outcome == (
                "pending" if state == "running" else state
            )
        assert s.timezone.key == fields["timezone"]
        assert s._startup_token() == fields["startup_token"]
        s._windows.ready = lambda job: job.id == "interrupted"
        s.date(id="interrupted", catch_up="skip")(lambda: None)
        prepare(s, clock)
        assert not s._execute_one()
        clock.advance(5)
        assert s._execute_one()
        recovered = s.history("interrupted")[0]
        assert recovered.outcome == "succeeded" and recovered.attempts == 2
    with LaptopScheduler(app, database=path) as s:
        assert s._store.migrated_from is None
        assert s.history("interrupted")[0].run_id == recovered.run_id


def test_migration_rolls_back_schema_and_data(tmp_path, monkeypatch):
    path = shutil.copyfile(FIXTURE, tmp_path / "old.sqlite3")
    with read_ledger(path) as (db, _, app):
        old = list(db.iterdump())
    monkeypatch.setattr(
        "laptopscheduler.storage.MIGRATE_3", (*MIGRATE_3, "SELECT * FROM missing")
    )
    with pytest.raises(sqlite3.OperationalError, match="missing"):
        Store(path, app)
    with read_ledger(path) as (db, version, _):
        assert version == 1
        assert list(db.iterdump()) == old


def test_backup_live_wal_then_restore_preserves_identity(
    make_scheduler, tmp_path, clock
):
    s = make_scheduler()
    s.date(id="job")(lambda: None)
    prepare(s, clock)
    assert s._execute_one()
    run_id = s.history()[0].run_id
    original = s.database
    target = tmp_path / "safe.sqlite3"
    assert backup(original, s.app_id, target)["integrity"] == "ok"
    with read_ledger(target, s.app_id) as (db, version, _):
        assert (
            version == SCHEMA_VERSION
            and db.execute("SELECT id FROM runs").fetchone()[0] == run_id
        )
    with pytest.raises(RuntimeError, match="owns"):
        restore(original, s.app_id, target)
    s.run_job("job")
    s.shutdown()
    assert restore(original, s.app_id, target)["integrity"] == "ok"
    with make_scheduler() as reopened:
        assert [run.run_id for run in reopened.history()] == [run_id]


def test_history_cursor_excludes_new_rows_with_equal_times_and_hides_secrets(
    make_scheduler, clock, caplog
):
    s = make_scheduler()

    @s.date(id="job", catch_up="skip", retries=())
    def fail():
        raise ValueError("secret-sentinel" + "x" * 9000)

    for _ in range(5):
        s.run_job("job")
    prepare(s, clock)
    assert s._execute_one()
    with read_ledger(s.database) as (db, _, __):
        first = history_page(db, limit=2, job_id="job")
    new_id = s.run_job("job")
    with read_ledger(s.database) as (db, _, __):
        second = history_page(db, limit=5, cursor=first["next_cursor"], job_id="job")
    observed = first["runs"] + second["runs"]
    assert len({run["run_id"] for run in observed}) == 5
    assert new_id not in {run["run_id"] for run in observed}
    assert all(run["error"] is None for run in observed)
    assert "secret-sentinel" not in caplog.text
    failed = next(run for run in s.history() if run.outcome == "failed")
    assert len(failed.error) <= 2048 and failed.reason == "retry_budget_exhausted"


def test_compaction_preserves_old_identity_and_pending_payload(make_scheduler, clock):
    s = make_scheduler()
    s.date(id="job", args=("old",))(lambda _: None)
    prepare(s, clock)
    assert s._execute_one()
    success = s.history()[0].run_id
    pending = s.run_job("job")
    assert s._store.compact(clock.now + 1) == 1
    with s._store.reading() as db:
        assert (
            db.execute("SELECT args FROM runs WHERE id=?", (pending,)).fetchone()[0]
            == '["old"]'
        )
        assert (
            db.execute("SELECT args FROM runs WHERE id=?", (success,)).fetchone()[0]
            == "[]"
        )
    with s._store.transaction():
        assert s._store.enqueue(s._jobs["job"], clock.now, clock.now) == success


def test_context_retry_dependency_and_cancellation(make_scheduler, clock):
    s = make_scheduler()
    seen = []

    @s.date(id="parent", with_context=True, retries=(1,), catch_up="skip")
    def parent(*, run_context):
        seen.append(run_context)
        if run_context.attempt == 1:
            raise RetryAfter(2)

    @s.date(id="child", with_context=True, after_success="parent", catch_up="skip")
    def child(*, run_context):
        seen.append(run_context)

    run_id = s.run_job("parent", token="first")
    assert s.run_job("parent", token="first") == run_id
    prepare(s, clock)
    assert s._execute_one()
    clock.advance(2)
    assert s._execute_one()
    assert s._execute_one()
    first, second, downstream = seen
    assert first.run_id == second.run_id == run_id and (
        first.attempt,
        second.attempt,
    ) == (1, 2)
    assert first.scheduled_time == downstream.scheduled_time
    assert (
        downstream.origin == "dependency"
        and downstream.source_run_id == run_id
        and not downstream.manual
    )
    pending = s.run_job("parent")
    result = control(
        s.database, s.app_id, "cancel", "cancel", "parent", {"run_id": pending}, 0
    )
    assert result["state"] == "received"
    s._apply_controls()
    assert (
        next(run for run in s.history() if run.run_id == pending).reason == "cancelled"
    )


def test_signature_change_defers_without_attempt_and_can_be_repaired(
    make_scheduler, clock
):
    s = make_scheduler()
    s.date(id="job", catch_up="skip", args=(1,))(lambda number: None)
    run_id = s.run_job("job")
    s.shutdown()
    s = make_scheduler()
    called = []
    s.date(id="job", catch_up="skip", kwargs={"other": 2})(
        lambda *, other: called.append(other)
    )
    prepare(s, clock)
    assert not s._execute_one()
    run = s.history()[0]
    assert (
        run.run_id == run_id
        and run.reason == "invocation_incompatible"
        and run.attempts == 0
    )
    s.replace_invocation(run_id, kwargs={"other": 3})
    assert s._execute_one()
    assert called == [3]


def test_slow_shared_probe_does_not_block_unrelated_dispatch(
    make_scheduler, clock, monkeypatch
):
    s = make_scheduler(keep_awake=False)
    native = Windows()
    s._windows = native
    chosen = []
    release = threading.Event()
    started = threading.Event()
    calls = []

    def probe(_):
        calls.append(1)
        started.set()
        release.wait(5)
        return {"ready": False}

    monkeypatch.setattr("laptopscheduler.windows.powershell", probe)
    for index in range(100):
        s.date(id=f"network-{index}", requires_network=True)(
            lambda: pytest.fail("network unavailable")
        )
    s.date(id="other", priority=10)(lambda: chosen.append("ready"))
    try:
        prepare(s, clock)
        assert s._execute_one() and chosen == ["ready"]
        assert started.wait(2) and calls == [1]
        assert all(
            run.attempts == 0 for run in s.history(limit=101) if run.job_id != "other"
        )
        assert s.shutdown(timeout=0.1).state == "stopped"
    finally:
        release.set()


def test_reconcile_yields_and_rotates_with_tight_global_budget(
    make_scheduler, clock, monkeypatch
):
    s = make_scheduler()
    for index in range(8):
        s.interval(id=str(index), seconds=1, max_lateness=10, catch_up="all")(
            lambda: None
        )
    s._prepare(clock.now)
    clock.advance(5)
    monkeypatch.setattr("laptopscheduler.scheduler.SCAN_LIMIT", 5)
    for _ in range(15):
        s._reconcile(clock.now)
    assert {run.job_id for run in s.history(limit=100)} == {str(i) for i in range(8)}


def test_queue_latest_replaces_unstarted_live_work_only(make_scheduler, clock):
    s = make_scheduler()
    s.interval(id="job", seconds=2, overlap="queue_latest", catch_up="skip")(
        lambda: None
    )
    prepare(s, clock)
    for _ in range(3):
        clock.advance(2)
        s._reconcile(clock.now)
    latest, *older = s.history()
    assert latest.outcome == "pending"
    assert all(run.reason == "coalesced_live" and run.attempts == 0 for run in older)


def test_async_timeout_and_permanent_failure_are_durable(make_scheduler, clock):
    s = make_scheduler()
    cleaned = []

    @s.date(id="async", async_job=True, timeout_seconds=0.01, retries=())
    async def slow():
        try:
            await asyncio.sleep(60)
        finally:
            cleaned.append(True)

    @s.date(id="permanent")
    def permanent():
        raise PermanentFailure("bad input")

    assert s.run_due()["failed"] == 2
    assert cleaned == [True]
    assert s.history("async")[0].reason == "async_timeout"
    assert s.history("permanent")[0].reason == "permanent_failure"


def test_parallel_workers_and_resource_group_capacity(make_scheduler):
    s = make_scheduler(max_workers=2, keep_awake=False)
    entered = {name: threading.Event() for name in ("first", "same", "other")}
    release = threading.Event()
    for name, group, priority in (
        ("first", "disk", 0),
        ("same", "disk", 1),
        ("other", None, 2),
    ):

        def run(task=name):
            entered[task].set()
            release.wait(5)

        s.date(id=name, resource_group=group, priority=priority)(run)
    runner = threading.Thread(target=s.run)
    runner.start()
    try:
        assert entered["first"].wait(2) and entered["other"].wait(2)
        assert not entered["same"].is_set()
        state = s.shutdown(timeout=0.02)
        assert state.ownership_held and state.callback_active and state.claims_stopped
    finally:
        release.set()
        runner.join(5)
    assert not runner.is_alive()


def test_command_jobs_bound_time_and_track_exit(make_scheduler, tmp_path, clock):
    s = make_scheduler(keep_awake=False)
    result = tmp_path / "quoted café &.txt"
    s.add_command(
        id="write",
        trigger="date",
        argv=[
            sys.executable,
            "-c",
            "from pathlib import Path; import sys; Path(sys.argv[1]).write_text('ok')",
            str(result),
        ],
        working_directory=tmp_path,
        timeout_seconds=5,
    )
    s.add_command(
        id="timeout",
        trigger="date",
        argv=[sys.executable, "-c", "import time; time.sleep(60)"],
        working_directory=tmp_path,
        timeout_seconds=0.3,
        retries=(),
    )
    s.add_command(
        id="bad",
        trigger="date",
        argv=[sys.executable, "-c", "raise SystemExit(5)"],
        working_directory=tmp_path,
        timeout_seconds=5,
        retries=(),
    )
    s.run_due()
    assert result.read_text() == "ok"
    assert s.history("timeout")[0].reason == "command_timeout"
    assert s.history("bad")[0].reason == "command_exit_nonzero"


@pytest.mark.parametrize("forced_exit", [False, True])
def test_job_object_reclaims_grandchild(tmp_path, forced_exit):
    worker = tmp_path / "worker.py"
    marker = tmp_path / "child-pid"
    app_id = "tree-" + uuid.uuid4().hex
    database = tmp_path / "tree.sqlite3"
    child_code = "import subprocess,sys,time; from pathlib import Path; p=subprocess.Popen([sys.executable,'-c','import time; time.sleep(60)']); Path(sys.argv[1]).write_text(str(p.pid)); time.sleep(60)"
    worker.write_text(f"""import sys
from laptopscheduler import LaptopScheduler
with LaptopScheduler({app_id!r}, database={str(database)!r}, timezone='UTC', keep_awake=False) as scheduler:
    scheduler.add_command(id='tree', trigger='date', argv=[sys.executable, '-c', {child_code!r}, {str(marker)!r}],
                          working_directory={str(tmp_path)!r}, timeout_seconds={30 if forced_exit else 6})
    scheduler.run_due(timeout=12)
""")
    process = subprocess.Popen(
        [sys.executable, str(worker)], creationflags=subprocess.CREATE_NO_WINDOW
    )
    kernel = ctypes.WinDLL("kernel32", use_last_error=True)
    kernel.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
    kernel.OpenProcess.restype = wintypes.HANDLE
    kernel.WaitForSingleObject.argtypes = [wintypes.HANDLE, wintypes.DWORD]
    kernel.WaitForSingleObject.restype = wintypes.DWORD
    kernel.CloseHandle.argtypes = [wintypes.HANDLE]
    child_handle = None
    try:
        pid = wait_for(
            lambda: marker.read_text() if marker.exists() else None, timeout=15
        )
        child_handle = kernel.OpenProcess(0x00100000, False, int(pid))
        assert child_handle
        if forced_exit:
            process.kill()
        process.wait(timeout=10)
        assert kernel.WaitForSingleObject(child_handle, 4000) == 0
        with LaptopScheduler(app_id, database=database) as s:
            run = s.history("tree")[0]
            assert run.attempts == 1
            assert (
                any(event.kind == "interrupted" for event in run.events)
                if forced_exit
                else run.reason == "command_timeout"
            )
    finally:
        if child_handle:
            kernel.CloseHandle(child_handle)
        if process.poll() is None:
            process.kill()
            process.wait(timeout=10)


def test_runtime_secret_reference_defers_and_redacts(
    make_scheduler, clock, monkeypatch
):
    s = make_scheduler()

    @s.date(
        id="job", secret_env={"credential": "LAPTOPSCHEDULER_TEST_SECRET"}, retries=()
    )
    def job(*, credential):
        raise ValueError(f"Service rejected {credential}")

    prepare(s, clock)
    monkeypatch.delenv("LAPTOPSCHEDULER_TEST_SECRET", raising=False)
    assert not s._execute_one()
    monkeypatch.setenv("LAPTOPSCHEDULER_TEST_SECRET", "test-sentinel")
    assert s._execute_one()
    assert s.history()[0].error == "ValueError: Service rejected [redacted]"


def test_history_snapshot_survives_top_row_deletion_and_insert(make_scheduler):
    s = make_scheduler()
    s.date(id="job")(lambda: None)
    ids = [s.run_job("job") for _ in range(3)]
    with read_ledger(s.database) as (db, _, __):
        first = history_page(db, limit=1)
    assert first["runs"][0]["run_id"] == ids[-1]
    with s._store.transaction() as db:
        db.execute("DELETE FROM events WHERE run_id=?", (ids[-1],))
        db.execute("DELETE FROM runs WHERE id=?", (ids[-1],))
    s.run_job("job")
    with read_ledger(s.database) as (db, _, __):
        second = history_page(db, cursor=first["next_cursor"], limit=10)
    assert [run["run_id"] for run in second["runs"]] == ids[-2::-1]


def test_preview_dst_folds_and_installed_cli(make_scheduler, capsys):
    start = datetime.fromisoformat("2026-11-01T00:00:00-07:00").timestamp()
    stop = datetime.fromisoformat("2026-11-01T03:00:00-08:00").timestamp()
    report = preview_schedule(
        "cron",
        {"hour": 1, "minute": 30},
        start=start,
        until=stop,
        timezone="America/Los_Angeles",
        catch_up="all",
    )
    assert [row["fold"] for row in report["occurrences"]] == [0, 1]
    s = make_scheduler()
    assert main(["--database", str(s.database), "status", "--json"]) == 0
    assert json.loads(capsys.readouterr().out)["schema"] == SCHEMA_VERSION
    second_process = subprocess.run(
        [
            sys.executable,
            "-m",
            "laptopscheduler",
            "--database",
            str(s.database),
            "history",
            "--json",
        ],
        capture_output=True,
        check=True,
        text=True,
    )
    assert json.loads(second_process.stdout)["runs"] == []


@pytest.mark.parametrize("catch_up", ["all", "latest", "skip"])
def test_preview_matches_offline_interval_reconciliation(
    make_scheduler, clock, catch_up
):
    s = make_scheduler(timezone="UTC")
    start = clock.now - 120
    options = {"start_date": datetime.fromtimestamp(start, s.timezone), "seconds": 60}

    @s.interval(id="report", catch_up=catch_up, max_lateness=120, **options)
    def report():
        pytest.fail("Planning must not invoke callbacks")

    preview = preview_schedule(
        "interval",
        options,
        start=start,
        until=clock.now,
        catch_up=catch_up,
        max_lateness=120,
    )
    expected = [
        row["utc"] for row in preview["occurrences"] if row["reason"] == "queued"
    ]
    assert s.history() == ()
    prepare(s, clock)
    assert (
        sorted(
            run.scheduled_time.isoformat().replace("+00:00", "Z") for run in s.history()
        )
        == expected
    )


def test_cli_replay_keeps_request_and_occurrence_identity(
    make_scheduler, clock, capsys
):
    s = make_scheduler(timezone="UTC")
    scheduled = clock.now - 15
    stamp = datetime.fromtimestamp(scheduled, s.timezone)
    options = {"id": "report", "run_date": stamp, "max_lateness": 20, "retries": ()}

    @s.date(**options)
    def initial_report():
        raise PermanentFailure("initial failure")

    assert s.run_due()["failed"] == 1
    original = s.history()[0]
    s.shutdown()

    s = make_scheduler()
    seen = []
    s.date(**options, with_context=True)(
        lambda *, run_context: seen.append(run_context)
    )
    payload = {"since": scheduled, "until": scheduled, "limit": 1, "reason": "repair"}
    cli = ["--database", str(s.database)]
    replay = [
        "replay",
        "report",
        "--since",
        stamp.isoformat(),
        "--until",
        stamp.isoformat(),
        "--reason",
        "repair",
        "--token",
        "first",
        "--wait",
        "0",
    ]
    assert main([*cli, *replay]) == 6
    assert json.loads(capsys.readouterr().out)["state"] == "received"
    assert s.run_due()["succeeded"] == 1
    assert main([*cli, "request", "first", "--details"]) == 0
    request = json.loads(capsys.readouterr().out)
    assert request["state"] == "completed" and request["replay_reason"] == "repair"
    assert request["outcomes"] == {seen[0].run_id: "succeeded"}
    assert seen[0].source_run_id == original.run_id
    assert seen[0].run_id != original.run_id and seen[0].scheduled_time == stamp
    assert seen[0].expires_at.timestamp() == clock.now + 20
    s.shutdown()

    s = make_scheduler()
    s.date(**options)(lambda: pytest.fail("A succeeded window must be skipped"))
    assert main([*cli, *replay]) == 0
    assert json.loads(capsys.readouterr().out)["outcomes"] == request["outcomes"]
    assert (
        control(s.database, s.app_id, "second", "replay", "report", payload, 0)["state"]
        == "received"
    )
    s.run_due()
    assert len(s.history()) == 2
    assert s.jobs()[0].next_scheduled_time is None
    control(
        s.database,
        s.app_id,
        "override",
        "replay",
        "report",
        {**payload, "include_success": True},
        0,
    )
    s._apply_controls()
    clock.advance(21)
    assert s.run_due()["expired"] == 1


def test_empty_export_and_operator_health(make_scheduler, clock, capsys):
    s = make_scheduler()
    cli = ["--database", str(s.database)]
    assert main([*cli, "history", "export", "--fields", "unknown"]) == 5
    assert "Unknown export field" in capsys.readouterr().err
    s.date(id="queue", overlap="queue", max_pending=1)(lambda: None)
    s.run_job("queue")
    prepare(s, clock)
    s._heartbeat(clock.now)
    clock.advance(16)
    assert main([*cli, "status"]) == 0
    status = json.loads(capsys.readouterr().out)
    assert {alert["reason"] for alert in status["alerts"]} == {
        "heartbeat_stale",
        "queue_full",
    }
    assert main([*cli, "maintenance", "status"]) == 0
    maintenance = json.loads(capsys.readouterr().out)
    assert maintenance["outstanding_by_age"]["under_day"] == 1
    assert (
        main([*cli, "history", "export", "--format", "csv", "--fields", "outcome"]) == 0
    )
    assert set(capsys.readouterr().out.splitlines()) == {
        "outcome",
        "pending",
        "skipped",
    }


def test_dashboard_uses_live_read_only_history(make_scheduler, tmp_path, clock):
    s = make_scheduler(timezone="UTC")
    s.date(id="=report", catch_up="skip")(lambda: None)
    for _ in range(51):
        s.run_job("=report")
    prepare(s, clock)
    s._heartbeat(clock.now)
    previous = [run.run_id for run in s.history()]
    address_file = tmp_path / "dashboard.txt"
    with address_file.open("w") as output:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "laptopscheduler",
                "--database",
                str(s.database),
                "dashboard",
            ],
            stdout=output,
            creationflags=subprocess.CREATE_NO_WINDOW,
        )
        try:
            url = wait_for(lambda: address_file.read_text().strip())
            with urlopen(url, timeout=5) as page:
                assert page.headers["Cache-Control"] == "no-store"
                body = page.read().decode()
                assert "Older runs" in body and "Queue age (s)" in body
            with urlopen(url + "?format=csv", timeout=5) as export:
                rows = export.read().decode().splitlines()
                assert len(rows) == 51
                assert all(",'=report," in row for row in rows[1:])
            with pytest.raises(HTTPError, match="404"):
                urlopen(url.rsplit("/", 1)[0] + "/missing", timeout=5)
            assert [run.run_id for run in s.history()] == previous
        finally:
            process.terminate()
            process.wait(timeout=5)


def test_invalid_reload_rolls_back_all_declarations(make_scheduler, tmp_path, clock):
    s = make_scheduler(timezone="UTC")
    s.interval(id="original", seconds=30)(lambda: None)
    prepare(s, clock)
    before = s.jobs()
    config = tmp_path / "new.toml"
    config.write_text(f'''version = 1
[app]
id = "{s.app_id}"
[jobs.changed]
trigger = "interval"
callable = "time:time"
[jobs.changed.schedule]
seconds = 60
[jobs.bad]
trigger = "date"
callable = "math:missing"
''')
    with pytest.raises(ValueError, match="jobs.bad"):
        reload_config(s, config)
    assert s.jobs() == before


def test_brief_writer_contention_retries_without_claiming_twice(make_scheduler, clock):
    s = make_scheduler()
    s.date(id="job")(lambda: None)
    prepare(s, clock)
    locked = threading.Event()

    def hold():
        with closing(sqlite3.connect(s.database)) as db:
            db.execute("BEGIN IMMEDIATE")
            locked.set()
            time.sleep(0.06)

    blocker = threading.Thread(target=hold)
    blocker.start()
    assert locked.wait(1)
    assert s._execute_one()
    blocker.join(2)
    assert [(run.outcome, run.attempts) for run in s.history()] == [("succeeded", 1)]
