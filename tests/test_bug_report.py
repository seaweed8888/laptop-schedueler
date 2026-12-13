import inspect
import shutil
import sqlite3
import sys
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from math import inf, nextafter
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from laptopscheduler import LaptopScheduler, scheduler
from laptopscheduler.storage import as_datetime


@pytest.mark.parametrize("rewind", [6, 12])
def test_latest_scan_rewinds_safely_and_refreshes_on_each_restart(
    make_scheduler, clock, monkeypatch, rewind
):
    monkeypatch.setattr(scheduler, "SCAN_LIMIT", 10)
    base = clock.now
    options = dict(id="job", second="*", start_date=as_datetime(base))
    s = make_scheduler()
    s.cron(**options)(lambda: None)
    s._prepare(clock.now)
    clock.now = base + 18
    assert s._reconcile(clock.now)
    clock.now = base + rewind
    assert not s._reconcile(clock.now)
    assert s.history()[0].scheduled_time.timestamp() == clock.now
    assert s._execute_one()
    first = s.history()[0].run_id
    clock.now = base + 26
    assert s._reconcile(clock.now)
    for elapsed in (38, 50):
        s.shutdown()
        clock.now = base + elapsed
        s = make_scheduler()
        s.cron(**options)(lambda: None)
        s._prepare(clock.now)
        assert s._reconcile(clock.now)
        assert [r.run_id for r in s.history()] == [first]
    while s._reconcile(clock.now):
        assert len(s.history()) == 1
    assert s._execute_one()
    latest, original = s.history()
    assert latest.scheduled_time.timestamp() == base + 50
    assert latest.attempts == 1
    assert original.run_id == first and original.outcome == "succeeded"


def test_all_keeps_batch_remainder_and_legacy_due_does_not_claim_early(
    make_scheduler, clock, monkeypatch
):
    monkeypatch.setattr(scheduler, "BATCH_SIZE", 5)
    base = clock.now
    s = make_scheduler()
    s.cron(id="job", second="*", start_date=as_datetime(base), catch_up="all")(
        lambda: None
    )
    clock.advance(12)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    for _ in range(5):
        assert s._execute_one()
    first_ids = {r.run_id for r in s.history()}
    clock.now = base + 6
    s._reconcile(clock.now)
    assert s.jobs()[0].reconciliation_target.timestamp() == base + 12
    with s._store.transaction() as db:
        db.execute("UPDATE runs SET due=? WHERE state='pending'", (base,))
    clock.now = base + 5
    assert s._execute_one()
    assert not s._execute_one()
    assert [
        r.attempts for r in s.history() if r.scheduled_time.timestamp() == base + 6
    ] == [0]
    clock.now = base + 12
    for _ in range(8):
        s._reconcile(clock.now)
        s._execute_one()
    assert {r.scheduled_time.timestamp() for r in s.history()} == set(
        range(int(base), int(base) + 13)
    )
    assert first_ids <= {r.run_id for r in s.history()}
    assert all(r.outcome == "succeeded" and r.attempts == 1 for r in s.history())


def test_claim_uses_wall_clock_before_rounding(make_scheduler, clock):
    now = clock.now
    s = make_scheduler()
    s.date(id="job", run_date=as_datetime(now))(lambda: None)
    s._prepare(now)
    s._reconcile(now)

    def rewind_from_probe(job):
        clock.now = nextafter(now, -inf)
        return True

    s._windows.ready = rewind_from_probe
    assert not s._execute_one()
    assert not s._execute_one()
    assert s.history()[0].attempts == 0
    clock.now = now
    s._windows.ready = lambda job: True
    assert s._execute_one()


def test_latest_rewinds_when_wall_clock_moves_mid_scan(
    make_scheduler, clock, monkeypatch
):
    base = clock.now
    s = make_scheduler()
    s.cron(id="job", second="*", start_date=as_datetime(base))(lambda: None)
    s._prepare(clock.now)
    clock.advance(5)
    after = s._after

    def rewind(trigger, stamp):
        clock.now = base + 2
        return after(trigger, stamp)

    monkeypatch.setattr(s, "_after", rewind)
    assert s._reconcile(base + 5)
    assert s.history() == ()
    assert s._store.db.execute("SELECT candidate FROM jobs").fetchone()[0] is None
    assert not s._reconcile(clock.now)
    assert s.history()[0].scheduled_time.timestamp() == clock.now


def test_latest_discards_expired_candidate_and_keeps_committed_pending(
    make_scheduler, clock, monkeypatch
):
    monkeypatch.setattr(scheduler, "SCAN_LIMIT", 4)
    base = clock.now
    options = dict(id="job", second="*", start_date=as_datetime(base), max_lateness=6)
    s = make_scheduler()
    s.cron(**options)(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    old = s.history()[0]
    clock.advance(5)
    assert s._reconcile(clock.now)
    s.shutdown()
    clock.now = base + 11
    s = make_scheduler()
    s.cron(**options)(lambda: None)
    s._prepare(clock.now)
    while s._reconcile(clock.now):
        pass
    latest, pending = s.history()
    assert (
        latest.scheduled_time.timestamp() == clock.now and latest.outcome == "skipped"
    )
    assert pending.run_id == old.run_id and pending.outcome == "pending"
    assert s._execute_one()
    assert s.history()[1].outcome == "expired"


def test_generator_callables_and_lazy_return_values(make_scheduler, clock):
    called = []

    def generator():
        called.append(True)
        yield 1

    class GeneratorJob:
        __call__ = staticmethod(generator)

    async def async_generator():
        called.append(True)
        yield 1

    async def coroutine():
        called.append(True)

    s = make_scheduler()
    for function in (generator, GeneratorJob(), async_generator, coroutine):
        with pytest.raises(ValueError, match="synchronous"):
            s.date(id="invalid")(function)
    lazy = [generator(), async_generator(), coroutine()]
    for index, result in enumerate(lazy):
        s.date(id=str(index), retries=())(lambda result=result: result)
        s.run_job(str(index))
    s.date(id="value", retries=())(lambda: 42)
    s.run_job("value")
    s._prepare(clock.now)
    while s._execute_one():
        pass
    assert {r.job_id: r.outcome for r in s.history()} == {
        "0": "failed",
        "1": "failed",
        "2": "failed",
        "value": "succeeded",
    }
    assert not called
    assert lazy[0].gi_frame is lazy[1].ag_frame is lazy[2].cr_frame is None
    assert inspect.getgeneratorstate(lazy[0]) == inspect.GEN_CLOSED


def test_schema_one_equivalent_cron_keeps_missed_occurrence(tmp_path, clock):
    clock.now = datetime(2026, 12, 1, 8, tzinfo=timezone.utc).timestamp()
    base = clock.now
    path = tmp_path / "legacy.sqlite3"
    shutil.copyfile(Path(__file__).with_name("fixtures") / "schema1.sqlite3", path)
    app_id = "fixture-" + uuid.uuid4().hex
    with sqlite3.connect(path) as db:
        db.execute("UPDATE metadata SET value=? WHERE key='app_id'", (app_id,))
        db.execute(
            """INSERT INTO jobs(id,fingerprint,trigger,timezone,cursor,catch_up,priority)
            VALUES ('job',?,'cron','UTC',?,'latest',0)""",
            ('["cron", {"hour": 9, "timezone": "UTC"}]', base + 3600),
        )
    clock.advance(7200)
    with LaptopScheduler(app_id, timezone="UTC", database=path) as s:
        s.cron(id="job", hour=9, minute=0, max_lateness=21600)(lambda: None)
        s._prepare(clock.now)
        s._reconcile(clock.now)
        assert s.history("job")[0].scheduled_time.timestamp() == base + 3600


@pytest.mark.parametrize("older_fingerprint", [None, "schema1", "schema2"])
def test_equivalent_cron_expressions_keep_progress(
    make_scheduler, clock, older_fingerprint
):
    clock.now = datetime(2026, 11, 30, 8, tzinfo=timezone.utc).timestamp()
    base = clock.now
    s = make_scheduler(timezone="UTC")
    s.cron(id="job", hour="9,10", day_of_week="mon", minute="*/1")(lambda: None)
    s._prepare(clock.now)
    path = s.database
    s.shutdown()
    if older_fingerprint is not None:
        with sqlite3.connect(path) as db:
            if older_fingerprint == "schema1":
                fingerprint = '["cron", {"hour":"9,10","day_of_week":"mon","minute":"*/1","timezone":"UTC"}]'
            else:
                fingerprint = (
                    '{"kind":"cron","timezone":"UTC","fields":'
                    '["*","*","*","*","mon","9,10","*/1","0"],"dates":["None","None"]}'
                )
            db.execute("UPDATE jobs SET fingerprint=?", (fingerprint,))
    clock.now = base + 3660
    s = make_scheduler()
    s.cron(id="job", hour="9-10", day_of_week=0, minute="*")(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert [r.scheduled_time.timestamp() for r in s.history()] == [base + 3660]


def test_legacy_fixed_offset_cron_keeps_progress(make_scheduler, clock):
    clock.now = datetime(2026, 12, 1, 3, tzinfo=timezone.utc).timestamp()
    base = clock.now
    offset = timezone(timedelta(hours=5))
    s = make_scheduler()
    s.cron(id="job", hour=9, timezone=offset)(lambda: None)
    s._prepare(clock.now)
    with s._store.transaction() as db:
        db.execute(
            "UPDATE jobs SET fingerprint=?",
            ('["cron", {"hour": 9, "timezone": "UTC+05:00"}]',),
        )
    s.shutdown()
    clock.now = base + 7200
    s = make_scheduler()
    s.cron(id="job", hour=9, timezone=offset)(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert [r.scheduled_time.timestamp() for r in s.history()] == [base + 3600]


def test_equivalent_interval_units_and_offset_keep_progress(make_scheduler, clock):
    base = clock.now
    s = make_scheduler(timezone="UTC")
    s.interval(id="job", minutes=1, start_date=as_datetime(base), catch_up="all")(
        lambda: None
    )
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert s._execute_one()
    original = s.history()[0].run_id
    s.shutdown()
    clock.advance(125)
    s = make_scheduler()
    offset = timezone(timedelta(hours=-8))
    s.interval(
        id="job",
        seconds=60,
        start_date=as_datetime(base).astimezone(offset),
        catch_up="all",
    )(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert [r.scheduled_time.timestamp() - base for r in s.history()] == [120, 60, 0]
    assert s.history()[-1].run_id == original


def test_legacy_interval_cursor_is_realigned_without_rewriting_runs(
    make_scheduler, clock
):
    base = clock.now
    s = make_scheduler(timezone="UTC")
    s.interval(id="job", seconds=0.1, catch_up="all")(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert s._execute_one()
    original = s.history()[0].run_id
    with s._store.transaction() as db:
        db.execute(
            "UPDATE jobs SET fingerprint=?,cursor=?",
            ('["interval", {"seconds": 0.1, "timezone": "UTC"}]', base + 0.099998),
        )
    s.shutdown()
    clock.advance(0.2)
    s = make_scheduler()
    s.interval(id="job", seconds=0.1, catch_up="all")(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert [r.scheduled_time.timestamp() for r in s.history()] == [
        base + 0.2,
        base + 0.1,
        base,
    ]
    assert s.history()[-1].run_id == original


def test_failed_declaration_and_failed_activation_preserve_active_set(
    make_scheduler, clock
):
    s = make_scheduler(timezone="UTC")
    s.cron(id="job", hour=9)(lambda: None)
    s.date(id="paused")(lambda: None)
    s.pause_job("paused")
    s._prepare(clock.now)
    path = s.database
    s.shutdown()

    def active_rows():
        with sqlite3.connect(path) as db:
            return db.execute("SELECT * FROM jobs ORDER BY id").fetchall()

    original = active_rows()
    clock.advance(3600)
    s = make_scheduler()
    s.cron(id="job", hour=12)(lambda: None)
    with pytest.raises(ValueError):
        s.cron(id="invalid", minute=75)(lambda: None)
    s.shutdown()
    assert active_rows() == original
    s = make_scheduler()
    s.cron(id="job", hour=12)(lambda: None)
    s._store.db.set_authorizer(
        lambda action, arg, *_: (
            sqlite3.SQLITE_DENY
            if action == sqlite3.SQLITE_TRANSACTION and arg == "COMMIT"
            else sqlite3.SQLITE_OK
        )
    )
    with pytest.raises(sqlite3.DatabaseError, match="not authorized"):
        s.run()
    assert active_rows() == original


def test_timezone_validation_discovery_and_repair(make_scheduler, monkeypatch):
    s = make_scheduler(timezone="UTC")
    path = s.database
    s.shutdown()
    for invalid in ("", 5, "Unknown/Timezone"):
        with pytest.raises(ValueError, match="timezone"):
            make_scheduler(timezone=invalid)

    def fail_discovery():
        raise RuntimeError("discovery failed")

    monkeypatch.setattr(scheduler, "get_localzone_name", fail_discovery)
    s = make_scheduler()
    assert s.timezone.key == "UTC"
    s.shutdown()
    with pytest.raises(ValueError, match="specify timezone"):
        make_scheduler("fresh")
    assert make_scheduler("fresh", timezone="UTC").timezone.key == "UTC"
    with sqlite3.connect(path) as db:
        db.execute("UPDATE metadata SET value='' WHERE key='timezone'")
    with pytest.raises(ValueError, match="Invalid saved timezone"):
        make_scheduler()
    s = make_scheduler(timezone="America/Los_Angeles")
    assert s.timezone.key == "America/Los_Angeles"


@pytest.mark.parametrize(
    "start_fold,end_minute,end_fold,expected",
    [(0, 45, 0, [8]), (0, 15, 1, [8]), (0, 30, 1, [8, 9]), (1, 30, 1, [9])],
)
def test_cron_fold_bounds_are_inclusive_utc_instants(
    make_scheduler, clock, start_fold, end_minute, end_fold, expected
):
    zone = ZoneInfo("America/Los_Angeles")
    clock.now = datetime(2026, 11, 1, 11, tzinfo=timezone.utc).timestamp()
    s = make_scheduler(timezone=zone.key)
    s.cron(
        id="job",
        hour=1,
        minute=30,
        catch_up="all",
        start_date=datetime(2026, 11, 1, 1, 30, tzinfo=zone, fold=start_fold),
        end_date=datetime(2026, 11, 1, 1, end_minute, tzinfo=zone, fold=end_fold),
    )(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    assert sorted(r.scheduled_time.hour for r in s.history()) == expected


@pytest.mark.parametrize(
    "tick,first", [(499999, 200000), (500000, 200000), (500001, 300000)]
)
def test_subsecond_interval_lateness_boundary(make_scheduler, clock, tick, first):
    base = as_datetime(clock.now)
    clock.now = (base + timedelta(microseconds=tick)).timestamp()
    s = make_scheduler()
    for policy in ("all", "latest"):
        s.interval(
            id=policy, seconds=0.1, start_date=base, max_lateness=0.3, catch_up=policy
        )(lambda: None)
    s._prepare(clock.now)
    s._reconcile(clock.now)
    all_times = sorted(r.scheduled_time for r in s.history("all"))
    assert all_times[0] == base + timedelta(microseconds=first)
    assert s.history("latest")[0].scheduled_time == all_times[-1]
    while s._execute_one():
        pass
    assert all(r.outcome == "succeeded" for r in s.history())


@pytest.mark.parametrize(
    "units",
    [
        {},
        {"seconds": 0},
        {"seconds": -1},
        {"minutes": 1, "seconds": -60},
        {"seconds": 1e-9},
        {"seconds": float("inf")},
        {"weeks": 10**100},
    ],
)
def test_nonpositive_or_unrepresentable_intervals_fail_registration(
    make_scheduler, units
):
    s = make_scheduler()
    with pytest.raises(ValueError, match="interval"):
        s.interval(id="job", **units)(lambda: None)
    assert s.jobs() == ()


def test_duration_validation_and_legacy_corrupt_history(make_scheduler, clock):
    s = make_scheduler()
    for invalid in (-1, float("nan"), float("inf"), 1e20, 10**1000):
        with pytest.raises(ValueError, match="retry"):
            s.date(id="job", retries=(invalid,))(lambda: None)
        with pytest.raises(ValueError, match="max_lateness"):
            s.date(id="job", max_lateness=invalid)(lambda: None)
    s.date(
        id="job", retries=(scheduler.MAX_DURATION,), max_lateness=scheduler.MAX_DURATION
    )(lambda: None)
    healthy = s.run_job("job")
    corrupt = s.run_job("job")
    with s._store.transaction() as db:
        db.execute("UPDATE runs SET due=? WHERE id=?", (1e20, corrupt))
    rows = {row.run_id: row for row in s.history()}
    assert rows[healthy].next_attempt_at == as_datetime(clock.now)
    assert rows[corrupt].next_attempt_at is None
    assert rows[corrupt].invalid_timestamps == (("due", "1e+20"),)


@pytest.mark.parametrize(
    "operation", ["run_job", "pause_job", "resume_job", "history", "jobs"]
)
def test_public_operations_linearize_with_shutdown(
    make_scheduler, monkeypatch, operation
):
    s = make_scheduler()
    s.date(id="job")(lambda: None)
    entered, release = threading.Event(), threading.Event()
    check = s._check_open

    def guarded():
        check()
        entered.set()
        assert release.wait(5)

    monkeypatch.setattr(s, "_check_open", guarded)
    call = getattr(s, operation)
    args = () if operation in ("history", "jobs") else ("job",)
    with ThreadPoolExecutor(2) as pool:
        request = pool.submit(call, *args)
        assert entered.wait(5)
        stopped = pool.submit(s.shutdown)
        release.set()
        result = request.result(timeout=5)
        stopped.result(timeout=5)
    s.shutdown()
    with pytest.raises(RuntimeError, match="shut down"):
        call(*args)
    if operation == "run_job":
        assert make_scheduler().history()[0].run_id == result


def test_reserved_path_case_identity_and_explicit_path(tmp_path, monkeypatch):
    monkeypatch.setenv("LOCALAPPDATA", str(tmp_path))
    for app_id in ("NUL", "con", "COM1"):
        with pytest.raises(ValueError, match="reserved"):
            LaptopScheduler(app_id, timezone="UTC")
    app_id = f"MixedCase-{uuid.uuid4().hex}"
    s = LaptopScheduler(app_id, timezone="UTC")
    assert s.database == tmp_path / "LaptopScheduler" / app_id / "ledger.sqlite3"
    with pytest.raises(RuntimeError, match="owns"):
        LaptopScheduler(app_id.lower(), database=tmp_path / "other.sqlite3")
    s.shutdown()
    monkeypatch.delenv("LOCALAPPDATA")
    with pytest.raises(ValueError, match="LOCALAPPDATA"):
        LaptopScheduler(app_id.lower())
    reopened = LaptopScheduler(app_id.lower(), database=s.database)
    try:
        assert reopened.app_id == app_id
    finally:
        reopened.shutdown()


def test_unsupported_platform_precedes_path_and_environment(tmp_path, monkeypatch):
    monkeypatch.setattr(sys, "platform", "linux")
    monkeypatch.delenv("LOCALAPPDATA", raising=False)
    path = tmp_path / "untouched" / "ledger.sqlite3"
    with pytest.raises(OSError, match="requires Windows"):
        LaptopScheduler("test", timezone="UTC")
    with pytest.raises(OSError, match="requires Windows"):
        LaptopScheduler("test", timezone="UTC", database=path)
    assert not path.parent.exists()


@pytest.mark.parametrize("delay,queued", [(30, True), (30.000001, False)])
def test_skip_grace_only_applies_to_discovery(make_scheduler, clock, delay, queued):
    start = clock.now
    s = make_scheduler()
    s.date(id="job", run_date=as_datetime(start + 1), catch_up="skip")(lambda: None)
    s._prepare(start)
    clock.now = start + 1 + delay
    s._reconcile(clock.now)
    assert bool(s.history()) is queued
    clock.now = start + 3600
    assert s._execute_one() is queued
    if queued:
        assert s.history()[0].outcome == "succeeded"
