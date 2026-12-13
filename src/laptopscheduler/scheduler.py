"""Declarations, bounded reconciliation, and a single durable worker."""

import asyncio
import inspect
import json
import logging
import os
import queue
import re
import sqlite3
import sys
import threading
import time
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from datetime import timezone as utc_timezone
from pathlib import Path
from typing import Callable, ParamSpec, TypeVar
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from apscheduler.triggers.cron import CronTrigger
from apscheduler.triggers.cron.expressions import AllExpression, RangeExpression
from apscheduler.triggers.cron.fields import MAX_VALUES, MIN_VALUES
from apscheduler.triggers.date import DateTrigger
from apscheduler.triggers.interval import IntervalTrigger
from tzlocal import get_localzone_name

from .command import CommandFailure, command_callback
from .models import (
    JobSnapshot,
    RunContext,
    RunSnapshot,
    SchedulerEvent,
    ShutdownStatus,
    StartupStatus,
)
from .operator import (
    create_request,
    ledger_path,
    validate_app_id,
    validate_request_payload,
)
from .storage import (
    DIAGNOSTIC_LIMIT,
    Store,
    as_datetime,
    deadline,
    last_finished_run,
    micros,
    storage_reason,
)
from .windows import Ownership, Readiness, Windows, require_windows, startup

UTC = utc_timezone.utc
SCAN_LIMIT = 1000
BATCH_SIZE = 100
RECONCILE_SECONDS = 0.05
LOGGER = logging.getLogger("laptopscheduler")
P = ParamSpec("P")
R = TypeVar("R")
MAX_DURATION = 100 * 366 * 86400
INTERVAL_UNITS = ("weeks", "days", "hours", "minutes", "seconds")


@dataclass
class Job:
    id: str
    function: object
    trigger: object
    catch_up: str
    max_lateness: float
    retries: tuple[float, ...]
    priority: int
    requires_network: bool
    requires_ac: bool
    idle_seconds: float
    args_json: str
    kwargs_json: str
    fingerprint: str
    timezone: str
    anchor: float | None
    cursor: float | None
    signature: inspect.Signature
    with_context: bool
    overlap: str
    max_pending: int | None
    max_manual_pending: int | None
    backfill_limit: int
    backfill_age: float
    min_battery_percent: int | None
    allow_battery_saver: bool
    keep_awake: bool | None
    allow_awake_failure: bool
    after_success: str | None
    async_job: bool
    timeout: float | None
    concurrency: int
    resource_group: str | None
    allowed_hours: tuple[int, int] | None
    blackouts: tuple[tuple[float, float], ...]
    holidays: frozenset
    weekdays_only: bool
    calendar_zone: object
    endpoint_probe: object
    max_deferral: float | None
    command_key: str | None
    secret_env: dict[str, str]
    max_success_age: float | None


class PermanentFailure(Exception):
    """Fail this occurrence without additional attempts."""


class RetryAfter(Exception):
    """Change the delay for the next configured retry."""

    def __init__(self, seconds, message="Retry requested"):
        self.seconds = _seconds(seconds, "retry delay")
        super().__init__(message)


def _seconds(value, name, *, positive=False):
    if isinstance(value, timedelta):
        value = value.total_seconds()
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be seconds or timedelta")
    if not 0 <= value <= MAX_DURATION:
        raise ValueError(f"{name} must be between 0 and {MAX_DURATION} seconds")
    rounded = micros(value) / 1_000_000
    if positive and rounded == 0:
        raise ValueError(f"{name} must be at least one microsecond")
    return rounded


def _json(value):
    def validate(item):
        if type(item) in (str, int, float, bool, type(None)):
            return
        if type(item) is list:
            for child in item:
                validate(child)
            return
        if type(item) is dict and all(type(key) is str for key in item):
            for child in item.values():
                validate(child)
            return
        raise ValueError("Registered arguments must be JSON-compatible")

    validate(value)
    return json.dumps(value, allow_nan=False, sort_keys=True)


def _zone(name):
    if not isinstance(name, str) or not name:
        raise ValueError("timezone must be a nonempty IANA timezone name")
    try:
        return ZoneInfo(name)
    except (ValueError, ZoneInfoNotFoundError) as error:
        raise ValueError(f"Unknown timezone: {name!r}") from error


def _hours(window):
    if window is None:
        return None
    if not isinstance(window, (tuple, list)) or len(window) != 2:
        raise ValueError("allowed_hours requires two HH:MM values")
    if any(
        not isinstance(value, str)
        or not re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value)
        for value in window
    ):
        raise ValueError("allowed_hours requires two HH:MM values")
    start, end = (int(value[:2]) * 60 + int(value[3:]) for value in window)
    if start == end:
        raise ValueError("allowed_hours beginning and end must differ")
    return start, end


def calendar_rules(blackouts, holidays, zone):
    def stamp(value):
        moment = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        if moment.utcoffset() is None:
            moment = moment.replace(tzinfo=zone)
        return deadline(moment.timestamp(), 0)

    ranges = tuple(sorted((stamp(first), stamp(last)) for first, last in blackouts))
    if len(ranges) > 200 or any(first >= last for first, last in ranges):
        raise ValueError("blackouts require up to 200 increasing timestamp pairs")
    dates = frozenset(
        datetime.strptime(str(day), "%Y-%m-%d").date() for day in holidays
    )
    if len(dates) > 366:
        raise ValueError("holidays supports up to 366 dates")
    return ranges, dates


def calendar_allows(stamp, zone, blackouts, holidays, weekdays_only):
    if not (holidays or weekdays_only or blackouts):
        return True
    local = as_datetime(stamp).astimezone(zone)
    return (
        local.date() not in holidays
        and (not weekdays_only or local.weekday() < 5)
        and not any(first <= stamp < last for first, last in blackouts)
    )


def discovery_start(now, catch_up, age):
    return deadline(now, -min(30, age) if catch_up == "skip" else -age)


def _cron_fields(trigger):
    fields = []
    for field in trigger.fields:
        minimum, maximum = MIN_VALUES[field.name], MAX_VALUES[field.name]
        values, calendar_rules = set(), set()
        for expression in field.expressions:
            if isinstance(expression, RangeExpression):
                end = maximum if expression.last is None else expression.last
                values.update(range(expression.first, end + 1, expression.step or 1))
            elif type(expression) is AllExpression:
                if not expression.step or expression.step == 1:
                    fields.append(["*", []])
                    break
                values.update(range(minimum, maximum + 1, expression.step))
            else:
                calendar_rules.add(str(expression))
        else:
            if len(values) == maximum - minimum + 1:
                fields.append(["*", []])
            else:
                # A mask keeps sparse year expressions compact.
                mask = sum(1 << (value - minimum) for value in values)
                fields.append([hex(mask), sorted(calendar_rules)])
    return fields


def _trigger(kind, options, anchor, *, legacy=False, calendar=None):
    options = dict(options)
    zone = options["timezone"]
    if legacy and isinstance(zone, str) and zone.startswith(("UTC+", "UTC-")):
        options["timezone"] = datetime.fromisoformat(
            "2000-01-01T00:00:00" + zone[3:]
        ).tzinfo
    if kind == "interval":
        try:
            duration = timedelta(
                **{unit: options.get(unit, 0) for unit in INTERVAL_UNITS}
            )
        except (TypeError, ValueError, OverflowError) as error:
            raise ValueError("Invalid interval duration") from error
        if duration == timedelta(0) and legacy:
            duration = timedelta(seconds=1)
        _seconds(duration, "interval duration", positive=True)
        if options.get("start_date") is None:
            options["start_date"] = as_datetime(anchor)
        trigger = IntervalTrigger(**options)
        fields = [micros(trigger.interval_length)]
        dates = ("start_date", "end_date")
    elif kind == "date":
        if options.get("run_date") is None:
            options["run_date"] = as_datetime(anchor)
        trigger = DateTrigger(**options)
        fields = []
        dates = ("run_date",)
    else:
        trigger = CronTrigger(**options)
        fields = _cron_fields(trigger)
        dates = ("start_date", "end_date")

    for field in dates:
        value = getattr(trigger, field)
        if value is not None:
            setattr(trigger, field, value.astimezone(UTC))
    zone = getattr(trigger, "timezone", options["timezone"])
    timezone_name = str(zone)
    schedule_zone = UTC
    if kind == "cron":
        offset = (
            zone.utcoffset(None) if isinstance(zone, (utc_timezone, ZoneInfo)) else None
        )
        schedule_zone = zone if offset is None else utc_timezone(offset)
    fingerprint = {
        "kind": kind,
        "timezone": str(schedule_zone),
        "fields": fields,
        "dates": [str(getattr(trigger, field)) for field in dates],
    }
    if calendar is not None:
        zone, blackouts, holidays, weekdays_only = calendar
        if blackouts or holidays or weekdays_only:
            fingerprint["calendar"] = [
                1,
                zone.key,
                blackouts,
                sorted(day.isoformat() for day in holidays),
                weekdays_only,
            ]
    return trigger, json.dumps(fingerprint, sort_keys=True), timezone_name


def _declared_trigger(kind, options, now, old, calendar, *, anchor=None):
    if old is not None and old["anchor"] is not None:
        anchor = old["anchor"]
    trigger, fingerprint, zone = _trigger(
        kind, options, now if anchor is None else anchor, calendar=calendar
    )
    changed = old is not None and _stored_fingerprint(old) != fingerprint
    if changed:
        trigger, fingerprint, zone = _trigger(kind, options, now, calendar=calendar)
    return trigger, fingerprint, zone, changed


def _stored_fingerprint(row):
    fingerprint = row["fingerprint"]
    try:
        schedule = json.loads(fingerprint)
        if isinstance(schedule, list):
            kind, options = schedule
            return _trigger(kind, options, row["anchor"], legacy=True)[1]
        if schedule["kind"] != "cron":
            schedule["timezone"] = str(UTC)
        elif isinstance(schedule["fields"][0], str):
            options = dict(zip(CronTrigger.FIELD_NAMES, schedule["fields"]))
            schedule["fields"] = _cron_fields(CronTrigger(**options, timezone=UTC))
            try:
                offset = ZoneInfo(schedule["timezone"]).utcoffset(None)
            except ZoneInfoNotFoundError:
                offset = None
            if offset is not None:
                schedule["timezone"] = str(utc_timezone(offset))
        return json.dumps(schedule, sort_keys=True)
    except (KeyError, ValueError, TypeError, OverflowError, ZoneInfoNotFoundError):
        # A declaration that cannot be reconstructed is replaced prospectively.
        pass
    return fingerprint


async def _close_async_generator(generator):
    await generator.aclose()


class LaptopScheduler:
    """Own one app/database until shutdown. Declare jobs before calling run()."""

    def __init__(
        self,
        app_id: str,
        timezone: str | None = None,
        database: str | Path | None = None,
        *,
        keep_awake: bool = True,
        event_retention: timedelta = timedelta(days=90),
        payload_retention: float | timedelta = timedelta(days=90),
        error_redactor=None,
        max_workers: int = 1,
        priority_aging_seconds: float | None = None,
        event_hook=None,
        _defer_timezone_update=False,
    ):
        require_windows()
        validate_app_id(app_id)
        if type(keep_awake) is not bool:
            raise ValueError("keep_awake must be boolean")
        if type(max_workers) is not int or not 1 <= max_workers <= 32:
            raise ValueError("max_workers must be between 1 and 32")
        if error_redactor is not None and not callable(error_redactor):
            raise ValueError("error_redactor must be callable")
        if event_hook is not None and not callable(event_hook):
            raise ValueError("event_hook must be callable")
        self._priority_aging = (
            _seconds(priority_aging_seconds, "priority aging", positive=True)
            if priority_aging_seconds is not None
            else None
        )
        self.event_retention = _seconds(
            event_retention, "event_retention", positive=True
        )
        self.payload_retention = _seconds(
            payload_retention, "payload_retention", positive=True
        )
        explicit_zone = _zone(timezone) if timezone is not None else None

        def resolve_zone(saved):
            if explicit_zone is not None:
                return explicit_zone.key
            if saved is not None:
                try:
                    return _zone(saved).key
                except ValueError as error:
                    raise ValueError(
                        "Invalid saved timezone; reopen with an explicit valid timezone"
                    ) from error
            try:
                return _zone(get_localzone_name()).key
            except Exception as error:
                raise ValueError(
                    "Cannot discover local timezone; specify timezone explicitly"
                ) from error

        self.app_id = app_id
        if database is None:
            database = ledger_path(app_id)
        self.database = Path(database).expanduser().resolve()
        if self.database.exists() and self.database.stat().st_nlink > 1:
            raise ValueError("Ledger files with multiple hard links are unsupported")
        self.database.parent.mkdir(parents=True, exist_ok=True)
        self._ownership = Ownership(app_id, self.database)
        self._store = None
        opened_at = time.monotonic()
        try:
            self._store = Store(
                self.database,
                app_id,
                resolve_zone=resolve_zone,
                defer_timezone_update=_defer_timezone_update,
            )
            self.app_id = self._store.app_id
            self.timezone = _zone(self._store.timezone_name)
            self._windows = Windows()
            self._store.recover(time.time())
        except BaseException as error:
            self._log(
                storage_reason(error)
                if isinstance(error, sqlite3.Error)
                else "setup_failed",
                level=logging.ERROR,
                error_type=type(error).__name__,
            )
            if self._store is not None:
                self._store.close()
            self._ownership.close()
            raise
        self.keep_awake = keep_awake
        self.error_redactor = error_redactor
        self.max_workers = max_workers
        self._event_hook = event_hook
        self._events = queue.Queue(maxsize=128) if event_hook is not None else None
        self._event_thread = None
        self._jobs: dict[str, Job] = {}
        self._stop = threading.Event()
        self._cancel_commands = threading.Event()
        self._wake = threading.Event()
        self._work = threading.Event()
        self._windows.wake = self._work.set
        self._lifecycle = threading.RLock()
        self._quiescent = threading.Condition(self._lifecycle)
        self._closed_event = threading.Event()
        self._closer = None
        self._one_shot_thread = None
        self._worker = None
        self._workers = []
        self._active_callbacks = {}
        self._async_tasks = {}
        self._activity = threading.Lock()
        self._async = threading.local()
        self._reconcile_offset = 0
        self._last_health = None
        self._blocked = {}
        self._running = False
        self._closed = False
        self._fatal = None
        self._store.on_error = self._fail
        if self._store.migrated_from is not None:
            self._log(
                "ledger_initialized",
                from_schema=self._store.migrated_from,
                bytes=self.database.stat().st_size,
                elapsed=time.monotonic() - opened_at,
            )

    def cron(self, *, id: str, **options) -> Callable[[Callable[P, R]], Callable[P, R]]:
        return self._decorator("cron", id, **options)

    def interval(
        self, *, id: str, **options
    ) -> Callable[[Callable[P, R]], Callable[P, R]]:
        return self._decorator("interval", id, **options)

    def date(self, *, id: str, **options) -> Callable[[Callable[P, R]], Callable[P, R]]:
        return self._decorator("date", id, **options)

    def add_command(
        self,
        *,
        id: str,
        trigger: str,
        argv,
        working_directory,
        timeout_seconds,
        env_keys=(),
        **options,
    ):
        timeout = _seconds(timeout_seconds, "timeout_seconds", positive=True)
        if trigger not in ("cron", "interval", "date"):
            raise ValueError("Invalid command trigger")
        action, key = command_callback(
            argv, working_directory, timeout, env_keys, self._cancel_commands
        )
        self._decorator(trigger, id, _command_key=key, **options)(action)

    def _decorator(
        self,
        kind,
        id,
        *,
        catch_up="latest",
        max_lateness=timedelta(days=7),
        retries=(60, 300),
        overlap="skip",
        priority=0,
        requires_network=False,
        requires_ac=False,
        idle_seconds=0,
        args=(),
        kwargs=None,
        with_context=False,
        max_pending=None,
        max_manual_pending=None,
        backfill_limit=BATCH_SIZE,
        backfill_age=None,
        first_run="catch_up",
        min_battery_percent=None,
        allow_battery_saver=True,
        keep_awake=None,
        allow_awake_failure=False,
        after_success=None,
        async_job=False,
        timeout_seconds=None,
        concurrency=1,
        resource_group=None,
        allowed_hours=None,
        calendar_timezone=None,
        blackouts=(),
        holidays=(),
        weekdays_only=False,
        endpoint_probe=None,
        max_deferral=None,
        _registry=None,
        _command_key=None,
        secret_env=None,
        max_success_age=None,
        **trigger_args,
    ):
        if not isinstance(id, str) or not id or len(id) > 200:
            raise ValueError(
                "Job id must be a nonempty string of at most 200 characters"
            )
        if catch_up not in ("latest", "skip", "all") or overlap not in (
            "skip",
            "queue_latest",
            "queue",
        ):
            raise ValueError("Invalid catch_up or overlap policy")
        for name, cap in (
            ("max_pending", max_pending),
            ("max_manual_pending", max_manual_pending),
            ("backfill_limit", backfill_limit),
            ("concurrency", concurrency),
        ):
            if cap is not None and (type(cap) is not int or not 1 <= cap <= 10_000):
                raise ValueError(f"{name} must be between 1 and 10000")
        if overlap == "queue" and max_pending is None:
            raise ValueError("overlap='queue' requires max_pending")
        if backfill_limit is None or concurrency is None:
            raise ValueError("backfill_limit and concurrency must be positive integers")
        if first_run not in ("catch_up", "future"):
            raise ValueError("first_run must be 'catch_up' or 'future'")
        if min_battery_percent is not None and (
            type(min_battery_percent) is not int or not 0 <= min_battery_percent <= 100
        ):
            raise ValueError("min_battery_percent must be an integer from 0 to 100")
        for flag in (
            requires_ac,
            requires_network,
            with_context,
            allow_awake_failure,
            async_job,
            weekdays_only,
            allow_battery_saver,
        ):
            if type(flag) is not bool:
                raise ValueError("Job flags must be boolean")
        if keep_awake is not None and type(keep_awake) is not bool:
            raise ValueError("keep_awake must be boolean or None")
        for label, value in (
            ("after_success", after_success),
            ("resource_group", resource_group),
        ):
            if value is not None and (
                not isinstance(value, str) or not 1 <= len(value) <= 200
            ):
                raise ValueError(
                    f"{label} must be a nonempty string of at most 200 characters"
                )
        timeout = (
            None
            if timeout_seconds is None
            else _seconds(timeout_seconds, "timeout_seconds", positive=True)
        )
        if timeout is not None and not async_job:
            raise ValueError(
                "timeout_seconds on a Python callback requires async_job=True"
            )
        hours = _hours(allowed_hours)
        calendar_zone = (
            self.timezone if calendar_timezone is None else _zone(calendar_timezone)
        )
        blackout_ranges, holiday_dates = calendar_rules(
            blackouts, holidays, calendar_zone
        )
        if endpoint_probe is not None and not callable(endpoint_probe):
            raise ValueError("endpoint_probe must be a callable that returns a boolean")
        deferral = (
            None
            if max_deferral is None
            else _seconds(max_deferral, "max_deferral", positive=True)
        )

        success_age = (
            None
            if max_success_age is None
            else _seconds(max_success_age, "max_success_age", positive=True)
        )

        if "jitter" in trigger_args:
            raise ValueError("Trigger jitter is not supported")
        if type(priority) is not int or not -(2**63) <= priority < 2**63:
            raise ValueError("priority must be a signed 64-bit integer")
        lateness = _seconds(max_lateness, "max_lateness", positive=True)
        replay_age = (
            lateness
            if backfill_age is None
            else min(lateness, _seconds(backfill_age, "backfill_age"))
        )
        retry_seconds = tuple(_seconds(delay, "retry delay") for delay in retries)
        idle = _seconds(idle_seconds, "idle_seconds")
        if not isinstance(args, (list, tuple)) or (
            kwargs is not None and type(kwargs) is not dict
        ):
            raise ValueError("args must be a list/tuple; kwargs must be a JSON object")
        args_json, kwargs_json = (
            _json(list(args)),
            _json({} if kwargs is None else kwargs),
        )
        if with_context and kwargs is not None and "run_context" in kwargs:
            raise ValueError(
                "run_context is a reserved keyword for context-enabled jobs"
            )
        if secret_env is not None and (
            not isinstance(secret_env, dict)
            or any(
                not isinstance(key, str)
                or not key.isidentifier()
                or not isinstance(value, str)
                or not value
                or "\0" in value
                or "=" in value
                for key, value in secret_env.items()
            )
        ):
            raise ValueError(
                "secret_env must map callback keywords to environment variable names"
            )
        secret_env = dict(secret_env or {})
        if secret_env.keys() & (kwargs or {}).keys() or (
            with_context and "run_context" in secret_env
        ):
            raise ValueError(
                "Secret keyword conflicts with a declared callback argument"
            )

        def register(function):
            with self._lifecycle:
                self._check_open()
                registry = self._jobs if _registry is None else _registry
                if self._running and _registry is None:
                    raise RuntimeError("Declare jobs before run()")
                if id in registry:
                    raise ValueError(f"Duplicate job id: {id}")
                targets = (function, getattr(function, "__call__", None))
                if not callable(function) or any(
                    predicate(target)
                    for predicate in (
                        inspect.isasyncgenfunction,
                        inspect.isgeneratorfunction,
                    )
                    for target in targets
                ):
                    raise ValueError(
                        "Jobs must be synchronous, non-generator callables"
                    )
                if any(map(inspect.iscoroutinefunction, targets)) != async_job:
                    raise ValueError(
                        "Jobs must be synchronous unless declared with async_job=True"
                    )
                signature = inspect.signature(function)
                call_kwargs = {**json.loads(kwargs_json), **dict.fromkeys(secret_env)}
                if with_context:
                    call_kwargs["run_context"] = None
                signature.bind(*json.loads(args_json), **call_kwargs)
                now = time.time()
                options = dict(trigger_args)
                options.setdefault("timezone", self.timezone)
                with self._store.reading() as db:
                    old = db.execute("SELECT * FROM jobs WHERE id=?", (id,)).fetchone()
                trigger, fingerprint, timezone_name, changed = _declared_trigger(
                    kind,
                    options,
                    now,
                    old,
                    (calendar_zone, blackout_ranges, holiday_dates, weekdays_only),
                )
                if kind == "date":
                    anchor = trigger.run_date.timestamp()
                    deadline(anchor, lateness)
                elif kind == "interval":
                    anchor = trigger.start_date.timestamp()
                else:
                    anchor = None
                cursor = (
                    old["cursor"]
                    if old is not None and not changed
                    else self._next(
                        trigger,
                        deadline(
                            now,
                            0.000001 if changed or first_run == "future" else -lateness,
                        ),
                    )
                )
                registry[id] = Job(
                    id,
                    function,
                    trigger,
                    catch_up,
                    lateness,
                    retry_seconds,
                    priority,
                    requires_network,
                    requires_ac,
                    idle,
                    args_json,
                    kwargs_json,
                    fingerprint,
                    timezone_name,
                    anchor,
                    cursor,
                    signature,
                    with_context,
                    overlap,
                    max_pending,
                    max_manual_pending,
                    backfill_limit,
                    replay_age,
                    min_battery_percent,
                    allow_battery_saver,
                    keep_awake,
                    allow_awake_failure,
                    after_success,
                    async_job,
                    timeout,
                    concurrency,
                    resource_group,
                    hours,
                    blackout_ranges,
                    holiday_dates,
                    weekdays_only,
                    calendar_zone,
                    endpoint_probe,
                    deferral,
                    _command_key,
                    secret_env,
                    success_age,
                )
                return function

        return register

    @staticmethod
    def _interval_fire(trigger, bound, *, latest=False, legacy_cursor=False):
        anchor = micros(trigger.start_date.timestamp())
        step = micros(trigger.interval_length)
        delta = micros(bound) - anchor
        end = (
            micros(trigger.end_date.timestamp()) - anchor if trigger.end_date else None
        )
        if legacy_cursor:
            offset = max(0, (delta + step // 2) // step) * step
        elif latest:
            offset = (min(delta, end) if end is not None else delta) // step * step
        else:
            offset = max(0, -(-delta // step)) * step
        if offset < 0 or (end is not None and offset > end):
            return None
        return (anchor + offset) / 1_000_000

    @staticmethod
    def _next(trigger, lower):
        if isinstance(trigger, IntervalTrigger):
            return LaptopScheduler._interval_fire(trigger, lower)
        result = trigger.get_next_fire_time(None, as_datetime(lower))
        if result is None:
            return None
        stamp = result.timestamp()
        # DateTrigger ignores 'now'; a consumed date must not reopen.
        return stamp if micros(stamp) >= micros(lower) else None

    @staticmethod
    def _after(trigger, stamp):
        lower = deadline(stamp, 0.000001)
        if isinstance(trigger, IntervalTrigger):
            return LaptopScheduler._interval_fire(trigger, lower)
        result = trigger.get_next_fire_time(as_datetime(stamp), as_datetime(lower))
        if result is None:
            return None
        if result.timestamp() <= stamp:
            raise RuntimeError("Trigger did not advance in UTC")
        return result.timestamp()

    @staticmethod
    def _insert_job(db, job, *, enabled):
        db.execute(
            """INSERT INTO jobs(id,fingerprint,trigger,timezone,anchor,cursor,enabled,catch_up,priority)
            VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
            (
                job.id,
                job.fingerprint,
                str(job.trigger),
                job.timezone,
                job.anchor,
                job.cursor,
                enabled,
                job.catch_up,
                job.priority,
            ),
        )

    def _activate(self, db, now, registry=None):
        jobs = self._jobs if registry is None else registry
        for job in jobs.values():
            visited = {job.id}
            parent = job.after_success
            while parent is not None:
                if parent in visited or parent not in jobs:
                    raise ValueError(
                        f"Missing or cyclic after_success dependency for {job.id!r}"
                    )
                visited.add(parent)
                parent = jobs[parent].after_success
        for old in db.execute("SELECT id,cursor FROM jobs WHERE enabled=1").fetchall():
            if old["id"] not in jobs:
                db.execute("UPDATE jobs SET enabled=0 WHERE id=?", (old["id"],))
                self._store.decision(old["id"], "declaration_disabled", now, now, now)
        for job in jobs.values():
            old = db.execute("SELECT * FROM jobs WHERE id=?", (job.id,)).fetchone()
            if old is None:
                self._insert_job(db, job, enabled=True)
                continue
            cursor, target = old["cursor"], old["scan_target"]
            candidate, scan_start = old["candidate"], old["scan_start"]
            if not old["enabled"]:
                self._store.decision(job.id, "declaration_enabled", now, now, now)
            db.execute(
                "UPDATE runs SET reason=NULL WHERE job_id=? AND state='pending' "
                "AND reason='invocation_incompatible'",
                (job.id,),
            )
            if _stored_fingerprint(old) != job.fingerprint:
                self._store.decision(job.id, "schedule_changed", now, now, now)
                cursor = self._next(job.trigger, deadline(now, 0.000001))
                target = candidate = scan_start = None
            else:
                if old["catch_up"] != job.catch_up:
                    if candidate is not None:
                        cursor = scan_start if scan_start is not None else candidate
                    target = candidate = scan_start = None
                if (
                    cursor is not None
                    and isinstance(job.trigger, IntervalTrigger)
                    and old["fingerprint"].startswith("[")
                ):
                    # Version 1 advanced by adding a float, which could drift off the grid.
                    cursor = self._interval_fire(
                        job.trigger, cursor, legacy_cursor=True
                    )
            db.execute(
                """UPDATE jobs SET fingerprint=?,trigger=?,timezone=?,anchor=?,cursor=?,
                scan_target=?,candidate=?,scan_start=?,enabled=1,catch_up=?,priority=? WHERE id=?""",
                (
                    job.fingerprint,
                    str(job.trigger),
                    job.timezone,
                    job.anchor,
                    cursor,
                    target,
                    candidate,
                    scan_start,
                    job.catch_up,
                    job.priority,
                    job.id,
                ),
            )

    def _check_open(self):
        if self._closed or self._stop.is_set():
            raise RuntimeError("Scheduler is shut down; create a new instance")

    def _advance(self, db, job, row, now):
        start = row["cursor"] if row["cursor"] is not None else row["candidate"]
        if start is not None and start > now and row["scan_target"] is None:
            return
        if start is not None:
            if start <= now:
                reason = "paused_range" if row["paused"] else "suppressed_range"
                self._store.decision(job.id, reason, start, now, now)
            cursor = self._next(job.trigger, max(start, deadline(now, 0.000001)))
            db.execute(
                "UPDATE jobs SET cursor=?,scan_target=NULL,candidate=NULL,scan_start=NULL WHERE id=?",
                (cursor, job.id),
            )

    def _prepare(self, now):
        now = deadline(now, 0)
        with self._store.transaction() as db:
            self._activate(db, now)
            db.execute(
                "UPDATE metadata SET value=? WHERE key='timezone' AND value<>?",
                (self.timezone.key, self.timezone.key),
            )
            for job in self._jobs.values():
                row = db.execute("SELECT * FROM jobs WHERE id=?", (job.id,)).fetchone()
                if job.catch_up == "skip" or row["paused"]:
                    self._advance(db, job, row, now)
                elif (
                    job.catch_up == "all"
                    and row["cursor"] is not None
                    and row["cursor"] <= now
                ):
                    db.execute(
                        "UPDATE jobs SET scan_target=coalesce(scan_target,?) WHERE id=?",
                        (now, job.id),
                    )
                elif job.catch_up == "latest" and row["scan_target"] is not None:
                    db.execute(
                        "UPDATE jobs SET scan_target=? WHERE id=?", (now, job.id)
                    )
            self._store.health(
                "activated",
                {
                    "time": now,
                    "pid": os.getpid(),
                    "python": os.path.abspath(sys.executable),
                    "cwd": str(Path.cwd()),
                    "package": sys.modules[__package__].__file__,
                    "module": getattr(
                        getattr(sys.modules["__main__"], "__spec__", None), "name", None
                    ),
                },
            )
        self._review_invocations()
        self._store.prune(now - self.event_retention)
        self._store.compact(now - self.payload_retention)

    def _admit_scheduled(self, db, job, scheduled, now, outstanding, replay):
        if db.execute(
            "SELECT 1 FROM runs WHERE job_id=? AND scheduled=? AND manual=0",
            (job.id, scheduled),
        ).fetchone():
            return outstanding
        reason = None
        if not replay and job.overlap == "skip" and outstanding:
            reason = "overlap_busy"
        elif not replay and job.overlap == "queue_latest":
            replaced = db.execute(
                """SELECT id FROM runs WHERE job_id=? AND state='pending'
                AND origin='scheduled' AND manual=0 AND attempts=0 ORDER BY scheduled DESC LIMIT 1""",
                (job.id,),
            ).fetchone()
            if replaced and (job.max_pending is None or outstanding <= job.max_pending):
                db.execute(
                    "UPDATE runs SET state='skipped',finished=?,reason='coalesced_live' WHERE id=?",
                    (now, replaced[0]),
                )
                self._store.event(replaced[0], now, "skipped", reason="coalesced_live")
                outstanding -= 1
        if (
            reason is None
            and job.max_pending is not None
            and outstanding >= job.max_pending
        ):
            reason = "queue_full"
            self._store.decision(job.id, reason, scheduled, scheduled, now)
        self._store.enqueue(
            job,
            scheduled,
            now,
            skipped=reason is not None,
            reason=reason,
            origin="catch_up" if replay else "scheduled",
        )
        return outstanding + (reason is None)

    def _reconcile(self, now):
        """One bounded pass. Progress and queued occurrences share a transaction."""
        unfinished = False
        scan_budget, row_budget = SCAN_LIMIT * 2, BATCH_SIZE * 2
        until = time.monotonic() + RECONCILE_SECONDS
        with self._store.transaction() as db:
            jobs = tuple(self._jobs.values())
            offset = self._reconcile_offset
            now = deadline(min(now, time.time()), 0)
            for index in range(offset, len(jobs)):
                if index > offset and (
                    scan_budget <= 0 or row_budget <= 0 or time.monotonic() >= until
                ):
                    unfinished = True
                    break
                self._reconcile_offset = (index + 1) % len(jobs)
                job = jobs[index]
                scan_budget -= 1
                row = db.execute("SELECT * FROM jobs WHERE id=?", (job.id,)).fetchone()
                if row["paused"]:
                    self._advance(db, job, row, now)
                    continue
                cursor = row["cursor"]
                lower = discovery_start(
                    now,
                    job.catch_up,
                    job.max_lateness if job.catch_up == "skip" else job.backfill_age,
                )
                saved_target = row["scan_target"]
                target = min(now, saved_target) if saved_target is not None else now
                candidate, scan_start = row["candidate"], row["scan_start"]
                if candidate is not None and candidate > target:
                    cursor = scan_start if scan_start is not None else candidate
                    candidate = None
                if candidate is not None and candidate < lower:
                    candidate = None
                if row["candidate"] is None and (cursor is None or cursor > now):
                    continue
                if cursor is not None and cursor < lower:
                    self._store.decision(
                        job.id, "outside_discovery_window", cursor, lower, now
                    )
                    cursor = self._next(job.trigger, lower)
                if scan_start is None:
                    scan_start = cursor
                replay_batch = job.catch_up == "all" and (
                    saved_target is not None or cursor is not None and cursor < now - 30
                )
                if job.catch_up == "all" and not replay_batch and cursor is not None:
                    following = self._after(job.trigger, cursor)
                    # Multiple due occurrences are backlog, even after a short gap.
                    replay_batch = following is not None and following <= now
                outstanding = self._store.outstanding(job.id)
                capacity = min(
                    job.backfill_limit, job.max_pending or job.backfill_limit
                )
                count = 0
                if (
                    job.catch_up == "latest"
                    and isinstance(job.trigger, IntervalTrigger)
                    and not (job.holidays or job.weekdays_only or job.blackouts)
                    and cursor is not None
                    and cursor <= target
                ):
                    candidate = self._interval_fire(job.trigger, target, latest=True)
                    if candidate > cursor:
                        self._store.decision(
                            job.id,
                            "coalesced_range",
                            cursor,
                            deadline(candidate, -job.trigger.interval_length),
                            now,
                        )
                    cursor = self._after(job.trigger, candidate)
                else:
                    coalesced = excluded = None
                    while (
                        cursor is not None
                        and cursor <= target
                        and count < SCAN_LIMIT
                        and scan_budget > 0
                        and row_budget > 0
                        and (not count or time.monotonic() < until)
                    ):
                        if replay_batch and outstanding >= capacity:
                            break
                        if not calendar_allows(
                            cursor,
                            job.calendar_zone,
                            job.blackouts,
                            job.holidays,
                            job.weekdays_only,
                        ):
                            excluded = (excluded[0] if excluded else cursor, cursor)
                        elif job.catch_up == "latest":
                            if candidate is not None:
                                coalesced = (
                                    coalesced[0] if coalesced else candidate,
                                    candidate,
                                )
                            candidate = cursor
                        else:
                            outstanding = self._admit_scheduled(
                                db, job, cursor, now, outstanding, replay_batch
                            )
                            row_budget -= 1
                        cursor = self._after(job.trigger, cursor)
                        count += 1
                        scan_budget -= 1
                    if coalesced:
                        self._store.decision(job.id, "coalesced_range", *coalesced, now)
                    if excluded:
                        self._store.decision(
                            job.id, "calendar_excluded", *excluded, now
                        )
                complete = cursor is None or cursor > target
                scan_target = None
                if job.catch_up == "latest":
                    if candidate is not None and candidate > deadline(time.time(), 0):
                        cursor = scan_start if scan_start is not None else candidate
                        candidate = None
                        complete = False
                    if complete:
                        if candidate is not None and candidate >= lower:
                            self._admit_scheduled(
                                db, job, candidate, now, outstanding, False
                            )
                            row_budget -= 1
                        candidate = None
                        scan_start = None
                    else:
                        scan_target = target
                elif replay_batch and cursor is not None:
                    backlog_end = saved_target if saved_target is not None else now
                    if cursor <= backlog_end:
                        scan_target = backlog_end
                db.execute(
                    "UPDATE jobs SET cursor=?,scan_target=?,candidate=?,scan_start=? WHERE id=?",
                    (
                        cursor,
                        scan_target,
                        candidate,
                        scan_start if job.catch_up == "latest" else None,
                        job.id,
                    ),
                )
                if not complete and (not replay_batch or outstanding < capacity):
                    unfinished = True
                elif not complete:
                    self._store.decision(job.id, "replay_capacity", cursor, target, now)
        self._work.set()
        return unfinished

    def _log(self, reason, *, level=logging.INFO, category="lifecycle", **fields):
        LOGGER.log(
            level,
            "%s %s",
            self.app_id,
            reason,
            extra={
                "app_id": self.app_id,
                "reason": reason,
                "category": category,
                **fields,
            },
        )
        events = getattr(self, "_events", None)
        if events is not None:
            try:
                events.put_nowait(
                    SchedulerEvent(
                        as_datetime(time.time()),
                        self.app_id,
                        reason,
                        logging.getLevelName(level),
                        fields.get("job_id"),
                        fields.get("run_id"),
                        fields.get("attempt"),
                        category,
                    )
                )
            except queue.Full:
                LOGGER.warning("%s event_queue_full", self.app_id)

    def _deliver_events(self):
        while not self._stop.is_set() or not self._events.empty():
            try:
                event = self._events.get(timeout=0.25)
            except queue.Empty:
                continue
            try:
                self._event_hook(event)
            except BaseException:
                LOGGER.warning("%s event_hook_failed", self.app_id)

    def _start_event_delivery(self):
        if self._events is not None and self._event_thread is None:
            self._event_thread = threading.Thread(
                target=self._deliver_events, name="LaptopScheduler-events", daemon=True
            )
            self._event_thread.start()

    def _defer(self, job, readiness, row):
        reason = readiness.reason if readiness else "prerequisite_unknown"
        checked = readiness.checked_at if readiness else time.time()
        delay = max(0, readiness.fresh_until - time.monotonic()) if readiness else 5
        now = time.monotonic()
        previous = self._blocked.get(job.id)
        overdue = (
            job.max_deferral is not None
            and checked - max(row["created"], row["due"]) >= job.max_deferral
        )
        if (
            previous
            and previous[0] == reason
            and now - previous[1] < 30
            and previous[2] == overdue
            and previous[3] == row["id"]
        ):
            return
        with self._store.transaction() as db:
            if (
                self._jobs.get(job.id) is not job
                or not db.execute(
                    "SELECT 1 FROM runs WHERE id=? AND state='pending'", (row["id"],)
                ).fetchone()
            ):
                return
            self._blocked[job.id] = (reason, now, overdue, row["id"])
            self._store.health(
                "blocked:" + job.id,
                {
                    "run_id": row["id"],
                    "reason": reason,
                    "checked_at": checked,
                    "next_check": checked + delay,
                    "overdue": overdue,
                },
            )
        self._log(reason, category="readiness", job_id=job.id)
        if overdue and (
            previous is None or not previous[2] or previous[3] != row["id"]
        ):
            self._log(
                "max_deferral_exceeded",
                level=logging.WARNING,
                job_id=job.id,
                run_id=row["id"],
            )

    def _readiness(self, job, *, start_probe):
        if any(not os.environ.get(key) for key in job.secret_env.values()):
            return Readiness.check("credential_unavailable")
        if job.allowed_hours:
            first, end = job.allowed_hours
            local = as_datetime(time.time()).astimezone(job.calendar_zone)
            minute = local.hour * 60 + local.minute
            inside = (
                first <= minute < end
                if first < end
                else minute >= first or minute < end
            )
            if not inside:
                return Readiness.check("outside_allowed_hours")
        try:
            if (
                not start_probe
                and getattr(self._windows.ready, "__func__", None) is Windows.ready
            ):
                return self._windows.readiness(job, start_probe=False)
            if self._windows.ready(job):
                return Readiness.check(None)
            return self._windows.last_readiness or Readiness.check(
                "prerequisite_unknown"
            )
        except OSError:
            return Readiness.check("prerequisite_probe_error")

    @staticmethod
    def _invocation(job, row):
        if row["command_key"] != job.command_key:
            raise TypeError(
                "Stored command configuration differs from the declared command"
            )
        args, kwargs = json.loads(row["args"]), json.loads(row["kwargs"])
        if not isinstance(args, list) or not isinstance(kwargs, dict):
            raise TypeError("Stored args must be a JSON array and kwargs a JSON object")
        if job.secret_env.keys() & kwargs.keys():
            raise TypeError("Stored invocation conflicts with a secret keyword")
        kwargs.update(dict.fromkeys(job.secret_env))
        if job.with_context:
            if "run_context" in kwargs:
                raise TypeError(
                    "Stored invocation uses the reserved run_context keyword"
                )
            kwargs["run_context"] = None
        job.signature.bind(*args, **kwargs)
        return args, kwargs

    def _review_invocations(self):
        with self._store.transaction() as db:
            rows = db.execute("""SELECT r.* FROM jobs j JOIN runs r ON r.id=(
                SELECT id FROM runs WHERE job_id=j.id AND state='pending' LIMIT 1)
                WHERE j.enabled=1 LIMIT 250""").fetchall()
            for row in rows:
                try:
                    self._invocation(self._jobs[row["job_id"]], row)
                except (TypeError, ValueError, RecursionError):
                    self._hold_invocation(db, row, time.time())

    def _hold_invocation(self, db, row, now):
        self._store.event(
            row["id"],
            now,
            "deferred",
            row["attempts"],
            reason="invocation_incompatible",
        )
        db.execute(
            "UPDATE runs SET reason='invocation_incompatible' WHERE id=?", (row["id"],)
        )

    def _capacity_available(self, db, job):
        running = db.execute("SELECT job_id FROM runs WHERE state='running'").fetchall()
        if len(running) >= self.max_workers:
            return False
        if sum(row[0] == job.id for row in running) >= job.concurrency:
            return False
        with self._activity:
            return (
                job.resource_group is None
                or job.resource_group not in self._active_callbacks.values()
            )

    def _execute_one(self, *, outcomes=None):
        with self._store.reading() as db:
            if self._stop.is_set():
                return False
            wall_now = time.time()
            now = deadline(wall_now, 0)
            aging = (
                "" if self._priority_aging is None else "-max(0,(:now-created)/:age)"
            )
            candidates = db.execute(
                f"""SELECT r.* FROM jobs j JOIN runs r ON r.id=(
                    SELECT id FROM runs WHERE job_id=j.id AND state='pending'
                    AND ((due<=:wall_now AND scheduled<=:wall_now AND reason IS NOT 'invocation_incompatible') OR expires<:now)
                    AND (j.paused=0 OR manual=1 AND origin IS NOT 'dependency')
                    ORDER BY priority{aging},scheduled,rowid LIMIT 1)
                WHERE j.enabled=1 ORDER BY r.priority{aging},r.scheduled,r.rowid""",
                {"wall_now": wall_now, "now": now, "age": self._priority_aging},
            ).fetchall()
        for candidate in candidates:
            if self._stop.is_set():
                return False
            job = self._jobs.get(candidate["job_id"])
            if job is None:
                continue
            try:
                invocation = self._invocation(job, candidate)
            except (TypeError, ValueError, RecursionError):
                invocation = None
            previous = None
            claim_id = None
            awake_failed = False
            try:
                expires = candidate["expires"]
                due_to_expire = (
                    expires is not None and deadline(time.time(), 0) > expires
                )
                if not due_to_expire and invocation is not None:
                    readiness = self._readiness(job, start_probe=True)
                    if not readiness.ready:
                        self._defer(job, readiness, candidate)
                        continue
                    keep_awake = (
                        self.keep_awake if job.keep_awake is None else job.keep_awake
                    )
                    if keep_awake:
                        try:
                            previous = self._windows.awake()
                        except OSError:
                            awake_failed = True
                            if job.allow_awake_failure:
                                self._log(
                                    "keep_awake_unavailable",
                                    level=logging.WARNING,
                                    job_id=job.id,
                                )

                with self._store.transaction() as db:
                    if self._stop.is_set():
                        return False
                    row = db.execute(
                        """SELECT r.* FROM runs r JOIN jobs j ON j.id=r.job_id
                        WHERE r.id=? AND r.state='pending' AND j.enabled=1
                        AND (j.paused=0 OR r.manual=1 AND r.origin IS NOT 'dependency')""",
                        (candidate["id"],),
                    ).fetchone()
                    if row is None or self._jobs.get(job.id) is not job:
                        continue
                    wall_now = time.time()
                    now = deadline(wall_now, 0)
                    if row["expires"] is not None and now > row["expires"]:
                        db.execute(
                            "UPDATE runs SET state='expired',finished=?,reason='late_at_claim' WHERE id=?",
                            (now, row["id"]),
                        )
                        self._store.event(
                            row["id"],
                            now,
                            "expired",
                            row["attempts"],
                            reason="late_at_claim",
                        )
                        if outcomes is not None:
                            outcomes["expired"] += 1
                        self._wake.set()
                        return True
                    if due_to_expire or max(row["due"], row["scheduled"]) > wall_now:
                        continue
                    if any(
                        row[key] != candidate[key]
                        for key in ("args", "kwargs", "command_key")
                    ):
                        continue
                    if (
                        invocation is None
                        and row["reason"] != "invocation_incompatible"
                    ):
                        self._hold_invocation(db, row, now)
                        return True
                    if invocation is None:
                        continue
                    if not self._capacity_available(db, job):
                        continue
                    # Prerequisites can change while waiting for the write lock.
                    if (
                        job.requires_ac
                        or job.requires_network
                        or job.idle_seconds
                        or job.min_battery_percent is not None
                        or not job.allow_battery_saver
                        or job.endpoint_probe is not None
                        or job.allowed_hours
                        or job.secret_env
                    ) and not self._readiness(job, start_probe=False).ready:
                        continue
                    wall_now = time.time()
                    now = deadline(wall_now, 0)
                    if max(row["due"], row["scheduled"]) > wall_now or (
                        row["expires"] is not None and now > row["expires"]
                    ):
                        continue
                    if awake_failed and not job.allow_awake_failure:
                        db.execute(
                            "UPDATE runs SET state='failed',finished=?,reason='keep_awake_unavailable' WHERE id=?",
                            (now, row["id"]),
                        )
                        self._store.event(
                            row["id"],
                            now,
                            "failed",
                            row["attempts"],
                            reason="keep_awake_unavailable",
                        )
                    else:
                        attempt = row["attempts"] + 1
                        db.execute(
                            """UPDATE runs SET state='running',attempts=?,started=?,reason=NULL
                            WHERE id=?""",
                            (attempt, now, row["id"]),
                        )
                        self._store.event(row["id"], now, "running", attempt)
                        row = db.execute(
                            "SELECT * FROM runs WHERE id=?", (row["id"],)
                        ).fetchone()
                        with self._activity:
                            claim_id = row["id"]
                            self._active_callbacks[claim_id] = job.resource_group
                    self._blocked.pop(job.id, None)
                    db.execute("DELETE FROM health WHERE key=?", ("blocked:" + job.id,))
                if claim_id is None:
                    self._log(
                        "keep_awake_unavailable",
                        category="run_outcome",
                        level=logging.WARNING,
                        job_id=job.id,
                        run_id=row["id"],
                        attempt=row["attempts"],
                    )
                    outcome = "failed"
                else:
                    outcome = self._invoke(job, row, invocation)
                if outcomes is not None and outcome in outcomes:
                    outcomes[outcome] += 1
            finally:
                try:
                    if previous is not None:
                        self._windows.restore(previous)
                finally:
                    if claim_id is not None:
                        with self._activity:
                            self._active_callbacks.pop(claim_id)
            self._wake.set()
            self._work.set()
            return True
        return False

    def _invoke(self, job, row, invocation):
        args, kwargs = invocation
        credentials = []
        if job.with_context:
            kwargs["run_context"] = RunContext(
                self.app_id,
                job.id,
                row["id"],
                as_datetime(row["scheduled"]),
                row["attempts"],
                bool(row["manual"]) and row["origin"] != "dependency",
                as_datetime(row["started"]),
                as_datetime(row["expires"]),
                row["origin"] or ("manual" if row["manual"] else "scheduled"),
                row["source_run_id"],
            )
        error, reason, retry_delay, permanent = None, None, None, False
        try:
            for key, variable in job.secret_env.items():
                value = os.environ.get(variable)
                if not value:
                    raise ValueError("Required credential became unavailable")
                credentials.append(value)
                kwargs[key] = value
            result = job.function(*args, **kwargs)
            if job.async_job:
                loop = getattr(self._async, "loop", None)
                if loop is None:
                    loop = self._async.loop = asyncio.new_event_loop()
                task = loop.create_task(result)
                with self._activity:
                    self._async_tasks[row["id"]] = (loop, task)
                    if self._stop.is_set():
                        task.cancel()
                try:
                    loop.run_until_complete(asyncio.wait_for(task, job.timeout))
                finally:
                    with self._activity:
                        self._async_tasks.pop(row["id"], None)
            elif inspect.isawaitable(result):
                if inspect.iscoroutine(result):
                    result.close()
                raise TypeError(
                    "Job returned an awaitable; async execution is unsupported"
                )
            elif inspect.isgenerator(result):
                result.close()
                raise TypeError(
                    "Job returned a generator; generator execution is unsupported"
                )
            elif inspect.isasyncgen(result):
                asyncio.run(_close_async_generator(result))
                raise TypeError(
                    "Job returned an async generator; generator execution is unsupported"
                )
        except (Exception, asyncio.CancelledError) as failure:
            error_type = type(failure).__name__[:100]
            try:
                message = str(failure)
                for value in sorted(credentials, key=len, reverse=True):
                    message = message.replace(value, "[redacted]")
                message = message[:DIAGNOSTIC_LIMIT]
                if self.error_redactor:
                    message = self.error_redactor(message)
            except Exception:
                message = ""
            error = (
                f"{error_type}: {message}"
                if isinstance(message, str) and message
                else error_type
            )
            permanent = isinstance(failure, PermanentFailure)
            retry_delay = failure.seconds if isinstance(failure, RetryAfter) else None
            reason = "permanent_failure" if permanent else None
            if isinstance(failure, CommandFailure):
                reason = failure.reason
            if job.async_job and isinstance(failure, asyncio.TimeoutError):
                reason = "async_timeout"
            elif isinstance(failure, asyncio.CancelledError):
                reason = "async_cancelled"
        with self._store.transaction():
            ended = time.time()
            state, reason = self._store.finish(
                row, ended, error, False, reason, permanent, retry_delay
            )
            if state == "succeeded":
                for downstream in self._jobs.values():
                    if downstream.after_success != job.id:
                        continue
                    if downstream.max_pending is not None and (
                        self._store.outstanding(downstream.id) >= downstream.max_pending
                    ):
                        self._store.decision(
                            downstream.id, "dependency_queue_full", ended, ended, ended
                        )
                        continue
                    # Finishing the unique parent and enqueuing its child are one transaction.
                    self._store.enqueue(
                        downstream,
                        row["scheduled"],
                        ended,
                        manual=True,
                        origin="dependency",
                        source_run_id=row["id"],
                    )
        self._log(
            reason or state,
            category="run_outcome",
            level=logging.WARNING if error else logging.INFO,
            job_id=job.id,
            run_id=row["id"],
            attempt=row["attempts"],
        )
        return state

    def _finish_async_loop(self):
        loop = getattr(self._async, "loop", None)
        if loop is not None:
            for task in asyncio.all_tasks(loop):
                task.cancel()
            tasks = asyncio.all_tasks(loop)
            if tasks:
                loop.run_until_complete(asyncio.gather(*tasks, return_exceptions=True))
            loop.run_until_complete(loop.shutdown_asyncgens())
            loop.run_until_complete(loop.shutdown_default_executor())
            loop.close()
            del self._async.loop

    def _worker_loop(self):
        try:
            while not self._stop.is_set():
                self._work.clear()
                if not self._execute_one():
                    now = time.time()
                    with self._store.reading() as db:
                        due = db.execute(
                            """SELECT min(due) FROM runs
                            WHERE state='pending' AND due>?""",
                            (now,),
                        ).fetchone()[0]
                    self._work.wait(min(1, max(0, due - now)) if due is not None else 1)
        except BaseException as error:
            self._fail(error)
        finally:
            try:
                self._finish_async_loop()
            finally:
                with self._lifecycle:
                    self._workers.remove(threading.current_thread())
                    self._quiescent.notify_all()

    def _fail(self, error):
        self._stop.set()
        self._wake.set()
        self._work.set()
        if self._fatal is None:
            self._fatal = error
            reason = (
                storage_reason(error)
                if isinstance(error, sqlite3.Error)
                else "runtime_failure"
            )
            self._log(
                reason,
                level=logging.ERROR,
                category="infrastructure",
                error_type=type(error).__name__,
            )

    def _heartbeat(self, now):
        monotonic = time.monotonic()
        if self._last_health is None or monotonic - self._last_health >= 5:
            overdue_jobs = []
            with self._store.transaction() as db:
                self._store.health(
                    "scheduler",
                    {
                        "time": time.time(),
                        "last_reconciliation": now,
                        "state": "active",
                        "pid": os.getpid(),
                    },
                )
                for job in self._jobs.values():
                    if job.max_success_age is None:
                        continue
                    key = "success:" + job.id
                    row = db.execute(
                        "SELECT value FROM health WHERE key=?", (key,)
                    ).fetchone()
                    health = (
                        json.loads(row[0]) if row else {"since": now, "overdue": False}
                    )
                    last = last_finished_run(db, job.id, "succeeded")
                    overdue = (
                        now - (last["finished"] if last else health["since"])
                        > job.max_success_age
                    )
                    if row is None or overdue != health["overdue"]:
                        self._store.health(key, {**health, "overdue": overdue})
                        if overdue:
                            overdue_jobs.append(job.id)
            self._last_health = monotonic
            for job_id in overdue_jobs:
                self._log(
                    "success_overdue",
                    level=logging.WARNING,
                    category="health",
                    job_id=job_id,
                )

    def run(self):
        """Block until shutdown; propagate storage/platform failures to the caller."""
        with self._lifecycle:
            self._check_open()
            if self._running:
                raise RuntimeError("Scheduler is already running")
            self._running = True
        try:
            self._prepare(time.time())
            with self._lifecycle:
                if self._stop.is_set():
                    return
                self._start_event_delivery()
                for number in range(self.max_workers):
                    worker = threading.Thread(
                        target=self._worker_loop,
                        name=f"LaptopScheduler-{self.app_id}-{number + 1}",
                        daemon=False,
                    )
                    self._workers.append(worker)
                    try:
                        worker.start()
                    except BaseException:
                        self._workers.remove(worker)
                        raise
                    if self._worker is None:
                        self._worker = worker
            self._log("scheduler_active")
            pruned_at = time.monotonic() - 86400
            while not self._stop.is_set():
                self._wake.clear()
                now = time.time()
                self._apply_controls()
                unfinished = self._reconcile(now)
                self._heartbeat(now)
                if self._stop.is_set():
                    break
                if unfinished:
                    self._stop.wait(0.005)
                    continue
                if time.monotonic() - pruned_at >= 86400:
                    pruned = self._store.prune(now - self.event_retention)
                    compacted = self._store.compact(now - self.payload_retention)
                    if max(pruned, compacted) < 500:
                        pruned_at = time.monotonic()
                with self._store.reading() as db:
                    next_time = db.execute(
                        "SELECT min(cursor) FROM jobs WHERE enabled=1 AND paused=0 AND cursor>?",
                        (now,),
                    ).fetchone()[0]
                delay = (
                    1 if next_time is None else min(1, max(0, next_time - time.time()))
                )
                self._wake.wait(delay)
        except KeyboardInterrupt:
            self._stop.set()
        except BaseException as error:
            self._fail(error)
            raise
        finally:
            with self._lifecycle:
                self._stop.set()
                self._running = False
                self._quiescent.notify_all()
            self.shutdown()
        if self._fatal is not None:
            raise self._fatal

    def run_due(self, *, timeout: float = 30) -> dict:
        """Drain eligible work once. The time limit applies between callbacks."""
        end = time.monotonic() + _seconds(timeout, "timeout", positive=True)
        with self._lifecycle:
            self._check_open()
            if self._running:
                raise RuntimeError("Scheduler is already running")
            self._running = True
            self._one_shot_thread = threading.current_thread()
        processed = 0
        outcomes = {"succeeded": 0, "failed": 0, "expired": 0}
        try:
            self._prepare(time.time())
            self._start_event_delivery()
            while not self._stop.is_set() and time.monotonic() < end:
                self._apply_controls()
                more = self._reconcile(time.time())
                self._heartbeat(time.time())
                self._work.clear()
                if self._execute_one(outcomes=outcomes):
                    processed += 1
                elif not more:
                    if self._windows.probes_pending():
                        self._work.wait(min(1, max(0, end - time.monotonic())))
                    elif not self._work.is_set():
                        break
            now = time.time()
            with self._store.reading() as db:
                deferred, future, retry = db.execute(
                    """SELECT count(CASE WHEN attempts=0 AND due<=? AND scheduled<=? THEN 1 END),
                        count(CASE WHEN attempts=0 AND (due>? OR scheduled>?) THEN 1 END),
                        count(CASE WHEN attempts>0 THEN 1 END)
                        FROM runs r JOIN jobs j ON j.id=r.job_id
                        WHERE r.state='pending' AND j.enabled=1
                        AND (j.paused=0 OR r.manual=1 AND r.origin IS NOT 'dependency')""",
                    (now, now, now, now),
                ).fetchone()
            if not self._stop.is_set():
                with self._store.transaction():
                    self._store.health(
                        "scheduler", {"time": now, "state": "setup", "pid": os.getpid()}
                    )
                self._last_health = None
            return {
                "processed": processed,
                **outcomes,
                "deferred": deferred,
                "future": future,
                "retry": retry,
                "deadline_reached": time.monotonic() >= end,
            }
        except BaseException as error:
            self._fail(error)
            raise
        finally:
            try:
                self._finish_async_loop()
            finally:
                with self._lifecycle:
                    self._running = False
                    self._one_shot_thread = None
                    self._quiescent.notify_all()
                if self._stop.is_set():
                    self.shutdown()

    def shutdown(self, wait: bool = True, timeout: float = 30) -> ShutdownStatus:
        """Stop claims, then share one timeout across coordination and workers."""
        end = time.monotonic() + _seconds(timeout, "timeout")
        self._stop.set()
        self._wake.set()
        self._work.set()
        self._cancel_commands.set()
        with self._activity:
            for loop, task in self._async_tasks.values():
                loop.call_soon_threadsafe(task.cancel)
            if self._closer is None:
                self._closer = threading.Thread(
                    target=self._finish_shutdown,
                    name="LaptopScheduler-close",
                    daemon=True,
                )
                self._closer.start()
        claims_stopped = self._closed

        def remaining():
            return min(threading.TIMEOUT_MAX, max(0, end - time.monotonic()))

        if not claims_stopped and self._store.lock.acquire(
            timeout=remaining() if wait else 0
        ):
            claims_stopped = True
            self._store.lock.release()
        current = threading.current_thread()
        if (
            wait
            and current not in self._workers
            and current not in (self._one_shot_thread, self._closer)
        ):
            self._closed_event.wait(remaining())
        return ShutdownStatus(
            self.state,
            claims_stopped or self._closed,
            bool(self._active_callbacks),
            not self._closed,
        )

    @property
    def state(self):
        if self._fatal is not None:
            return "failed"
        if self._closed:
            return "stopped"
        if self._stop.is_set():
            return "stopping"
        return "active" if self._running else "setup"

    def _finish_shutdown(self):
        with self._quiescent:
            self._quiescent.wait_for(lambda: not self._running and not self._workers)
            try:
                with self._store.lock:
                    if self._fatal is None:
                        self._store.health(
                            "scheduler", {"time": time.time(), "state": "stopped"}
                        )
            except sqlite3.Error as error:
                self._log(
                    storage_reason(error),
                    category="infrastructure",
                    level=logging.WARNING,
                )
            finally:
                try:
                    self._store.close()
                finally:
                    self._ownership.close()
                    self._closed = True
                    self._closed_event.set()

    def __enter__(self):
        self._check_open()
        return self

    def __exit__(self, *exc):
        self.shutdown()

    def _enqueue_manual(self, db, job, now):
        self._insert_job(db, job, enabled=False)
        if (
            job.max_manual_pending is not None
            and db.execute(
                "SELECT count(*) FROM runs WHERE job_id=? AND manual=1 AND state IN ('pending','running')",
                (job.id,),
            ).fetchone()[0]
            >= job.max_manual_pending
        ):
            raise ValueError("manual_queue_full")
        return self._store.enqueue(job, now, now, manual=True)

    def run_job(self, id: str, *, token: str | None = None) -> str:
        with self._lifecycle:
            self._check_open()
            job = self._jobs[id]
            with self._store.transaction() as db:
                now = time.time()
                if token is None:
                    run_id = self._enqueue_manual(db, job, now)
                else:
                    request = create_request(db, token, "run-now", id, {})
                    if request["state"] == "received":
                        run_id = self._enqueue_manual(db, job, now)
                        db.execute(
                            "UPDATE requests SET state='applied',result=? WHERE id=?",
                            (json.dumps({"run_id": run_id}), token),
                        )
                    elif request["state"] == "applied":
                        run_id = json.loads(request["result"])["run_id"]
                    else:
                        raise ValueError("The request token was already rejected")
            self._work.set()
            self._wake.set()
            return run_id

    def _pause(self, id, paused):
        with self._lifecycle:
            self._check_open()
            job = self._jobs[id]
            with self._store.transaction() as db:
                self._pause_in_transaction(db, job, paused)
            self._wake.set()
            self._work.set()

    def pause_job(self, id: str):
        self._pause(id, True)

    def resume_job(self, id: str):
        self._pause(id, False)

    def _pause_in_transaction(self, db, job, paused):
        self._insert_job(db, job, enabled=False)
        row = db.execute("SELECT * FROM jobs WHERE id=?", (job.id,)).fetchone()
        if bool(row["paused"]) != paused:
            if _stored_fingerprint(row) == job.fingerprint:
                self._advance(db, job, row, time.time())
            db.execute("UPDATE jobs SET paused=? WHERE id=?", (paused, job.id))

    def _apply_controls(self):
        with self._store.reading() as db:
            waiting = db.execute(
                "SELECT 1 FROM requests WHERE state='received' LIMIT 1"
            ).fetchone()
        if not waiting:
            return
        with self._lifecycle, self._store.transaction() as db:
            if self._stop.is_set():
                return
            for request in db.execute(
                "SELECT * FROM requests WHERE state='received' ORDER BY rowid LIMIT 16"
            ).fetchall():
                job = self._jobs.get(request["job_id"])
                now = time.time()
                operation = request["operation"]
                state, result = "applied", {}
                db.execute("SAVEPOINT control")
                try:
                    payload = json.loads(request["payload"])
                    validate_request_payload(operation, payload)
                    if job is None:
                        raise ValueError("unknown_job")
                    if operation == "run-now":
                        result["run_id"] = self._enqueue_manual(db, job, now)
                    elif operation in ("pause", "resume"):
                        self._pause_in_transaction(db, job, operation == "pause")
                    elif operation == "cancel":
                        run_id = payload["run_id"]
                        changed = db.execute(
                            """UPDATE runs SET state='skipped',finished=?,reason='cancelled'
                            WHERE id=? AND job_id=? AND state='pending'""",
                            (now, run_id, job.id),
                        ).rowcount
                        if not changed:
                            raise ValueError("run_not_pending")
                        self._store.event(run_id, now, "skipped", reason="cancelled")
                        result["run_id"] = run_id
                    elif operation == "replay":
                        result["run_ids"] = self._replay_in_transaction(
                            db, job, payload, now
                        )
                    else:
                        raise ValueError("unknown_operation")
                except (ValueError, KeyError) as error:
                    db.execute("ROLLBACK TO control")
                    state, result = "rejected", {"reason": str(error)[:100]}
                db.execute("RELEASE control")
                db.execute(
                    "UPDATE requests SET state=?,result=? WHERE id=?",
                    (state, json.dumps(result), request["id"]),
                )
        self._work.set()

    def _replay_in_transaction(self, db, job, payload, now):
        first, until = payload["since"], payload["until"]
        limit = payload["limit"]
        include_success = payload.get("include_success", False)
        if until > now:
            raise ValueError("invalid_replay_range")
        progress = db.execute(
            "SELECT coalesce(scan_start,cursor) AS cursor,candidate,paused FROM jobs WHERE id=?",
            (job.id,),
        ).fetchone()
        lower = discovery_start(
            now,
            job.catch_up,
            job.max_lateness if job.catch_up == "skip" else job.backfill_age,
        )
        scheduled = self._next(job.trigger, first)
        run_ids = []
        count = 0
        while scheduled is not None and scheduled <= until:
            count += 1
            if count > limit:
                raise ValueError("replay_limit_exceeded")
            old = db.execute(
                "SELECT id,state FROM runs WHERE job_id=? AND scheduled=? AND manual=0",
                (job.id, scheduled),
            ).fetchone()
            if (
                calendar_allows(
                    scheduled,
                    job.calendar_zone,
                    job.blackouts,
                    job.holidays,
                    job.weekdays_only,
                )
                and (
                    old is None
                    or old["state"] in ("expired", "failed", "skipped")
                    or (old["state"] == "succeeded" and include_success)
                )
                and (
                    include_success
                    or not db.execute(
                        """SELECT 1 FROM runs WHERE job_id=? AND scheduled=?
                    AND origin='replay' AND state='succeeded' LIMIT 1""",
                        (job.id, scheduled),
                    ).fetchone()
                )
            ):
                if (
                    old is None
                    and not progress["paused"]
                    and scheduled >= lower
                    and (
                        scheduled == progress["candidate"]
                        or progress["cursor"] is not None
                        and scheduled >= progress["cursor"]
                    )
                ):
                    raise ValueError("replay_discovery_pending")
                if (
                    job.max_manual_pending is not None
                    and db.execute(
                        "SELECT count(*) FROM runs WHERE job_id=? AND manual=1 AND state IN ('pending','running')",
                        (job.id,),
                    ).fetchone()[0]
                    >= job.max_manual_pending
                ):
                    raise ValueError("manual_queue_full")
                run_ids.append(
                    self._store.enqueue(
                        job,
                        scheduled,
                        now,
                        manual=True,
                        origin="replay",
                        source_run_id=old["id"] if old else None,
                    )
                )
            scheduled = self._after(job.trigger, scheduled)
        return run_ids

    def replace_invocation(self, run_id: str, *, args=(), kwargs=None):
        """Replace arguments for one pending run after validating the current declaration."""
        with self._lifecycle, self._store.transaction() as db:
            self._check_open()
            row = db.execute(
                "SELECT * FROM runs WHERE id=? AND state='pending'", (run_id,)
            ).fetchone()
            if row is None:
                raise ValueError("Run is not pending")
            args_json, kwargs_json = (
                _json(list(args)),
                _json({} if kwargs is None else kwargs),
            )
            job = self._jobs[row["job_id"]]
            self._invocation(
                job,
                {
                    "args": args_json,
                    "kwargs": kwargs_json,
                    "command_key": job.command_key,
                },
            )
            db.execute(
                "UPDATE runs SET args=?,kwargs=?,command_key=?,reason=NULL WHERE id=?",
                (args_json, kwargs_json, job.command_key, run_id),
            )
            self._store.event(
                run_id, time.time(), "invocation_updated", row["attempts"]
            )
        self._work.set()

    def jobs(self) -> tuple[JobSnapshot, ...]:
        with self._lifecycle:
            self._check_open()
            with self._store.reading() as db:
                rows = {r["id"]: dict(r) for r in db.execute("SELECT * FROM jobs")}
                for job in self._jobs.values():
                    row = rows.setdefault(job.id, {"paused": 0, "scan_target": None})
                    if (
                        "fingerprint" not in row
                        or _stored_fingerprint(row) != job.fingerprint
                    ):
                        row.update(cursor=job.cursor, scan_target=None)
                    row.update(
                        trigger=str(job.trigger),
                        timezone=job.timezone,
                        catch_up=job.catch_up,
                        anchor=job.anchor,
                        priority=job.priority,
                    )
                return tuple(
                    JobSnapshot(
                        id=id,
                        trigger=r["trigger"],
                        timezone=r["timezone"],
                        catch_up=r["catch_up"],
                        paused=bool(r["paused"]),
                        enabled=id in self._jobs,
                        priority=r["priority"],
                        interval_anchor=as_datetime(r["anchor"])
                        if r["trigger"].startswith("interval")
                        else None,
                        next_scheduled_time=as_datetime(r["cursor"]),
                        reconciliation_target=as_datetime(r["scan_target"]),
                        outstanding=self._store.outstanding(id),
                    )
                    for id, r in sorted(
                        rows.items(), key=lambda item: (item[1]["priority"], item[0])
                    )
                )

    def history(
        self, job_id: str | None = None, limit: int = 100
    ) -> tuple[RunSnapshot, ...]:
        with self._lifecycle:
            self._check_open()
            if type(limit) is not int or limit < 0:
                raise ValueError("limit must be a nonnegative integer")
            return self._store.history(job_id, limit)

    def _startup_token(self):
        with self._lifecycle:
            self._check_open()
            return self._store.meta("startup_token")

    def install_startup(
        self, module: str, working_directory: str | Path
    ) -> StartupStatus:
        with self._lifecycle:
            return startup(
                "install", self.app_id, self._startup_token(), module, working_directory
            )

    def uninstall_startup(self) -> StartupStatus:
        with self._lifecycle:
            return startup("uninstall", self.app_id, self._startup_token())

    def startup_status(self) -> StartupStatus:
        with self._lifecycle:
            result = startup("status", self.app_id, self._startup_token())
            with self._store.reading() as db:
                handshake = db.execute(
                    "SELECT value FROM health WHERE key='activated'"
                ).fetchone()
        return replace(
            result, worker_handshake=json.loads(handshake[0]) if handshake else None
        )
