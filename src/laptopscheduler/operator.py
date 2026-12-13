"""Query and maintain a ledger without importing the scheduled application."""

import base64
import binascii
import json
import math
import os
import re
import sqlite3
import time
from contextlib import closing, contextmanager
from dataclasses import asdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

from .storage import (
    SCHEMA_VERSION,
    as_datetime,
    history_rows,
    last_finished_run,
    metadata,
    snapshots,
)


def ledger_path(app_id):
    validate_app_id(app_id)
    if re.fullmatch(r"CON|PRN|AUX|NUL|(?:COM|LPT)[1-9]", app_id, re.IGNORECASE):
        raise ValueError(
            "app_id is a reserved Windows device name for the default database path"
        )
    local_app_data = os.environ.get("LOCALAPPDATA")
    if not local_app_data:
        raise ValueError("LOCALAPPDATA is unset; specify database explicitly")
    return Path(local_app_data) / "LaptopScheduler" / app_id / "ledger.sqlite3"


def validate_app_id(app_id):
    if not isinstance(app_id, str) or not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", app_id
    ):
        raise ValueError(
            "app_id must be 1–64 ASCII letters, digits, underscores or hyphens"
        )


@contextmanager
def read_ledger(path, app_id=None):
    if app_id is not None:
        validate_app_id(app_id)
    path = Path(path).expanduser().resolve(strict=True)
    if not path.is_file():
        raise ValueError("Ledger path must point to an existing file")
    with closing(
        sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=0.25)
    ) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        version = db.execute("PRAGMA user_version").fetchone()[0]
        if not 1 <= version <= SCHEMA_VERSION:
            raise ValueError(f"Unsupported database schema {version}")
        saved = metadata(db, "app_id")
        validate_app_id(saved)
        if app_id is not None and app_id.casefold() != saved.casefold():
            raise ValueError("Database belongs to another application")
        yield db, version, saved


def utc_text(value):
    try:
        value = as_datetime(value)
    except (OverflowError, TypeError, ValueError):
        return None
    return value.isoformat().replace("+00:00", "Z") if value else None


def parse_time(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.utcoffset() is None:
        raise ValueError("Timestamp must have an explicit UTC offset")
    return result.timestamp()


def json_value(value):
    if isinstance(value, datetime):
        return value.isoformat().replace("+00:00", "Z")
    raise TypeError(type(value).__name__)


def safe_csv_text(value):
    if isinstance(value, str) and value.startswith(
        ("=", "+", "-", "@", "\t", "\r", "\n")
    ):
        return "'" + value
    return value


def history_page(
    db, *, limit=50, cursor=None, events=10, details=False, schema=None, **filters
):
    if (
        type(limit) is not int
        or not 1 <= limit <= 500
        or type(events) is not int
        or not 0 <= events <= 100
    ):
        raise ValueError("History limit must be 1–500 and events must be 0–100")
    if schema is None:
        schema = db.execute("PRAGMA user_version").fetchone()[0]
    if cursor is None:
        sql = (
            "SELECT value FROM ledger_sequence"
            if schema >= 3
            else "SELECT coalesce(max(rowid),0) FROM runs"
        )
        watermark = db.execute(sql).fetchone()[0]
        after = None
    else:
        try:
            if len(cursor) > 2048:
                raise ValueError
            watermark, created, sequence, saved_schema, saved = json.loads(
                base64.urlsafe_b64decode(cursor)
            )
            if (
                type(watermark) is not int
                or type(sequence) is not int
                or not 1 <= sequence <= watermark < 2**63
                or type(created) not in (int, float)
                or not math.isfinite(created)
                or saved_schema != schema
                or saved != filters
            ):
                raise ValueError
            as_datetime(created)
            after = (created, sequence)
        except (TypeError, ValueError, OverflowError, binascii.Error) as error:
            raise ValueError("Invalid history cursor or changed filters") from error
    rows = history_rows(
        db,
        limit + 1,
        watermark=watermark,
        after=after,
        schema=schema,
        details=details,
        **filters,
    )
    next_cursor = None
    if len(rows) > limit:
        last = rows[limit - 1]
        data = [watermark, last["created"], last["history_seq"], schema, filters]
        next_cursor = base64.urlsafe_b64encode(json.dumps(data).encode()).decode()
    results = snapshots(db, rows[:limit], details=details, event_limit=events)
    return {
        "format_version": 1,
        "runs": [asdict(run) for run in results],
        "next_cursor": next_cursor,
    }


def worker_state(heartbeat, now):
    if heartbeat is None:
        return None
    state = heartbeat["state"]
    if state == "active" and abs(now - heartbeat["time"]) > 15:
        return "heartbeat_stale"
    return state


def ledger_status(db, version, app_id):
    now = time.time()
    health = (
        {key: json.loads(value) for key, value in db.execute("SELECT * FROM health")}
        if version >= 3
        else {}
    )
    scheduler = health.get("scheduler")
    state = worker_state(scheduler, now)
    alerts = []
    if state == "heartbeat_stale":
        alerts.append({"reason": "heartbeat_stale"})
    if scheduler:
        scheduler = {
            **scheduler,
            "state": state,
            "time": utc_text(scheduler["time"]),
            "last_reconciliation": utc_text(scheduler.get("last_reconciliation")),
        }
    jobs = []
    for row in db.execute(
        "SELECT id,timezone,cursor,enabled,paused FROM jobs ORDER BY priority,id"
    ):
        result = dict(row)
        result["next_expected"] = utc_text(result.pop("cursor"))
        result["paused"], result["enabled"] = bool(row["paused"]), bool(row["enabled"])
        result["outstanding"], oldest, result["effectively_stale"] = db.execute(
            """SELECT count(*),min(created),count(CASE WHEN state='pending' AND expires<? THEN 1 END) FROM runs
            WHERE job_id=? AND state IN ('pending','running')""",
            (now, row["id"]),
        ).fetchone()
        result["oldest_queued_at"] = utc_text(oldest)
        result["oldest_queued_age_seconds"] = (
            max(0, now - oldest) if isinstance(oldest, (int, float)) else None
        )
        for outcome in ("succeeded", "failed"):
            latest = last_finished_run(db, row["id"], outcome)
            result["last_" + outcome] = (
                {"run_id": latest[0], "finished": utc_text(latest[1])}
                if latest
                else None
            )
        blocked = health.get("blocked:" + row["id"]) if row["enabled"] else None
        if (
            blocked
            and not db.execute(
                """SELECT 1 FROM runs WHERE job_id=? AND state='pending'
                AND id=coalesce(?,id) AND (expires IS NULL OR expires>=?)
                AND (?=0 OR manual=1 AND origin IS NOT 'dependency') LIMIT 1""",
                (row["id"], blocked.get("run_id"), now, row["paused"]),
            ).fetchone()
        ):
            blocked = None
        if blocked:
            blocked = {
                **blocked,
                "checked_at": utc_text(blocked["checked_at"]),
                "next_check": utc_text(blocked["next_check"]),
            }
        result["blocked"] = blocked
        result["success_overdue"] = health.get("success:" + row["id"], {}).get(
            "overdue"
        )
        if result["success_overdue"]:
            alerts.append({"job_id": row["id"], "reason": "success_overdue"})
        if blocked and blocked.get("overdue"):
            alerts.append({"job_id": row["id"], "reason": "max_deferral_exceeded"})
        jobs.append(result)
    running = [
        dict(row)
        for row in db.execute(
            "SELECT id AS run_id,job_id,attempts,started FROM runs WHERE state='running' LIMIT 32"
        )
    ]
    for run in running:
        run["elapsed_wall_seconds"] = (
            max(0, now - run["started"])
            if isinstance(run["started"], (int, float))
            else None
        )
        run["started"] = utc_text(run["started"])
    decisions = []
    if version >= 3:
        for row in db.execute(
            "SELECT * FROM decisions ORDER BY observed DESC LIMIT 100"
        ):
            if row["reason"] in (
                "queue_full",
                "replay_capacity",
                "dependency_queue_full",
            ):
                alerts.append(
                    {
                        "job_id": row["job_id"],
                        "reason": row["reason"],
                        "observed_at": utc_text(row["observed"]),
                    }
                )
            decisions.append(
                {
                    key: utc_text(row[key])
                    if key in ("first", "last", "observed")
                    else row[key]
                    for key in row.keys()
                }
            )
    return {
        "format_version": 1,
        "app_id": app_id,
        "schema": version,
        "timezone": metadata(db, "timezone"),
        "worker": scheduler,
        "jobs": jobs,
        "running": running,
        "decisions": decisions,
        "alerts": alerts,
    }


OPERATIONS = {"run-now", "pause", "resume", "cancel", "replay"}


def validate_request_payload(operation, payload):
    if not isinstance(payload, dict) or operation not in OPERATIONS:
        raise ValueError("invalid_control_payload")
    if operation == "cancel":
        run_id = payload.get("run_id")
        if (
            payload.keys() != {"run_id"}
            or not isinstance(run_id, str)
            or not 1 <= len(run_id) <= 128
        ):
            raise ValueError("invalid_run_id")
    elif operation == "replay":
        required = {"since", "until", "limit", "reason"}
        if (
            not required <= payload.keys() <= required | {"include_success"}
            or type(payload.get("include_success", False)) is not bool
        ):
            raise ValueError("invalid_control_payload")
        since, until, limit = payload["since"], payload["until"], payload["limit"]
        try:
            if (
                type(limit) is not int
                or not 1 <= limit <= 100
                or any(type(stamp) not in (int, float) for stamp in (since, until))
                or since > until
            ):
                raise ValueError
            as_datetime(since)
            as_datetime(until)
        except (ValueError, OverflowError) as error:
            raise ValueError("invalid_replay_range") from error
        reason = payload["reason"]
        if not isinstance(reason, str) or not 1 <= len(reason) <= 200:
            raise ValueError("invalid_replay_reason")
    elif payload:
        raise ValueError("invalid_control_payload")


def create_request(db, token, operation, job_id, payload):
    if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9_.:-]{1,128}", token):
        raise ValueError("Invalid request token")
    if (
        not isinstance(job_id, str)
        or not 1 <= len(job_id) <= 200
        or operation not in OPERATIONS
    ):
        raise ValueError("Invalid control operation or job ID")
    validate_request_payload(operation, payload)
    body = json.dumps(payload, sort_keys=True, allow_nan=False)
    if len(body.encode()) > 4096:
        raise ValueError("Control request exceeds 4 KiB")
    row = db.execute("SELECT * FROM requests WHERE id=?", (token,)).fetchone()
    if row is None:
        if (
            db.execute(
                "SELECT count(*) FROM requests WHERE state='received'"
            ).fetchone()[0]
            >= 256
        ):
            raise ValueError("Control mailbox is full")
        db.execute(
            "INSERT INTO requests(id,operation,job_id,requested,payload) VALUES (?,?,?,?,?)",
            (token, operation, job_id, time.time(), body),
        )
        row = db.execute("SELECT * FROM requests WHERE id=?", (token,)).fetchone()
    if (operation, job_id, body) != (row["operation"], row["job_id"], row["payload"]):
        raise ValueError("Request token already used with different parameters")
    return row


def control(path, app_id, token, operation, job_id, payload, wait):
    if not math.isfinite(wait) or not 0 <= wait <= 60:
        raise ValueError("Control wait must be 0–60 seconds")
    with read_ledger(path, app_id) as (_, version, saved):
        if version != SCHEMA_VERSION:
            raise ValueError("Start the updated worker to migrate this ledger first")
    uri = Path(path).expanduser().resolve(strict=True).as_uri()
    with closing(sqlite3.connect(uri + "?mode=rw", uri=True, timeout=0.3)) as db:
        db.row_factory = sqlite3.Row
        with db:
            db.execute("BEGIN IMMEDIATE")
            if metadata(db, "app_id") != saved:
                raise ValueError("Database identity changed")
            row = create_request(db, token, operation, job_id, payload)
        end = time.monotonic() + wait
        while row is not None and row["state"] == "received" and time.monotonic() < end:
            time.sleep(min(0.1, max(0, end - time.monotonic())))
            row = db.execute("SELECT * FROM requests WHERE id=?", (token,)).fetchone()
        with db:
            db.execute("BEGIN")
            return request_status(db, token)


def request_status(db, token, *, details=False):
    row = db.execute("SELECT * FROM requests WHERE id=?", (token,)).fetchone()
    if row is None:
        raise ValueError("Unknown request token")
    result = json.loads(row["result"]) if row["result"] else {}
    run_ids = result.get("run_ids", [result["run_id"]] if "run_id" in result else [])
    outcomes = {}
    for run_id in run_ids:
        run = db.execute("SELECT state FROM runs WHERE id=?", (run_id,)).fetchone()
        outcomes[run_id] = run[0] if run is not None else "missing"
    state = row["state"]
    if outcomes and all(
        outcome in ("succeeded", "failed", "expired", "skipped")
        for outcome in outcomes.values()
    ):
        state = "completed"
    response = {
        "format_version": 1,
        "request_id": token,
        "operation": row["operation"],
        "job_id": row["job_id"],
        "requested_at": utc_text(row["requested"]),
        "state": state,
        "result": result,
        "outcomes": outcomes,
    }
    if details and row["operation"] == "replay" and state in ("applied", "completed"):
        response["replay_reason"] = json.loads(row["payload"])["reason"]
    return response


def integrity_check(db):
    if [row[0] for row in db.execute("PRAGMA integrity_check(1)")] != ["ok"]:
        raise ValueError("SQLite integrity check failed")
    if db.execute("PRAGMA foreign_key_check").fetchone():
        raise ValueError("Ledger foreign key check failed")


def copy_database(source, destination):
    end = time.monotonic() + 60

    def progress(status, remaining, total):
        if status != getattr(sqlite3, "SQLITE_DONE", 101) and time.monotonic() >= end:
            raise TimeoutError("SQLite backup timed out")

    source.backup(destination, pages=256, progress=progress, sleep=0.05)


def backup(path, app_id, destination):
    destination = Path(destination).expanduser().resolve()
    with read_ledger(path, app_id) as (source, version, saved):
        with destination.open("xb"):
            pass
        try:
            with closing(sqlite3.connect(destination)) as target:
                copy_database(source, target)
                target.execute("PRAGMA journal_mode=DELETE")
            with read_ledger(destination, saved) as (target, _, _):
                integrity_check(target)
        except BaseException:
            destination.unlink(missing_ok=True)
            raise
    return {
        "app_id": saved,
        "schema": version,
        "destination": str(destination),
        "integrity": "ok",
    }


def restore(path, app_id, source):
    from .windows import Ownership

    path = Path(path).expanduser().resolve()
    source = Path(source).expanduser().resolve(strict=True)
    if path.exists() and source.samefile(path):
        raise ValueError("Backup and destination must be different files")
    with read_ledger(source, app_id) as (origin, version, saved):
        integrity_check(origin)
        owner = Ownership(saved, path)
        created = False
        try:
            try:
                with read_ledger(path, saved):
                    pass
            except FileNotFoundError:
                if any(
                    path.with_name(path.name + suffix).exists()
                    for suffix in ("-wal", "-shm", "-journal")
                ):
                    raise ValueError(
                        "Move the old SQLite sidecars before restoring a missing ledger"
                    )
                with path.open("xb"):
                    created = True
            with closing(sqlite3.connect(path, timeout=0.25)) as target:
                copy_database(origin, target)
            with read_ledger(path, saved) as (restored, _, _):
                integrity_check(restored)
        except BaseException:
            if created:
                path.unlink(missing_ok=True)
            raise
        finally:
            owner.close()
    return {
        "app_id": saved,
        "schema": version,
        "destination": str(path),
        "integrity": "ok",
    }


def maintenance(db, version, path, before):
    path = Path(path)
    wal = path.with_name(path.name + "-wal")
    try:
        wal_bytes = wal.stat().st_size
    except FileNotFoundError:
        wal_bytes = 0
    now = time.time()
    day, week = now - 86400, now - 7 * 86400
    recent, last_week, older = db.execute(
        """SELECT count(CASE WHEN created>=? THEN 1 END),
        count(CASE WHEN created>=? AND created<? THEN 1 END),
        count(CASE WHEN created<? THEN 1 END)
        FROM runs WHERE state IN ('pending','running')""",
        (day, week, day, week),
    ).fetchone()
    return {
        "schema": version,
        "database_bytes": path.stat().st_size,
        "wal_bytes": wal_bytes,
        "outstanding": recent + last_week + older,
        "outstanding_by_age": {
            "under_day": recent,
            "one_day_to_one_week": last_week,
            "over_one_week": older,
        },
        "eligible_payloads": db.execute(
            "SELECT count(*) FROM runs WHERE finished<? AND "
            "state NOT IN ('pending','running')"
            + (" AND compacted=0" if version >= 3 else ""),
            (before,),
        ).fetchone()[0],
    }


def inspect_timezone(db):
    name = metadata(db, "timezone")
    try:
        return ZoneInfo(name).key
    except (ValueError, KeyError) as error:
        raise ValueError("Invalid ledger metadata field 'timezone'") from error
