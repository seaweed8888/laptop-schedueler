"""SQLite ledger. Callers hold transaction() across related mutations."""

import json
import sqlite3
import threading
import time
import uuid
from collections import defaultdict
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

from .models import EventSnapshot, RunSnapshot

SCHEMA_VERSION = 3
DIAGNOSTIC_LIMIT = 2048
TERMINAL = "state NOT IN ('pending','running')"
MIGRATE_3 = (
    "ALTER TABLE runs ADD COLUMN reason TEXT",
    "ALTER TABLE runs ADD COLUMN origin TEXT",
    "ALTER TABLE runs ADD COLUMN source_run_id TEXT",
    "ALTER TABLE runs ADD COLUMN compacted INTEGER NOT NULL DEFAULT 0",
    "ALTER TABLE runs ADD COLUMN history_seq INTEGER",
    "ALTER TABLE runs ADD COLUMN command_key TEXT",
    "ALTER TABLE events ADD COLUMN reason TEXT",
    "UPDATE runs SET history_seq=rowid",
    "CREATE TABLE ledger_sequence (value INTEGER NOT NULL)",
    "INSERT INTO ledger_sequence SELECT coalesce(max(rowid),0) FROM runs",
    """CREATE TRIGGER assign_history_seq AFTER INSERT ON runs BEGIN
        UPDATE ledger_sequence SET value=value+1;
        UPDATE runs SET history_seq=(SELECT value FROM ledger_sequence) WHERE id=new.id;
    END""",
    "CREATE INDEX history_global ON runs(created,history_seq)",
    "CREATE INDEX history_job ON runs(job_id,created,history_seq)",
    "CREATE INDEX history_job_outcome ON runs(job_id,state,created,history_seq)",
    "CREATE INDEX outstanding_job ON runs(job_id) WHERE state IN ('pending','running')",
    "CREATE INDEX dispatch_job ON runs(job_id,priority,scheduled) WHERE state='pending'",
    "CREATE INDEX running_job ON runs(job_id) WHERE state='running'",
    "CREATE UNIQUE INDEX dependency_run ON runs(job_id,source_run_id) WHERE origin='dependency'",
    "CREATE INDEX events_age ON events(time, id)",
    "CREATE INDEX terminal_payload ON runs(finished) WHERE compacted=0 AND state NOT IN ('pending','running')",
    "CREATE TABLE health (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE decisions (job_id TEXT NOT NULL REFERENCES jobs(id),
        reason TEXT NOT NULL, first REAL NOT NULL, last REAL NOT NULL, observed REAL NOT NULL,
        count INTEGER NOT NULL, PRIMARY KEY(job_id,reason))""",
    """CREATE TABLE requests (id TEXT PRIMARY KEY, operation TEXT NOT NULL,
        job_id TEXT NOT NULL, requested REAL NOT NULL, payload TEXT NOT NULL,
        state TEXT NOT NULL DEFAULT 'received', result TEXT)""",
    "CREATE INDEX received_requests ON requests(requested) WHERE state='received'",
)
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
SCHEMA = (
    "CREATE TABLE metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE jobs (
        id TEXT PRIMARY KEY, fingerprint TEXT NOT NULL, trigger TEXT NOT NULL,
        timezone TEXT NOT NULL, anchor REAL, cursor REAL, scan_target REAL,
        candidate REAL, scan_start REAL, paused INTEGER NOT NULL DEFAULT 0,
        enabled INTEGER NOT NULL DEFAULT 1, catch_up TEXT NOT NULL, priority INTEGER NOT NULL
    )""",
    """CREATE TABLE runs (
        id TEXT PRIMARY KEY, job_id TEXT NOT NULL REFERENCES jobs(id),
        scheduled REAL NOT NULL, manual INTEGER NOT NULL,
        state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
        created REAL NOT NULL, started REAL, finished REAL,
        due REAL NOT NULL, expires REAL, error TEXT,
        args TEXT NOT NULL, kwargs TEXT NOT NULL, retries TEXT NOT NULL,
        priority INTEGER NOT NULL
    )""",
    "CREATE UNIQUE INDEX occurrence ON runs(job_id, scheduled) WHERE manual = 0",
    "CREATE INDEX ready ON runs(state, due, priority)",
    """CREATE TABLE events (
        id INTEGER PRIMARY KEY, run_id TEXT NOT NULL REFERENCES runs(id),
        time REAL NOT NULL, kind TEXT NOT NULL, attempt INTEGER NOT NULL, error TEXT
    )""",
    "CREATE INDEX run_events ON events(run_id, id)",
)


def as_datetime(value):
    return None if value is None else EPOCH + timedelta(microseconds=micros(value))


def micros(seconds):
    return round(seconds * 1_000_000)


def deadline(stamp, delay):
    try:
        result = (micros(stamp) + micros(delay)) / 1_000_000
        as_datetime(result)
    except (OverflowError, ValueError, TypeError) as error:
        raise ValueError("Deadline is outside the supported timestamp range") from error
    return result


def storage_reason(error):
    code = getattr(error, "sqlite_errorcode", 0) & 255
    message = str(error).lower()
    if code in (5, 6) or message in (
        "database is locked",
        "database table is locked",
    ):
        return "storage_busy"
    if not code:
        for prefix, reason in (
            ("database or disk is full", "storage_full"),
            ("disk i/o error", "storage_io"),
            ("attempt to write a readonly", "storage_read_only"),
            ("database disk image is malformed", "storage_corrupt"),
            ("unable to open database file", "storage_unavailable"),
        ):
            if message.startswith(prefix):
                return reason
    return {
        8: "storage_read_only",
        10: "storage_io",
        11: "storage_corrupt",
        13: "storage_full",
        14: "storage_unavailable",
        26: "storage_corrupt",
    }.get(code, "storage_error")


def metadata(db, key):
    row = db.execute("SELECT value FROM metadata WHERE key=?", (key,)).fetchone()
    if row is None:
        raise ValueError(f"Missing ledger metadata field {key!r}")
    return row[0]


class Store:
    def __init__(
        self,
        path: Path,
        app_id: str,
        timezone_name=None,
        *,
        resolve_zone=None,
        defer_timezone_update=False,
    ):
        self.lock = threading.RLock()
        self.on_error = None
        self.db = sqlite3.connect(
            path, timeout=0.05, check_same_thread=False, isolation_level=None
        )
        self.db.row_factory = sqlite3.Row
        try:
            self.db.execute("PRAGMA foreign_keys=ON")
            self.db.execute("PRAGMA synchronous=FULL")
            version = self.db.execute("PRAGMA user_version").fetchone()[0]
            if not 0 <= version <= SCHEMA_VERSION:
                raise ValueError(
                    f"Unsupported database schema {version}; expected {SCHEMA_VERSION}"
                )
            if version == 0:
                if self.db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' LIMIT 1"
                ).fetchone():
                    raise ValueError("Refusing an unversioned, nonempty database")
            elif self.meta("app_id").casefold() != app_id.casefold():
                raise ValueError("Database belongs to another application")
            if self.db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise ValueError("Ledger requires WAL on a local SQLite filesystem")
            with self.transaction() as db:
                if db.execute("PRAGMA user_version").fetchone()[0] != version:
                    raise ValueError("Ledger schema changed during open")
                if version == 0:
                    for statement in SCHEMA:
                        db.execute(statement)
                    zone = resolve_zone(None) if resolve_zone else timezone_name
                    db.executemany(
                        "INSERT INTO metadata VALUES (?, ?)",
                        [
                            ("app_id", app_id),
                            ("timezone", zone),
                            ("startup_token", uuid.uuid4().hex),
                        ],
                    )
                elif version == 1:
                    db.execute("ALTER TABLE jobs ADD COLUMN scan_start REAL")
                self.app_id = self.meta("app_id")
                if self.app_id.casefold() != app_id.casefold():
                    raise ValueError("Database belongs to another application")
                if version != 0:
                    saved = self.meta("timezone")
                    zone = resolve_zone(saved) if resolve_zone else saved
                    if zone != saved and not defer_timezone_update:
                        db.execute(
                            "UPDATE metadata SET value=? WHERE key='timezone'", (zone,)
                        )
                if version < 3:
                    for statement in MIGRATE_3:
                        db.execute(statement)
                    db.execute("SELECT scan_start FROM jobs LIMIT 0")
                    db.execute("SELECT reason, compacted FROM runs LIMIT 0")
                    if db.execute("PRAGMA foreign_key_check").fetchone():
                        raise ValueError("Ledger migration found invalid foreign keys")
                    db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
                db.execute(
                    "CREATE INDEX IF NOT EXISTS finished_job_outcome ON runs(job_id,state,finished)"
                )
                db.execute(
                    """CREATE INDEX IF NOT EXISTS replay_success ON runs(job_id,scheduled)
                    WHERE origin='replay' AND state='succeeded'"""
                )
            self.timezone_name = zone
            self.migrated_from = version if version != SCHEMA_VERSION else None
        except BaseException:
            self.db.close()
            raise

    @contextmanager
    def reading(self):
        with self.lock:
            try:
                yield self.db
            except sqlite3.Error as error:
                if self.on_error is not None:
                    self.on_error(error)
                raise

    @contextmanager
    def transaction(self):
        with self.lock:
            try:
                for delay in (0.01, 0.03, 0.06, None):
                    try:
                        self.db.execute("BEGIN IMMEDIATE")
                        break
                    except sqlite3.OperationalError as error:
                        if delay is None or storage_reason(error) != "storage_busy":
                            raise
                        time.sleep(delay)
                try:
                    yield self.db
                    self.db.execute("COMMIT")
                except BaseException:
                    if self.db.in_transaction:
                        self.db.execute("ROLLBACK")
                    raise
            except sqlite3.Error as error:
                if self.on_error is not None:
                    self.on_error(error)
                raise

    def meta(self, key):
        with self.reading():
            return metadata(self.db, key)

    def event(self, run_id, now, kind, attempt=0, error=None, reason=None):
        self.db.execute(
            "INSERT INTO events(run_id,time,kind,attempt,error,reason) VALUES (?,?,?,?,?,?)",
            (run_id, now, kind, attempt, error, reason),
        )

    def health(self, key, value):
        self.db.execute(
            "INSERT INTO health VALUES (?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value)),
        )

    def decision(self, job_id, reason, first, last, observed):
        self.db.execute(
            """INSERT INTO decisions VALUES (?,?,?,?,?,1) ON CONFLICT(job_id,reason)
            DO UPDATE SET first=min(first,excluded.first),last=max(last,excluded.last),
                observed=excluded.observed,count=count+1""",
            (job_id, reason, first, last, observed),
        )

    def enqueue(
        self,
        job,
        scheduled,
        now,
        *,
        manual=False,
        skipped=False,
        reason=None,
        origin=None,
        source_run_id=None,
    ):
        run_id = uuid.uuid4().hex
        state = "skipped" if skipped else "pending"
        reason = reason or ("overlap_busy" if skipped else None)
        origin = origin or ("manual" if manual else "scheduled")
        expires = (
            deadline(now, job.max_lateness)
            if origin in ("dependency", "replay")
            else (None if manual else deadline(scheduled, job.max_lateness))
        )
        inserted = self.db.execute(
            """INSERT INTO runs(id,job_id,scheduled,manual,state,created,finished,due,
                expires,args,kwargs,retries,priority,reason,origin,source_run_id,command_key)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
            (
                run_id,
                job.id,
                scheduled,
                manual,
                state,
                now,
                now if skipped else None,
                max(scheduled, now),
                expires,
                job.args_json,
                job.kwargs_json,
                json.dumps(job.retries),
                job.priority,
                reason,
                origin,
                source_run_id,
                job.command_key,
            ),
        ).rowcount
        if inserted:
            self.event(run_id, now, "skipped" if skipped else "queued", 0, None, reason)
            return run_id
        if origin == "dependency":
            existing = self.db.execute(
                "SELECT id FROM runs WHERE job_id=? AND source_run_id=? AND origin='dependency'",
                (job.id, source_run_id),
            ).fetchone()
        elif not manual:
            existing = self.db.execute(
                "SELECT id FROM runs WHERE job_id=? AND scheduled=? AND manual=0",
                (job.id, scheduled),
            ).fetchone()
        else:
            existing = None
        if existing is None:
            raise sqlite3.IntegrityError("Run enqueue did not create an invocation")
        return existing[0]

    def outstanding(self, job_id):
        return self.db.execute(
            "SELECT count(*) FROM runs WHERE job_id=? AND state IN ('pending','running')",
            (job_id,),
        ).fetchone()[0]

    def finish(
        self,
        row,
        now,
        error=None,
        interrupted=False,
        reason=None,
        permanent=False,
        retry_delay=None,
    ):
        retry = False
        due = row["due"]
        if error is not None and not permanent:
            try:
                retries = json.loads(row["retries"])
                if not isinstance(retries, list) or row["attempts"] < 1:
                    raise ValueError
            except (ValueError, TypeError, RecursionError):
                reason = "invalid_retry_policy"
            else:
                if row["attempts"] <= len(retries):
                    delay = (
                        retries[row["attempts"] - 1]
                        if retry_delay is None
                        else retry_delay
                    )
                    try:
                        if type(delay) not in (int, float) or delay < 0:
                            raise ValueError
                        due = deadline(now, delay)
                        retry = True
                    except ValueError:
                        reason = "invalid_retry_deadline"
        state = "pending" if retry else ("succeeded" if error is None else "failed")
        if error is not None:
            error = error[:DIAGNOSTIC_LIMIT]
            reason = reason or (
                "callback_failed" if retry else "retry_budget_exhausted"
            )
        self.db.execute(
            "UPDATE runs SET state=?,due=?,finished=?,error=?,reason=? WHERE id=?",
            (state, due, None if retry else now, error, reason, row["id"]),
        )
        if interrupted:
            self.event(row["id"], now, "interrupted", row["attempts"], error)
        self.event(
            row["id"], now, "retry" if retry else state, row["attempts"], error, reason
        )
        return state, reason

    def recover(self, now):
        with self.transaction() as db:
            for row in db.execute(
                "SELECT * FROM runs WHERE state='running'"
            ).fetchall():
                self.finish(
                    row,
                    now,
                    "Process interrupted before outcome commit",
                    interrupted=True,
                )

    def history(self, job_id, limit):
        with self.reading():
            return snapshots(self.db, history_rows(self.db, limit, job_id=job_id))

    def prune(self, before, *, db=None, limit=500):
        if db is None:
            with self.transaction() as connection:
                return self.prune(before, db=connection, limit=limit)
        return db.execute(
            f"""DELETE FROM events WHERE id IN (SELECT e.id FROM events e
            JOIN runs r ON r.id=e.run_id WHERE e.time < ? AND r.{TERMINAL}
            ORDER BY e.time,e.id LIMIT ?)""",
            (before, limit),
        ).rowcount

    def compact(self, before, *, limit=500):
        with self.transaction() as db:
            return db.execute(
                f"""UPDATE runs SET args='[]',kwargs='{{}}',retries='[]',error=NULL,compacted=1
                WHERE rowid IN (SELECT rowid FROM runs WHERE compacted=0 AND {TERMINAL}
                AND finished<? ORDER BY finished LIMIT ?)""",
                (before, limit),
            ).rowcount

    def close(self):
        with self.lock:
            self.db.close()


def last_finished_run(db, job_id, outcome):
    return db.execute(
        """SELECT id,finished FROM runs WHERE job_id=? AND state=? AND finished IS NOT NULL
        ORDER BY finished DESC,rowid DESC LIMIT 1""",
        (job_id, outcome),
    ).fetchone()


def history_rows(
    db,
    limit,
    *,
    job_id=None,
    outcome=None,
    since=None,
    until=None,
    watermark=None,
    after=None,
    schema=SCHEMA_VERSION,
    details=True,
):
    sequence = "history_seq" if schema >= 3 else "rowid"
    filters, values = [], []
    for clause, value in (
        ("job_id=?", job_id),
        ("state=?", outcome),
        ("created>=?", since),
        ("created<=?", until),
        (f"{sequence}<=?", watermark),
    ):
        if value is not None:
            filters.append(clause)
            values.append(value)
    if after is not None:
        filters.append(f"(created,{sequence})<(?,?)")
        values.extend(after)
    where = " WHERE " + " AND ".join(filters) if filters else ""
    error = f"substr(error,1,{DIAGNOSTIC_LIMIT})" if details else "NULL"
    columns = (
        "id,job_id,scheduled,manual,state,attempts,created,started,finished,due,expires"
    )
    if schema >= 3:
        columns += ",reason,origin,source_run_id"
    return db.execute(
        f"""SELECT {sequence} AS history_seq,{columns},{error} AS error FROM runs{where}
            ORDER BY created DESC,{sequence} DESC LIMIT ?""",
        (*values, limit),
    ).fetchall()


def snapshots(db, rows, *, details=True, event_limit=None):
    events = defaultdict(list)
    ids = [row["id"] for row in rows] if event_limit != 0 else []
    reason = "reason" if rows and "reason" in rows[0].keys() else "NULL AS reason"
    error = f"substr(error,1,{DIAGNOSTIC_LIMIT})" if details else "NULL"
    for start in range(0, len(ids), 500):
        batch = ids[start : start + 500]
        placeholders = ",".join("?" for _ in batch)
        query = f"SELECT id,run_id,time,kind,attempt,{reason},{error} AS error FROM events WHERE run_id IN ({placeholders})"
        params = batch
        if event_limit is not None:
            query = f"""SELECT * FROM (SELECT *,row_number() OVER
            (PARTITION BY run_id ORDER BY id DESC) AS n FROM ({query})) WHERE n<=?"""
            params = [*batch, event_limit]
        for event in db.execute(query + " ORDER BY run_id,id", params):
            events[event["run_id"]].append(event)
    return tuple(snapshot(r, events[r["id"]], details) for r in rows)


def snapshot(r, events, details):
    invalid = []

    def timestamp(row, field):
        try:
            return as_datetime(row[field])
        except (OverflowError, ValueError, TypeError):
            invalid.append((field, repr(row[field])[:100] if details else "invalid"))
            return None

    origin = (
        r["origin"]
        if "origin" in r.keys() and r["origin"]
        else "manual"
        if r["manual"]
        else "scheduled"
    )
    return RunSnapshot(
        run_id=r["id"],
        job_id=r["job_id"],
        scheduled_time=timestamp(r, "scheduled"),
        manual=bool(r["manual"]) and origin != "dependency",
        outcome=r["state"],
        attempts=r["attempts"],
        created_at=timestamp(r, "created"),
        started_at=timestamp(r, "started"),
        finished_at=timestamp(r, "finished"),
        next_attempt_at=timestamp(r, "due"),
        expires_at=timestamp(r, "expires"),
        error=r["error"][:DIAGNOSTIC_LIMIT] if details and r["error"] else None,
        events=tuple(
            EventSnapshot(
                timestamp(e, "time"),
                e["kind"],
                e["attempt"],
                e["error"][:DIAGNOSTIC_LIMIT] if details and e["error"] else None,
                e["reason"] if "reason" in e.keys() else None,
            )
            for e in events
        ),
        invalid_timestamps=tuple(invalid),
        reason=r["reason"] if "reason" in r.keys() else None,
        origin=origin,
        source_run_id=r["source_run_id"] if "source_run_id" in r.keys() else None,
    )
