"""Compare schema-1 and migrated lookups in a temporary seeded ledger."""

import argparse
import json
import shutil
import sqlite3
import statistics
import tempfile
import time
from contextlib import closing
from pathlib import Path

from laptopscheduler.storage import Store, history_rows, snapshots

NOW = 1_800_000_000
KEEP = NOW - 86_400
JOBS = 128
LIVE = 4_000

OLD_HISTORY = "SELECT * FROM runs WHERE (? IS NULL OR job_id=?) ORDER BY created DESC,rowid DESC LIMIT ?"
NEW_HISTORY = (
    "SELECT * FROM runs WHERE job_id=? ORDER BY created DESC,history_seq DESC LIMIT ?"
)
OUTSTANDING = (
    "SELECT count(*) FROM runs WHERE job_id=? AND state IN ('pending','running')"
)
OLD_CLAIM = """SELECT r.* FROM runs r JOIN jobs j ON j.id=r.job_id
WHERE r.state='pending' AND ((r.due<=? AND r.scheduled<=?) OR r.expires<?)
AND j.enabled=1 AND (j.paused=0 OR r.manual=1) ORDER BY r.priority,r.scheduled,r.rowid"""
NEW_CLAIM = """SELECT r.* FROM jobs j JOIN runs r ON r.id=(SELECT id FROM runs
WHERE job_id=j.id AND state='pending' AND ((due<=? AND scheduled<=? AND reason IS NOT 'invocation_incompatible') OR expires<?)
AND (j.paused=0 OR manual=1 AND origin IS NOT 'dependency') ORDER BY priority,scheduled,rowid LIMIT 1)
WHERE j.enabled=1 ORDER BY r.priority,r.scheduled,r.rowid"""
PRUNE = """SELECT e.id FROM events e JOIN runs r ON r.id=e.run_id
WHERE e.time<? AND r.state NOT IN ('pending','running') ORDER BY e.time,e.id LIMIT 500"""


def seed(db, rows):
    db.executemany(
        "INSERT INTO jobs(id,fingerprint,trigger,timezone,catch_up,priority) VALUES (?,'bench','date','UTC','all',0)",
        ((f"job-{n}",) for n in range(JOBS)),
    )
    db.executemany(
        """INSERT INTO runs(id,job_id,scheduled,manual,state,created,finished,due,args,kwargs,retries,priority,error)
        VALUES (?,?,?,0,?,?,?,?,?,?,?,0,?)""",
        (
            (
                f"bench-{n}",
                f"job-{n % JOBS}",
                NOW - n,
                "pending" if n < LIVE else "failed",
                NOW - n // 2,
                None if n < LIVE else KEEP - n,
                NOW - n,
                '["example"]',
                "{}",
                "[10]",
                "e" * 32_768 if n == LIVE + 128 else None,
            )
            for n in range(rows)
        ),
    )
    db.execute(
        "INSERT INTO events(run_id,time,kind,attempt,error) SELECT id,finished,'failed',1,error FROM runs WHERE finished IS NOT NULL"
    )
    db.commit()


def measure(db, query, params, action=None):
    plan = [row[3] for row in db.execute("EXPLAIN QUERY PLAN " + query, params)]
    action = action or (lambda: db.execute(query, params).fetchall())
    durations = []
    for _ in range(9):
        start = time.perf_counter()
        action()
        durations.append((time.perf_counter() - start) * 1000)
    return {"median_ms": round(statistics.median(durations), 3), "plan": plan}


def benchmark(db, migrated):
    if migrated:
        history = measure(
            db,
            NEW_HISTORY,
            ("job-0", 100),
            lambda: snapshots(db, history_rows(db, 100, job_id="job-0")),
        )
    else:

        def original_history():
            for row in db.execute(OLD_HISTORY, ("job-0", "job-0", 100)):
                db.execute(
                    "SELECT * FROM events WHERE run_id=? ORDER BY id", (row["id"],)
                ).fetchall()

        history = measure(db, OLD_HISTORY, ("job-0", "job-0", 100), original_history)
    return {
        "history_with_events": history,
        "outstanding": measure(db, OUTSTANDING, ("job-0",)),
        "claim_selection": measure(
            db, NEW_CLAIM if migrated else OLD_CLAIM, (NOW,) * 3
        ),
        "prune_selection": measure(db, PRUNE, (KEEP,)),
    }


def sizes(path):
    return {
        "database": path.stat().st_size,
        "wal": path.with_name(path.name + "-wal").stat().st_size,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rows", type=int, default=100_000)
    args = parser.parse_args()
    if not LIVE + 128 < args.rows <= 1_000_000:
        parser.error("--rows must be 4129–1000000")
    fixture = (
        Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "schema1.sqlite3"
    )
    with tempfile.TemporaryDirectory() as directory:
        path = Path(directory) / "benchmark.sqlite3"
        shutil.copyfile(fixture, path)
        with closing(sqlite3.connect(path)) as db:
            db.row_factory = sqlite3.Row
            seed(db, args.rows)
            before = benchmark(db, False)
        store = Store(path, "schema-one-fixture")
        try:
            after = benchmark(store.db, True)
            initial_size = sizes(path)
            pruned, compacted = store.prune(KEEP), store.compact(KEEP)
            assert store.db.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
            report = {
                "sqlite": sqlite3.sqlite_version,
                "seed_rows": args.rows,
                "jobs": JOBS,
                "live": LIVE,
                "oversized_error_bytes": 32_768,
                "iterations": 9,
                "schema1": before,
                "schema3": after,
                "bytes_before": initial_size,
                "bytes_after": sizes(path),
                "events_pruned": pruned,
                "payloads_compacted": compacted,
            }
            print(json.dumps(report, indent=2))
        finally:
            store.close()


if __name__ == "__main__":
    main()
