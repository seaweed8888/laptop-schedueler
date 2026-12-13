"""Generate the disposable upgrade fixture with the published 1.0.0 wheel."""

import os
import sqlite3
import subprocess
import sys
import time
from datetime import datetime, timezone
from importlib.metadata import version
from pathlib import Path

from laptopscheduler import LaptopScheduler

NOW = 1_800_000_000
APP = "schema-one-fixture"


def seed(path, crash):
    time.time = lambda: NOW
    scheduler = LaptopScheduler(
        APP, database=path, timezone="America/Los_Angeles", keep_awake=False
    )
    scheduler._windows.ready = lambda job: job.id in {"succeeded", "interrupted"}
    future = datetime.fromtimestamp(NOW + 86400, timezone.utc)
    for name in ("pending", "paused", "disabled", "interrupted", "succeeded"):
        if crash and name == "disabled":
            continue
        action = (lambda: os._exit(17)) if name == "interrupted" else (lambda: None)
        scheduler.date(
            id=name,
            run_date=future,
            retries=(5,),
            catch_up="skip",
            priority=-1 if name == "succeeded" else 0,
        )(action)
        if not crash and name != "interrupted" or crash and name == "interrupted":
            scheduler.run_job(name)
    scheduler.pause_job("paused")
    scheduler._prepare(NOW)
    scheduler._execute_one()
    scheduler.shutdown()


def main():
    if version("laptopscheduler") != "1.0.0":
        raise SystemExit("Use an isolated environment with the published 1.0.0 wheel")
    path = Path(sys.argv[1]).resolve()
    if len(sys.argv) == 3 and sys.argv[2] == "--interrupt":
        seed(path, True)
        raise SystemExit("Expected the fixture worker to exit at the committed claim")
    if path.exists():
        raise SystemExit("Choose a new path for the fixture")
    seed(path, False)
    process = subprocess.run(
        [sys.executable, __file__, str(path), "--interrupt"], check=False
    )
    if process.returncode != 17:
        raise SystemExit(f"Fixture worker exit code was {process.returncode}")
    with sqlite3.connect(path) as db:
        assert db.execute("PRAGMA user_version").fetchone() == (1,)
        assert db.execute("PRAGMA integrity_check").fetchone() == ("ok",)
        db.execute("PRAGMA journal_mode=DELETE")


if __name__ == "__main__":
    main()
