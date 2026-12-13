"""Local operator entry point for inspection, requests, and maintenance."""

import argparse
import csv
import io
import json
import os
import sqlite3
import sys
import time
import uuid
from dataclasses import asdict, fields
from pathlib import Path

from tzlocal import get_localzone_name

from .config import load_config, read_config
from .models import RunSnapshot
from .operator import (
    backup,
    control,
    history_page,
    inspect_timezone,
    json_value,
    ledger_path,
    ledger_status,
    maintenance,
    parse_time,
    read_ledger,
    request_status,
    restore,
    safe_csv_text,
    worker_state,
)
from .preview import preview_schedule
from .storage import DIAGNOSTIC_LIMIT, SCHEMA_VERSION, Store, metadata, storage_reason
from .windows import MODULE_NAME, Ownership, _module_resolves, require_windows, startup


def parser():
    root = argparse.ArgumentParser(prog="laptopscheduler")
    root.add_argument("--app-id")
    root.add_argument("--database", type=Path)
    commands = root.add_subparsers(dest="command", required=True)
    commands.add_parser("status").add_argument("--json", action="store_true")
    history = commands.add_parser("history")
    history.add_argument(
        "action", choices=("page", "export"), default="page", nargs="?"
    )
    history.add_argument("--job", dest="job_id")
    history.add_argument(
        "--outcome",
        choices=("pending", "running", "succeeded", "failed", "expired", "skipped"),
    )
    history.add_argument("--since", type=parse_time)
    history.add_argument("--until", type=parse_time)
    history.add_argument("--limit", type=int, default=50)
    history.add_argument("--cursor")
    history.add_argument("--events", type=int, default=10)
    history.add_argument("--details", action="store_true")
    history.add_argument("--json", action="store_true")
    history.add_argument("--format", choices=("jsonl", "csv"), default="jsonl")
    history.add_argument("--fields", nargs="+")
    events = commands.add_parser("events")
    events.add_argument("--run-id", required=True)
    events.add_argument("--after-id", type=int, default=0)
    events.add_argument("--limit", type=int, default=50)
    events.add_argument("--details", action="store_true")
    doctor = commands.add_parser("doctor")
    doctor.add_argument("--module")
    doctor.add_argument("--working-directory", type=Path)
    doctor.add_argument(
        "--launch",
        action="store_true",
        help="Start the owned task, which may execute jobs",
    )
    doctor.add_argument("--json", action="store_true")
    preview = commands.add_parser("preview")
    preview.add_argument("--config", type=Path, required=True)
    preview.add_argument("--job", required=True)
    preview.add_argument("--from", dest="start", type=parse_time)
    preview.add_argument("--until", type=parse_time)
    preview.add_argument("--next", dest="limit", type=int, default=10)
    preview.add_argument("--cursor", type=float)
    preview.add_argument("--candidate", type=float)
    preview.add_argument("--live", action="store_true")
    for name in ("run-now", "pause", "resume", "cancel", "replay"):
        request = commands.add_parser(name)
        request.add_argument("job")
        request.add_argument("--token", default=None)
        request.add_argument("--wait", type=float, default=2)
        if name == "cancel":
            request.add_argument("run_id")
        elif name == "replay":
            request.add_argument("--since", type=parse_time, required=True)
            request.add_argument("--until", type=parse_time, required=True)
            request.add_argument("--reason", required=True)
            request.add_argument("--limit", type=int, default=100)
            request.add_argument("--include-success", action="store_true")
    request = commands.add_parser("request")
    request.add_argument("token")
    request.add_argument("--details", action="store_true")
    commands.add_parser("backup").add_argument("destination", type=Path)
    commands.add_parser("restore").add_argument("source", type=Path)
    maintain = commands.add_parser("maintenance")
    maintain.add_argument("action", choices=("status", "compact"))
    maintain.add_argument("--before", type=parse_time)
    maintain.add_argument("--apply", action="store_true")
    once = commands.add_parser("run-due")
    once.add_argument("--once", action="store_true", required=True)
    once.add_argument("--config", type=Path, required=True)
    once.add_argument("--timeout", type=float, default=30)
    dashboard = commands.add_parser("dashboard")
    dashboard.add_argument("--port", type=int, default=0)
    return root


def _print(value):
    print(json.dumps(value, default=json_value, indent=2, ensure_ascii=True))


def _history(path, args):
    filters = {
        "job_id": args.job_id,
        "outcome": args.outcome,
        "since": args.since,
        "until": args.until,
    }
    cursor = args.cursor
    export_fields = args.fields or (
        "run_id",
        "job_id",
        "scheduled_time",
        "created_at",
        "outcome",
        "attempts",
        "reason",
        "origin",
    )
    if args.action == "export":
        if set(export_fields) - {field.name for field in fields(RunSnapshot)}:
            raise ValueError("Unknown export field")
        if "error" in export_fields and not args.details:
            raise ValueError("Exporting error details requires --details")
    output = io.StringIO(newline="") if args.format == "csv" else None
    writer = csv.DictWriter(output, fieldnames=export_fields) if output else None
    while True:
        with read_ledger(path, args.app_id) as (db, _, __):
            page = history_page(
                db,
                limit=args.limit,
                cursor=cursor,
                events=args.events,
                details=args.details,
                **filters,
            )
        if args.action == "page":
            _print(page)
            return
        if writer is not None and cursor == args.cursor:
            writer.writeheader()
        for run in page["runs"]:
            row = {name: run[name] for name in export_fields}
            if writer is not None:
                writer.writerow(
                    {
                        key: json_value(value)
                        if hasattr(value, "isoformat")
                        else json.dumps(value, default=json_value)
                        if isinstance(value, (list, tuple, dict))
                        else safe_csv_text(value)
                        for key, value in row.items()
                    }
                )
            else:
                print(json.dumps({"format_version": 1, **row}, default=json_value))
        if output is not None:
            chunk = output.getvalue()
            if hasattr(sys.stdout, "buffer"):
                sys.stdout.flush()
                sys.stdout.buffer.write(chunk.encode("utf-8"))
            else:
                sys.stdout.write(chunk)
            output.seek(0)
            output.truncate()
        cursor = page["next_cursor"]
        if cursor is None:
            return


def _events(path, args):
    from .operator import utc_text

    if not 1 <= args.limit <= 500 or not 0 <= args.after_id < 2**63:
        raise ValueError("Events limit must be 1–500 and after-id must be nonnegative")
    with read_ledger(path, args.app_id) as (db, version, _):
        reason = "reason" if version >= 3 else "NULL AS reason"
        error = f"substr(error,1,{DIAGNOSTIC_LIMIT})" if args.details else "NULL"
        rows = db.execute(
            f"""SELECT id,time,kind,attempt,{reason},{error} AS error
            FROM events WHERE run_id=? AND id>? ORDER BY id LIMIT ?""",
            (args.run_id, args.after_id, args.limit + 1),
        ).fetchall()
    events = [
        {**dict(row), "time": utc_text(row["time"])} for row in rows[: args.limit]
    ]
    _print(
        {
            "format_version": 1,
            "run_id": args.run_id,
            "events": events,
            "next_after_id": events[-1]["id"] if len(rows) > args.limit else None,
        }
    )


def _doctor(path, args):
    import re

    require_windows()
    with read_ledger(path, args.app_id) as (db, version, app_id):
        zone = inspect_timezone(db)
        token = metadata(db, "startup_token")
        health = (
            {
                key: json.loads(value)
                for key, value in db.execute(
                    "SELECT key,value FROM health WHERE key IN ('activated','scheduler')"
                )
            }
            if version >= 3
            else {}
        )
    result = startup("status", app_id, token)
    effective_python = Path(sys.executable).with_name("pythonw.exe")
    remedy = {
        "task_missing": "Install startup from the intended virtual environment.",
        "task_wrong_owner": "Recover the original ledger/token before changing the task.",
        "task_disabled": "Enable the owned task in Task Scheduler or reinstall it.",
        "interpreter_missing": "Recreate the venv, uninstall the owned task, and reinstall from the new venv.",
        "working_directory_missing": "Restore the directory or uninstall and reinstall the owned task.",
        "module_unresolved": "Install the target module in the intended venv and check the working directory.",
        "task_settings_drift": "Uninstall and reinstall the owned task with the intended configuration.",
        "task_action_drift": "Uninstall and reinstall the owned task with the intended module.",
    }
    details = asdict(result)
    raw = details.pop("arguments") or ""
    match = re.fullmatch("-m (" + MODULE_NAME + ")", raw, re.ASCII)
    if result.owned and match:
        details["module"] = match[1]
    if not result.owned:
        details.pop("python", None)
        details.pop("working_directory", None)
    details["worker_handshake"] = health.get("activated")
    reason = result.reason
    if args.module is not None:
        if not re.fullmatch(MODULE_NAME, args.module, re.ASCII):
            raise ValueError("Invalid dotted Python module name")
        cwd = (args.working_directory or Path.cwd()).resolve()
        target_reason = None
        if not cwd.is_dir():
            target_reason = "working_directory_missing"
        elif not effective_python.is_file():
            target_reason = "interpreter_missing"
        elif not _module_resolves(effective_python, cwd, args.module):
            target_reason = "module_unresolved"
        elif result.owned and (
            not match
            or match[1] != args.module
            or not result.python
            or os.path.normcase(result.python)
            != os.path.normcase(str(effective_python))
            or not result.working_directory
            or os.path.normcase(result.working_directory) != os.path.normcase(str(cwd))
        ):
            target_reason = "task_action_drift"
        details["expected"] = {
            "module": args.module,
            "directory": str(cwd),
            "python": str(effective_python),
            "reason": target_reason,
        }
        reason = target_reason or reason
    elif args.working_directory is not None:
        raise ValueError("--working-directory requires --module")
    try:
        local_zone = get_localzone_name()
    except Exception:
        local_zone = None
    state = worker_state(health.get("scheduler"), time.time())
    worker_reason = None
    if state == "heartbeat_stale":
        worker_reason = state
    # Task Scheduler also uses nonzero results for informational states.
    elif result.owned and result.last_task_result not in (
        None,
        0,
        0x41300,
        0x41301,
        0x41303,
        0x41304,
        0x41325,
    ):
        worker_reason = "task_last_run_failed"
    if args.launch:
        if reason is not None:
            raise ValueError(f"Resolve {reason} before sending a launch request")
        startup("launch", app_id, token, expected=result)
    return {
        "format_version": 1,
        "platform": sys.platform,
        "sqlite": sqlite3.sqlite_version,
        "schema": version,
        "app_id": app_id,
        "timezone": zone,
        "local_timezone": local_zone,
        "interpreter": str(effective_python),
        "account": result.principal,
        "startup": details,
        "worker_state": state,
        "worker_reason": worker_reason,
        "reason": reason,
        "remediation": remedy.get(reason),
        "launch_requested": args.launch,
    }


def _preview(args):
    app, jobs, _ = read_config(args.config)
    if args.app_id is not None and args.app_id.casefold() != app["id"].casefold():
        raise ValueError("Config belongs to another application")
    if args.job not in jobs:
        raise ValueError("Unknown config job ID")
    job = jobs[args.job]
    start = args.start if args.start is not None else time.time()
    row = None
    zone = app.get("timezone")
    path = args.database or app.get("database")
    if path is None and sys.platform == "win32" and os.environ.get("LOCALAPPDATA"):
        path = ledger_path(args.app_id or app["id"])
    if path is not None and (args.database is not None or path.is_file()):
        with read_ledger(path, args.app_id or app["id"]) as (db, _, __):
            if zone is None:
                zone = inspect_timezone(db)
            row = db.execute(
                "SELECT anchor,cursor,fingerprint,paused FROM jobs WHERE id=?",
                (args.job,),
            ).fetchone()
    if zone is None and sys.platform == "win32":
        zone = get_localzone_name()
        if zone is None:
            raise ValueError("Cannot discover local timezone; set app.timezone")
    report = preview_schedule(
        job["trigger"],
        job.get("schedule", {}),
        start=start,
        until=args.until,
        limit=args.limit,
        timezone=zone if zone is not None else "UTC",
        catch_up=job.get("catch_up", "latest"),
        max_lateness=job.get("max_lateness", 604800),
        backfill_age=job.get("backfill_age"),
        cursor=args.cursor,
        live=args.live,
        first_run=job.get("first_run", "catch_up"),
        blackouts=job.get("blackouts", ()),
        holidays=job.get("holidays", ()),
        weekdays_only=job.get("weekdays_only", False),
        calendar_timezone=job.get("calendar_timezone"),
        candidate=args.candidate,
        _saved_job=row,
    )
    report["after_success"] = job.get("after_success")
    return report


def _maintenance(path, args):
    before = args.before if args.before is not None else time.time() - 90 * 86400
    with read_ledger(path, args.app_id) as (db, version, app_id):
        plan = maintenance(db, version, path, before)
    if args.action != "compact" or not args.apply:
        return plan
    if version != SCHEMA_VERSION:
        raise ValueError("Start the updated worker to migrate this ledger first")
    owner = Ownership(app_id, path.expanduser().resolve())
    try:
        store = Store(path, app_id)
        try:
            plan["compacted"] = store.compact(before)
            plan["events_pruned"] = store.prune(before)
        finally:
            store.close()
    finally:
        owner.close()
    return plan


def main(argv=None):
    root = parser()
    args = root.parse_args(argv)
    try:
        if args.command == "preview":
            _print(_preview(args))
            return 0
        if args.command == "run-due":
            if args.app_id or args.database:
                raise ValueError(
                    "Set the app ID and database in the config for run-due"
                )
            with load_config(args.config) as scheduler:
                result = scheduler.run_due(timeout=args.timeout)
            _print(result)
            return (
                1
                if any(
                    result[key]
                    for key in (
                        "failed",
                        "expired",
                        "deferred",
                        "retry",
                        "deadline_reached",
                    )
                )
                else 0
            )
        if args.database is None and args.app_id is None:
            root.error("provide --app-id or --database")
        path = (args.database or ledger_path(args.app_id)).expanduser().resolve()
        if args.command == "history":
            _history(path, args)
        elif args.command == "events":
            _events(path, args)
        elif args.command == "request":
            with read_ledger(path, args.app_id) as (db, version, _):
                if version != SCHEMA_VERSION:
                    raise ValueError(
                        "Start the updated worker to migrate this ledger first"
                    )
                _print(request_status(db, args.token, details=args.details))
        elif args.command == "status":
            with read_ledger(path, args.app_id) as (db, version, app_id):
                _print(ledger_status(db, version, app_id))
        elif args.command == "doctor":
            result = _doctor(path, args)
            _print(result)
            return int(
                bool(result["reason"] or (result["worker_reason"] and not args.launch))
            )
        elif args.command == "backup":
            _print(backup(path, args.app_id, args.destination))
        elif args.command == "restore":
            _print(restore(path, args.app_id, args.source))
        elif args.command == "maintenance":
            _print(_maintenance(path, args))
        elif args.command == "dashboard":
            from .dashboard import serve

            serve(path, args.app_id, args.port)
        else:
            body = {}
            if args.command == "cancel":
                body = {"run_id": args.run_id}
            elif args.command == "replay":
                body = {
                    key: getattr(args, key)
                    for key in ("since", "until", "reason", "limit", "include_success")
                }
            result = control(
                path,
                args.app_id,
                args.token or uuid.uuid4().hex,
                args.command,
                args.job,
                body,
                args.wait,
            )
            _print(result)
            return {"received": 6, "rejected": 1}.get(result["state"], 0)
    except FileNotFoundError:
        print("laptopscheduler: required file missing", file=sys.stderr)
        return 3
    except sqlite3.Error as error:
        reason = storage_reason(error)
        print(f"laptopscheduler: {reason}", file=sys.stderr)
        return 4 if reason == "storage_busy" else 5
    except (OSError, RuntimeError, ValueError) as error:
        detail = str(error) if isinstance(error, ValueError) else type(error).__name__
        print(f"laptopscheduler: {detail}", file=sys.stderr)
        return 5
    except KeyboardInterrupt:
        return 130
    return 0
