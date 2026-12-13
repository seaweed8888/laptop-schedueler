"""Versioned local declarations. Loading a worker config imports trusted code."""

from importlib import import_module
from pathlib import Path

try:
    import tomllib
except ModuleNotFoundError:  # Python 3.10
    import tomli as tomllib

from .command import command_callback
from .operator import validate_app_id
from .scheduler import LaptopScheduler, _seconds, _zone
from .windows import require_windows


def read_config(path):
    path = Path(path).expanduser().resolve(strict=True)
    with path.open("rb") as stream:
        data = tomllib.load(stream)
    if (
        type(data.get("version")) is not int
        or data["version"] != 1
        or set(data) - {"version", "app", "jobs"}
    ):
        raise ValueError("Config requires version=1 and app/jobs tables")
    app = data.get("app")
    if not isinstance(app, dict) or "id" not in app:
        raise ValueError("Config requires app.id")
    validate_app_id(app["id"])
    if set(app) - {
        "id",
        "database",
        "timezone",
        "keep_awake",
        "max_workers",
        "event_retention",
        "payload_retention",
        "priority_aging_seconds",
    }:
        raise ValueError("Unknown option in [app]")
    if "database" in app:
        if not isinstance(app["database"], str) or not app["database"]:
            raise ValueError("app.database must be a nonempty path")
        app["database"] = (path.parent / app["database"]).resolve()
    jobs = data.get("jobs", {})
    if not isinstance(jobs, dict):
        raise ValueError("[jobs] must contain named job tables")
    for job_id, job in jobs.items():
        if not isinstance(job, dict) or job.get("trigger") not in (
            "interval",
            "cron",
            "date",
        ):
            raise ValueError(f"jobs.{job_id}.trigger must be interval, cron or date")
        if "schedule" in job and not isinstance(job["schedule"], dict):
            raise ValueError(f"jobs.{job_id}.schedule must be a table")
        if ("callable" in job) == ("argv" in job):
            raise ValueError(f"jobs.{job_id} requires exactly one callable or argv")
    return app, jobs, path.parent


def _callable(path):
    if not isinstance(path, str):
        raise ValueError("Callable must be module:object")
    module, sep, attr = path.partition(":")
    if not sep or not all(
        piece.isidentifier() for piece in (*module.split("."), *attr.split("."))
    ):
        raise ValueError("Callable must be module:object")
    value = import_module(module)
    for key in attr.split("."):
        value = getattr(value, key)
    if not callable(value):
        raise ValueError("Configured object is not callable")
    return value


def _register(scheduler, definitions, directory, zone):
    registry = {}
    for job_id, definition in definitions.items():
        job = dict(definition)
        try:
            kind = job.pop("trigger")
            schedule = job.pop("schedule", {})
            command_key = None
            if "callable" in job:
                function = _callable(job.pop("callable"))
            else:
                function, command_key = command_callback(
                    job.pop("argv"),
                    directory / job.pop("working_directory", "."),
                    _seconds(
                        job.pop("timeout_seconds"), "timeout_seconds", positive=True
                    ),
                    job.pop("env_keys", ()),
                    scheduler._cancel_commands,
                )
            if "endpoint_probe" in job:
                job["endpoint_probe"] = _callable(job["endpoint_probe"])
            job.setdefault("calendar_timezone", zone.key)
            scheduler._decorator(
                kind,
                job_id,
                _registry=registry,
                _command_key=command_key,
                **job,
                **{"timezone": zone, **schedule},
            )(function)
        except (
            TypeError,
            ValueError,
            OSError,
            ImportError,
            AttributeError,
            KeyError,
        ) as error:
            raise ValueError(
                f"Invalid declaration at jobs.{job_id}: {error}"
            ) from error
    return registry


def load_config(path) -> LaptopScheduler:
    require_windows()
    app, jobs, directory = read_config(path)
    app_id = app.pop("id")
    scheduler = LaptopScheduler(app_id, **app, _defer_timezone_update=True)
    try:
        scheduler._jobs = _register(scheduler, jobs, directory, scheduler.timezone)
    except BaseException:
        scheduler.shutdown()
        raise
    return scheduler


def reload_config(scheduler: LaptopScheduler, path):
    """Atomically replace active declarations from a trusted local file."""
    import time

    app, jobs, directory = read_config(path)
    if (
        app["id"].casefold() != scheduler.app_id.casefold()
        or app.get("database", scheduler.database) != scheduler.database
    ):
        raise ValueError("Reload cannot change the app ID or database")
    # These settings determine the lifetime of the current owner and its workers.
    for key in (
        "keep_awake",
        "max_workers",
        "event_retention",
        "payload_retention",
        "priority_aging_seconds",
    ):
        old = getattr(
            scheduler, "_priority_aging" if key == "priority_aging_seconds" else key
        )
        if key in app and app[key] != old:
            raise ValueError(f"Reload cannot change app.{key}")
    zone = _zone(app["timezone"]) if "timezone" in app else scheduler.timezone
    with scheduler._lifecycle:
        scheduler._check_open()
        registry = _register(scheduler, jobs, directory, zone)
        with scheduler._store.lock:
            with scheduler._store.transaction() as db:
                scheduler._activate(db, time.time(), registry)
                db.execute(
                    "UPDATE metadata SET value=? WHERE key='timezone'", (zone.key,)
                )
            scheduler._jobs = registry
            scheduler.timezone = zone
            scheduler._reconcile_offset = 0
    scheduler._wake.set()
    scheduler._work.set()
