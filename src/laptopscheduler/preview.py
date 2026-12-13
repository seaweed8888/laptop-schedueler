"""Bounded schedule inspection using the runtime trigger arithmetic."""

import time

from .operator import json_value
from .scheduler import (
    LaptopScheduler,
    _declared_trigger,
    _seconds,
    _zone,
    calendar_allows,
    calendar_rules,
    discovery_start,
)
from .storage import as_datetime, deadline


def preview_schedule(
    kind,
    options,
    *,
    start,
    until=None,
    limit=10,
    timezone="UTC",
    catch_up="latest",
    max_lateness=604800,
    backfill_age=None,
    anchor=None,
    cursor=None,
    first_run="catch_up",
    live=False,
    blackouts=(),
    holidays=(),
    weekdays_only=False,
    calendar_timezone=None,
    candidate=None,
    _saved_job=None,
):
    """Preview inclusive UTC epoch bounds. Pass the saved anchor/cursor for an existing job."""
    if kind not in ("cron", "interval", "date") or catch_up not in (
        "latest",
        "skip",
        "all",
    ):
        raise ValueError("Invalid trigger or catch-up policy")
    if first_run not in ("catch_up", "future"):
        raise ValueError("Invalid first-run policy")
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError("Preview limit must be 1–1000")
    start = deadline(start, 0)
    until = deadline(until, 0) if until is not None else None
    if until is not None and until < start:
        raise ValueError("Preview end is before its start")
    age = _seconds(max_lateness, "max_lateness", positive=True)
    if backfill_age is not None and catch_up != "skip":
        age = min(age, _seconds(backfill_age, "backfill_age"))
    cutoff = discovery_start(until, catch_up, age) if until is not None else None
    options = {"timezone": _zone(timezone), **options}
    calendar_zone = _zone(calendar_timezone or timezone)
    intervals, dates = calendar_rules(blackouts, holidays, calendar_zone)
    trigger, _, zone_name, changed = _declared_trigger(
        kind,
        options,
        start,
        _saved_job,
        (calendar_zone, intervals, dates, weekdays_only),
        anchor=deadline(anchor, 0) if anchor is not None else None,
    )
    if cursor is not None:
        cursor = LaptopScheduler._next(trigger, deadline(cursor, 0))
    elif _saved_job is not None and not changed:
        saved = _saved_job["cursor"]
        cursor = (
            LaptopScheduler._next(trigger, max(start, saved))
            if saved is not None
            else None
        )
    else:
        lower = deadline(start, 0.000001) if changed or first_run == "future" else start
        cursor = LaptopScheduler._next(trigger, lower)
    last = deadline(candidate, 0) if candidate is not None else None
    if last is not None and (
        catch_up != "latest"
        or until is None
        or not cutoff <= last <= until
        or (cursor is not None and last >= cursor)
    ):
        raise ValueError("Invalid preview continuation candidate")
    occurrences = []
    candidates = []
    end_scan = time.monotonic() + 0.1
    while (
        cursor is not None
        and (until is None or cursor <= until)
        and len(candidates) < limit
    ):
        candidates.append(cursor)
        cursor = LaptopScheduler._after(trigger, cursor)
        if time.monotonic() >= end_scan:
            break
    partial = cursor is not None and (until is None or cursor <= until)
    paused = _saved_job is not None and bool(_saved_job["paused"])
    if paused:
        last = None
    for stamp in candidates:
        utc = as_datetime(stamp)
        zone = trigger.timezone if hasattr(trigger, "timezone") else options["timezone"]
        if isinstance(zone, str):
            zone = _zone(zone)
        local = utc.astimezone(zone)
        if paused:
            reason = "paused_range"
        elif until is not None and catch_up == "skip" and not live:
            reason = "startup_skip"
        elif until is not None and stamp < cutoff:
            reason = "outside_discovery_window"
        elif not calendar_allows(stamp, calendar_zone, intervals, dates, weekdays_only):
            reason = "calendar_excluded"
        elif until is None:
            reason = "scheduled"
        elif catch_up == "latest":
            last = stamp
            reason = "coalescing_pending"
        else:
            reason = "queued"
        occurrences.append(
            {
                "utc": json_value(utc),
                "local": local.isoformat(),
                "offset_seconds": local.utcoffset().total_seconds(),
                "fold": local.fold,
                "reason": reason,
            }
        )
    if until is not None and catch_up == "latest" and last is not None:
        selected = json_value(as_datetime(last))
        for row in occurrences:
            if row["reason"] == "coalescing_pending":
                row["reason"] = (
                    ("coalescing_pending" if partial else "queued")
                    if row["utc"] == selected
                    else "coalesced_range"
                )
    else:
        selected = None
    return {
        "format_version": 1,
        "timezone": zone_name,
        "uses_saved_schedule": _saved_job is not None and not changed,
        "occurrences": occurrences,
        "next_cursor": cursor if partial else None,
        "candidate": last if partial else None,
        "selected_latest": selected if not partial else None,
        "anchor": trigger.start_date.timestamp() if kind == "interval" else None,
    }
