"""Read-only, loopback operator dashboard."""

import csv
import io
import secrets
import sqlite3
from datetime import datetime
from html import escape
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import parse_qs, urlencode, urlsplit
from zoneinfo import ZoneInfo

from .operator import history_page, ledger_status, read_ledger, safe_csv_text

OUTCOMES = ("pending", "running", "succeeded", "failed", "expired", "skipped")


def _cell(value):
    return escape(str(value)) if value is not None else "—"


def _table(headers, rows):
    head = "".join(f'<th scope="col">{_cell(header)}</th>' for header in headers)
    body = "".join(
        "<tr>" + "".join(f"<td>{_cell(value)}</td>" for value in row) + "</tr>"
        for row in rows
    )
    return f'<div class="scroll" tabindex="0"><table><thead><tr>{head}</tr></thead><tbody>{body}</tbody></table></div>'


def _page(status, history, filters, zone):
    def local(value):
        return value.astimezone(zone).isoformat(timespec="seconds") if value else None

    def local_text(value):
        return (
            local(datetime.fromisoformat(value.replace("Z", "+00:00")))
            if value
            else None
        )

    worker = status["worker"]
    worker_text = (
        worker["state"].replace("_", " ") if worker else "No heartbeat recorded"
    )
    worker_at = local_text(worker["time"]) if worker else "—"
    jobs = _table(
        (
            "Job",
            "State",
            "Next occurrence",
            "Outstanding",
            "Oldest queued",
            "Queue age (s)",
            "Last success",
            "Last failure",
            "Deferral",
        ),
        (
            (
                job["id"],
                "Disabled"
                if not job["enabled"]
                else "Paused"
                if job["paused"]
                else "Enabled",
                local_text(job["next_expected"]),
                job["outstanding"],
                local_text(job["oldest_queued_at"]),
                round(job["oldest_queued_age_seconds"])
                if job["oldest_queued_age_seconds"] is not None
                else None,
                local_text(job["last_succeeded"]["finished"])
                if job["last_succeeded"]
                else None,
                local_text(job["last_failed"]["finished"])
                if job["last_failed"]
                else None,
                job["blocked"]["reason"] if job["blocked"] else None,
            )
            for job in status["jobs"]
        ),
    )
    running = (
        _table(
            ("Job", "Run", "Attempt", "Started"),
            (
                (
                    run["job_id"],
                    run["run_id"],
                    run["attempts"],
                    local_text(run["started"]),
                )
                for run in status["running"]
            ),
        )
        if status["running"]
        else "<p>No active attempts recorded.</p>"
    )
    runs = (
        _table(
            ("Occurrence", "UTC", "Job", "Outcome", "Attempt", "Reason"),
            (
                (
                    local(run["scheduled_time"]),
                    run["scheduled_time"].isoformat()
                    if run["scheduled_time"]
                    else None,
                    run["job_id"],
                    run["outcome"],
                    run["attempts"],
                    run["reason"],
                )
                for run in history["runs"]
            ),
        )
        if history["runs"]
        else "<p>No runs match this filter.</p>"
    )
    decisions = (
        _table(
            ("Job", "Reason", "Range start", "Range end", "Batches"),
            (
                (
                    row["job_id"],
                    row["reason"],
                    local_text(row["first"]),
                    local_text(row["last"]),
                    row["count"],
                )
                for row in status["decisions"]
            ),
        )
        if status["decisions"]
        else "<p>No decision summaries recorded.</p>"
    )
    options = "".join(
        f"<option {'selected' if value == filters['outcome'] else ''}>{value}</option>"
        for value in OUTCOMES
    )
    next_link = (
        f'<a href="?{escape(urlencode({**filters, "cursor": history["next_cursor"]}))}">Older runs</a>'
        if history["next_cursor"]
        else ""
    )
    csv_link = escape(urlencode({**filters, "format": "csv"}))
    refresh = escape(urlencode(filters))
    return f'''<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{_cell(status["app_id"])} · LaptopScheduler</title>
<style>
html {{ color-scheme: light dark; font: 16px system-ui; }}
body {{ padding: clamp(1rem, 4vw, 3rem); max-width: 90rem; margin: auto; }}
header, nav, form {{ display: flex; align-items: baseline; gap: 1rem; flex-wrap: wrap; }}
header {{ justify-content: space-between; border-bottom: 1px solid GrayText; }}
section {{ margin: 2rem 0; }}
table {{ border-collapse: collapse; width: 100%; text-align: left; font-size: .92rem; }}
th, td {{ padding: .65rem .75rem; border-bottom: 1px solid GrayText; white-space: nowrap; }}
.scroll {{ overflow-x: auto; }}
input, select, button {{ font: inherit; padding: .3rem; }}
nav {{ margin: .8rem 0; }}
</style><main><header><h1>{_cell(status["app_id"])}</h1><a href="?{refresh}">Refresh</a></header>
<p><strong>Worker</strong> {_cell(worker_text)} · Last heartbeat {_cell(worker_at)}</p>
<section><h2>Jobs</h2>{jobs}</section>
<section><h2>Active attempts</h2>{running}</section>
<section><h2>Run history</h2><form method="get">
<label>Job <input name="job" value="{_cell(filters["job"])}"></label>
<label>Outcome <select name="outcome"><option value="">All</option>{options}</select></label>
<label>Display timezone <input name="zone" value="{_cell(zone.key)}" required></label>
<button>Apply filters</button></form>
<nav aria-label="Run history pages">{next_link}<a href="?{csv_link}">Download first page as CSV</a></nav>{runs}</section>
<section><h2>Decision summaries</h2>{decisions}</section></main></html>'''


def serve(path, app_id, port=0):
    with read_ledger(path, app_id):
        pass
    route = "/" + secrets.token_urlsafe(24)

    class Handler(BaseHTTPRequestHandler):
        timeout = 3

        def log_message(self, *args):
            pass

        def do_GET(self):
            if self.headers.get_all("Host") != [address]:
                self.send_error(404)
                return
            try:
                url = urlsplit(self.path)
                if url.scheme or url.netloc or url.path != route:
                    self.send_error(404)
                    return
                query = parse_qs(url.query, max_num_fields=8)
                job = query.get("job", [""])[0]
                outcome = query.get("outcome", [""])[0]
                if len(job) > 200 or outcome and outcome not in OUTCOMES:
                    raise ValueError("Invalid filter")
                with read_ledger(path, app_id) as (db, version, saved):
                    status = ledger_status(db, version, saved)
                    zone = ZoneInfo(query.get("zone", [status["timezone"]])[0])
                    page = history_page(
                        db,
                        limit=50,
                        job_id=job or None,
                        outcome=outcome or None,
                        cursor=query.get("cursor", [None])[0],
                        events=0,
                    )
                if query.get("format") == ["csv"]:
                    output = io.StringIO()
                    writer = csv.writer(output)
                    writer.writerow(
                        ("run_id", "job_id", "scheduled_time", "outcome", "reason")
                    )
                    for run in page["runs"]:
                        writer.writerow(
                            (
                                run["run_id"],
                                safe_csv_text(run["job_id"]),
                                run["scheduled_time"],
                                run["outcome"],
                                safe_csv_text(run["reason"]),
                            )
                        )
                    kind, body = "text/csv", output.getvalue()
                else:
                    kind, body = (
                        "text/html",
                        _page(
                            status,
                            page,
                            {"job": job, "outcome": outcome, "zone": zone.key},
                            zone,
                        ),
                    )
            except (ValueError, KeyError):
                self.send_error(400, "Invalid filter, timezone, or cursor")
                return
            except (OSError, sqlite3.Error):
                self.send_error(503, "Ledger unavailable")
                return
            encoded = body.encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", kind + "; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.send_header("X-Content-Type-Options", "nosniff")
            self.send_header(
                "Content-Security-Policy",
                "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'",
            )
            if kind == "text/csv":
                self.send_header(
                    "Content-Disposition", 'attachment; filename="runs.csv"'
                )
            self.end_headers()
            self.wfile.write(encoded)

    with HTTPServer(("127.0.0.1", port), Handler) as server:
        address = f"127.0.0.1:{server.server_port}"
        print(f"http://{address}{route}", flush=True)
        server.serve_forever()
