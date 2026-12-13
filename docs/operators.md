# Operating LaptopScheduler

## Run context

This job processes one UTC hour per occurrence. The report database can enforce `UNIQUE(run_id)` and commit the report and its identifier together. A retry receives the same `run_id` and scheduled hour, with a higher `attempt`. For deliberate same-window replays, use `(job_id, scheduled_time)` as the destination key if you want to replace the existing report.

```python
from datetime import datetime, timezone

from laptopscheduler import LaptopScheduler, RunContext

scheduler = LaptopScheduler("hourly-reports", timezone="UTC")

@scheduler.interval(id="report", hours=1, start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
                    catch_up="all", max_lateness=86_400, with_context=True)
def report(*, run_context: RunContext):
    write_report_if_absent(run_context.run_id, run_context.scheduled_time)

scheduler.run()
```

Implement `write_report_if_absent` in your destination client. Use `first_run="future"` for a prospective first installation. `run_context` is reserved on opted-in callbacks and the ledger never serializes the context. `origin` distinguishes manual, replay, dependency, and known catch-up runs. Older rows identify manual or scheduled origin. Convert UTC timestamps with `astimezone()` for display.

## Queue and eligibility order

1. A scheduled occurrence has a UTC identity and a cursor advances through its schedule. Discovery applies pause, calendar exclusions, and the catch-up window. `skip` ignores downtime at startup and discovers live occurrences up to the lesser of 30 seconds and `max_lateness` late. `latest` selects the newest eligible occurrence. `all` admits a chronological batch during catch-up.
2. Live overlap and queue limits govern admission. `overlap="skip"` records `overlap_busy` if the job has outstanding work. `queue_latest` replaces one unstarted live occurrence, preserving catch-up and retries. `queue` requires `max_pending`. `backfill_limit` defaults to 100 outstanding per job and `backfill_age` defaults to `max_lateness`. Cross-job reconciliation rotates when it exhausts its time, scan, or row budget. Each persisted batch advances the cursor and admits work in one transaction.
3. `run_job()` and `run-now` create independent manual occurrences and bypass scheduled overlap and pause. An optional `max_manual_pending` caps admission. Pausing holds existing scheduled work and suppresses new occurrences during the paused period. Removed jobs retain their queue and pause settings. Restoring a declaration reapplies its catch-up policy to downtime, subject to a prospective reset for changed schedules. Status reports held work past its deadline as effectively stale.
4. Eligibility requires an enabled declaration, no applicable pause, and a due time at or before the current clock. The due time starts at the later of scheduled and discovery time. Expiry is inclusive at the deadline. A later claim records `late_at_claim` without starting an attempt. This deadline can be longer than `skip` discovery grace. An invocation must match the registered signature, prerequisites must be fresh, and execution capacity must be available before claiming.
5. The worker commits an attempt before entering job code. Retries use the captured delay list and take no new slot before due time. `RetryAfter(seconds)` overrides an existing retry delay. `PermanentFailure` ends the invocation. The original attempt limit and expiry still govern retries. `priority_aging_seconds` optionally promotes older eligible work. Run timestamps show when work was scheduled, discovered, eligible, and actually started.

`status` includes per-job summaries of skipped discovery ranges, coalescing, calendar exclusions, replay capacity, and declaration changes. A summary count tracks recorded batches. It can cover a large range of unmaterialized occurrences. `replace_invocation(run_id, args=..., kwargs=...)` is an explicit owner repair for pending work. Changes to timezone or effective schedule apply prospectively to recurrence cursors. Existing UTC run identities, arguments, retry budgets, and expiry remain intact.

## Read and control

```powershell
laptopscheduler --app-id hourly-reports status --json
laptopscheduler --app-id hourly-reports history --job report --outcome failed --limit 30
laptopscheduler --app-id hourly-reports history export --format jsonl --fields job_id scheduled_time outcome reason
laptopscheduler --app-id hourly-reports doctor --module reports.worker --working-directory C:\Reports
laptopscheduler --app-id hourly-reports run-now report --token checklist-001
laptopscheduler --app-id hourly-reports request checklist-001
laptopscheduler --app-id hourly-reports pause report
laptopscheduler --app-id hourly-reports resume report
laptopscheduler --app-id hourly-reports dashboard
```

Use `--database C:\State\ledger.sqlite3` for a custom path. Combining it with `--app-id` requires matching identity. History uses UTC timestamps and an opaque cursor for the next page. Keep filters unchanged while paging. New runs stay outside an existing cursor's initial row range. A run's current outcome or event list can change between pages. `--events` bounds events per run and `--details` enables diagnostic text. Use `events --run-id ID --after-id N` to page a run's event journal. The dashboard opens a tokenized loopback URL with read-only filters, refresh, and a sanitized CSV export. Keep the URL private.

Control requests reside in a bounded SQLite mailbox governed by the ledger file's Windows ACL. The owner applies them at runtime. A received request can survive a stop and be processed when the worker starts again. Retrying an identical token returns the same run IDs and current outcomes, even after restart. Tokens belong to one ledger and remain valid for its lifetime. The read-only `request TOKEN` command checks progress. Add `--details` to see an accepted replay's operator-supplied reason. `cancel JOB RUN_ID` cancels pending work and records a `cancelled` reason. It leaves an active callback alone.

`doctor` checks SQLite access, timezone, the intended Python and module, the task principal and settings, the last native result, and the worker handshake. It resolves the target without importing its application modules. In a read-only check, a stale heartbeat or failed task result sets `worker_reason` and exits 1. `--launch` can start an owned task after a healthy configuration preflight, including after a failed worker run. Witness the subsequent heartbeat to verify activation. For a moved venv, stop the worker, uninstall the owned task with the current ledger, and reinstall from the new venv. For a lost startup token, restore a verified backup. If it is unavailable, verify the registered task and account in Task Scheduler before manually removing that stale task, then register the new ledger. A mismatched token never grants ownership of the old task.

CLI exit codes are 0 for success, 1 for a rejected or unhealthy result, 2 for argument syntax, 3 for a missing file, 4 for SQLite contention, 5 for configuration/storage/native errors, 6 for a request awaiting the owner, and 130 for Ctrl+C.

## Preview, replay, and configuration

```toml
version = 1

[app]
id = "hourly-reports"
timezone = "America/Los_Angeles"
database = "state/ledger.sqlite3"

[jobs.report]
trigger = "cron"
callable = "reports.jobs:report"
with_context = true
catch_up = "all"

[jobs.report.schedule]
minute = 0
day_of_week = "mon-fri"
```

`load_config("scheduler.toml")` uses the same declarations and saved anchors as decorators. Config is trusted local code because callable imports and command jobs execute application code. `reload_config(scheduler, path)` validates the new declaration set and applies it as one ledger transaction. Config-relative database and command working-directory paths resolve against the TOML file. Use `secret_env = { api_key = "REPORT_API_KEY" }` to inject an environment reference as a callback keyword. Its value is resolved at runtime and redacted from callback exception messages. An explicit command `env_keys` list passes selected variables at runtime.

```powershell
laptopscheduler preview --config scheduler.toml --job report --next 5
laptopscheduler preview --config scheduler.toml --job report --from 2026-11-02T07:00:00Z --until 2026-11-02T11:00:00Z
laptopscheduler --database state/ledger.sqlite3 replay report --since 2026-11-02T08:00:00Z --until 2026-11-02T09:00:00Z --reason api-outage --token outage-2026-11-02
laptopscheduler run-due --once --config scheduler.toml --timeout 20
```

Preview uses the same trigger arithmetic and shows UTC, local offset, and fold. It uses a compatible saved cursor and interval anchor when a ledger exists, shows when a job is paused, and reports any `after_success` relationship. It returns a continuation when a scan hits its bound. Replay inspects at most 100 occurrences and skips windows with a recorded scheduled or replay success by default. `--include-success` is an explicit override. If catch-up can still discover a requested window, the owner rejects the request with `replay_discovery_pending`. Let catch-up finish, then use a fresh token if the window still needs replay. Replays get separate invocation IDs, link to existing source runs when available, and measure `max_lateness` from acceptance by the owner. One-shot execution reports deferred, future, and retry counts for jobs eligible under the current declarations and pause state. It waits for active prerequisite probes within its time budget. A synchronous callback already running can exceed that budget.

Schedule exclusions accept `blackouts` as half-open timestamp pairs, `holidays` as ISO dates, and `weekdays_only=True`. `calendar_timezone` defaults to the scheduler timezone. `allowed_hours=("22:00", "06:00")` gates actual starts in a local time window. Both folds of a repeated local minute follow the same windows. Named cron weekdays avoid ambiguity with APScheduler's Monday-as-zero numbering.

## Execution and Windows power

Use `add_command(id=..., trigger=..., argv=[...], working_directory=..., timeout_seconds=...)` for a hard process deadline. The executable is an absolute path or resolves against the working directory. To run a script or package, put its Python `.exe` first in `argv`. The worker launches without a shell, uses a Windows Job Object, and reclaims that group's descendants on timeout, cancellation, or owner exit. Command stdout and stderr are discarded. The ledger records bounded spawn, timeout, cancellation, and exit reasons. Shutdown requests active command cancellation. Child work launched outside the group by separate services needs its own lifecycle management.

`max_workers` is opt-in and defaults to one. `concurrency` caps each job and defaults to one. Jobs with the same `resource_group` execute one at a time. `async_job=True` opts a coroutine function into a managed event loop on its worker. An optional async timeout requests cancellation. Cooperative cancellation and client cleanup are part of the callback contract. An async job that blocks the event loop needs process isolation for a hard deadline. A downstream declaration with `after_success="upstream"` creates one invocation per committed upstream success and uses the parent's scheduled time. The downstream cap can reject a dependency-created run with a `dependency_queue_full` summary.

`requires_ac`, `min_battery_percent`, `idle_seconds`, `requires_network`, and `endpoint_probe` are pre-start gates. A desktop with no battery passes the battery threshold. Unknown required readings defer without an attempt. Idle uses input from the current Windows session. `requires_network` reflects Windows' Internet status. Use a bounded app-supplied `endpoint_probe` for an actual service, and share the same callable to share results. A timed-out Python probe remains in one bounded slot until it returns. `max_deferral` escalates prolonged prerequisite deferral. A mid-run unplug leaves an active callback running. The next claim rechecks power eligibility.

`keep_awake` can override the scheduler default for a job. The worker restores its Windows power request after the attempt. Explicit sleep, lid policy, and OS power policy still apply. An acquisition failure produces `keep_awake_unavailable` unless `allow_awake_failure=True`. Windows logon is the supported startup mode. Boot services, wake timers, and other runtime platforms require separate platform and hardware acceptance.

## Maintenance

```powershell
laptopscheduler --database C:\State\ledger.sqlite3 backup C:\PrivateBackups\before-upgrade.sqlite3
laptopscheduler --database C:\State\ledger.sqlite3 maintenance status
laptopscheduler --database C:\State\ledger.sqlite3 maintenance compact --before 2026-09-01T00:00:00Z
laptopscheduler --database C:\State\ledger.sqlite3 maintenance compact --before 2026-09-01T00:00:00Z --apply
laptopscheduler --database C:\State\ledger.sqlite3 restore C:\PrivateBackups\before-upgrade.sqlite3
```

Use a dedicated local database and store backups in a private directory with the same access restrictions. Copying just the live `.sqlite3` file can omit changes in its WAL. The backup command uses SQLite's online backup, verifies integrity, and requires a new destination. Stop the owner before restore. If the ledger is damaged, move it and its SQLite sidecars together before restoring into the vacant path. Preserve a backup of the current ledger before rolling back. A schema-1 snapshot can be reopened with 1.0.0. Any work committed after that snapshot may need destination-side reconciliation before execution resumes.

Compaction clears old terminal invocation data while retaining run identities, attempts, and outcomes. `payload_retention` and `event_retention` default to 90 days. The worker handles old records in batches. Manual compaction processes at most 500 payloads and prunes at most 500 terminal events per invocation. Pending and recoverable claims retain their snapshots. SQLite reuses freed pages. For physical file shrinkage, use an offline SQLite `VACUUM` with the scheduler stopped and a verified backup. Keep the associated WAL and SHM files with the database until SQLite closes or checkpoints them.

Use the `laptopscheduler` logger with an application-configured rotating file handler for failures even when SQLite cannot write. Logger records carry app, job, run, and reason where available. `event_hook=` receives sanitized `SchedulerEvent` objects on a separate bounded queue. Hook delivery is best-effort. `max_success_age` raises `success_overdue` when the last success grows too old. The read-only `status` alerts include stale heartbeats, overdue runs, prolonged deferrals, and recent queue decisions. `maintenance status` groups outstanding work by age. `error_redactor=` transforms bounded callback exception text before storage. Arguments and backups may contain private inputs even when status and logs suppress them.
