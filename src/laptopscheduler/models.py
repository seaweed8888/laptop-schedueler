from dataclasses import dataclass
from datetime import datetime
from typing import Literal

Outcome = Literal["pending", "running", "succeeded", "failed", "expired", "skipped"]


@dataclass(frozen=True)
class EventSnapshot:
    time: datetime | None
    kind: str
    attempt: int
    error: str | None
    reason: str | None = None


@dataclass(frozen=True)
class RunSnapshot:
    run_id: str
    job_id: str
    scheduled_time: datetime | None
    manual: bool
    outcome: Outcome
    attempts: int
    created_at: datetime | None
    started_at: datetime | None
    finished_at: datetime | None
    next_attempt_at: datetime | None
    expires_at: datetime | None
    error: str | None
    events: tuple[EventSnapshot, ...]
    invalid_timestamps: tuple[tuple[str, str], ...] = ()
    reason: str | None = None
    origin: str | None = None
    source_run_id: str | None = None


@dataclass(frozen=True)
class RunContext:
    app_id: str
    job_id: str
    run_id: str
    scheduled_time: datetime
    attempt: int
    manual: bool
    started_at: datetime
    expires_at: datetime | None
    origin: str
    source_run_id: str | None = None


@dataclass(frozen=True)
class ShutdownStatus:
    state: str
    claims_stopped: bool
    callback_active: bool
    ownership_held: bool


@dataclass(frozen=True)
class SchedulerEvent:
    time: datetime
    app_id: str
    reason: str
    severity: str
    job_id: str | None = None
    run_id: str | None = None
    attempt: int | None = None
    category: str = "lifecycle"


@dataclass(frozen=True)
class JobSnapshot:
    id: str
    trigger: str
    timezone: str
    catch_up: str
    paused: bool
    enabled: bool
    priority: int
    interval_anchor: datetime | None
    next_scheduled_time: datetime | None
    reconciliation_target: datetime | None
    outstanding: int


@dataclass(frozen=True)
class StartupStatus:
    registered: bool
    task_name: str
    owned: bool = False
    python: str | None = None
    arguments: str | None = None
    working_directory: str | None = None
    state: str | None = None
    last_task_result: int | None = None
    target_resolves: bool | None = None
    principal: str | None = None
    principal_sid: str | None = None
    enabled: bool | None = None
    logon_trigger_enabled: bool | None = None
    configuration_matches: bool | None = None
    reason: str | None = None
    worker_handshake: dict | None = None
