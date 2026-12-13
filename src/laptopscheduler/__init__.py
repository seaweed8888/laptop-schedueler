"""Durable scheduled jobs for Windows laptops."""

from .config import load_config, reload_config
from .models import (
    EventSnapshot,
    JobSnapshot,
    RunContext,
    RunSnapshot,
    SchedulerEvent,
    ShutdownStatus,
    StartupStatus,
)
from .preview import preview_schedule
from .scheduler import LaptopScheduler, PermanentFailure, RetryAfter

__all__ = [
    "LaptopScheduler",
    "EventSnapshot",
    "JobSnapshot",
    "RunContext",
    "RunSnapshot",
    "SchedulerEvent",
    "ShutdownStatus",
    "StartupStatus",
    "PermanentFailure",
    "RetryAfter",
    "load_config",
    "reload_config",
    "preview_schedule",
]
__version__ = "1.1.0"
