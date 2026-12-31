"""Deterministic schedule planning without external execution."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import StrEnum
from zoneinfo import ZoneInfo

SCHEMA_VERSION = 1

LIVE_SCHEDULER_READY = False

IST = ZoneInfo("Asia/Kolkata")

DAILY_PIPELINE_HOUR_IST = 6
DAILY_PIPELINE_MINUTE_IST = 0

DAILY_REPORT_HOUR_IST = 9
DAILY_REPORT_MINUTE_IST = 0

DAILY_EXECUTION_WINDOW_SECONDS = 900

RESOURCE_INTERVAL_SECONDS = 3600
RESOURCE_WINDOW_SECONDS = 300

HEARTBEAT_INTERVAL_SECONDS = 300
HEARTBEAT_WINDOW_SECONDS = 60

TELEGRAM_INTERVAL_SECONDS = 60
TELEGRAM_WINDOW_SECONDS = 60


class SchedulerError(RuntimeError):
    """Invalid scheduler configuration or operation."""


class ScheduledOperation(StrEnum):

    DAILY_PIPELINE = "daily_pipeline"
    DAILY_REPORT = "daily_report"
    RESOURCE_MONITORING = "resource_monitoring"
    SCHEDULER_HEARTBEAT = "scheduler_heartbeat"
    TELEGRAM_POLLING = "telegram_polling"


@dataclass(frozen=True, slots=True)
class ScheduledTask:

    operation: ScheduledOperation
    slot_id: str
    scheduled_at_utc: str
    expires_at_utc: str
    measurement_date: str | None
    due: bool
    status: str
    requires_unpaused_pipeline: bool


def require(condition, message):

    if not condition:
        raise SchedulerError(message)


def utc_now():

    return datetime.now(timezone.utc)


def validate_now(now):

    require(
        type(now) is datetime
        and now.tzinfo is not None
        and now.utcoffset() == timedelta(0),
        "Scheduler requires a UTC datetime.",
    )

    return now


def validate_window(interval, window):

    require(
        type(interval) is int and interval > 0,
        "Invalid scheduling interval.",
    )

    require(
        type(window) is int and 0 < window <= interval,
        "Invalid scheduling window.",
    )


def completed_measurement_date(now):

    validate_now(now)

    return (now.date() - timedelta(days=1)).isoformat()


def build_task(
    *,
    operation,
    scheduled_at,
    window_seconds,
    now,
    measurement_date=None,
    pipeline_paused=False,
):

    require(
        type(operation) is ScheduledOperation,
        "Invalid scheduled operation.",
    )

    validate_now(now)
    validate_now(scheduled_at)

    require(
        type(window_seconds) is int and window_seconds > 0,
        "Invalid execution window.",
    )

    require(
        type(pipeline_paused) is bool,
        "Invalid pipeline pause state.",
    )

    expires_at = scheduled_at + timedelta(
        seconds=window_seconds,
    )

    requires_unpaused = operation is ScheduledOperation.DAILY_PIPELINE

    if now < scheduled_at:

        status = "NOT_DUE"

    elif now >= expires_at:

        status = "WINDOW_EXPIRED"

    elif requires_unpaused and pipeline_paused:

        status = "PIPELINE_PAUSED"

    else:

        status = "DUE"

    slot_id = f"{operation.value}:" f"{scheduled_at.strftime('%Y%m%dT%H%M%SZ')}"

    return ScheduledTask(
        operation=operation,
        slot_id=slot_id,
        scheduled_at_utc=scheduled_at.isoformat(),
        expires_at_utc=expires_at.isoformat(),
        measurement_date=measurement_date,
        due=status == "DUE",
        status=status,
        requires_unpaused_pipeline=requires_unpaused,
    )


def plan_daily_task(
    *,
    operation,
    hour,
    minute,
    now,
    pipeline_paused,
):

    require(
        operation
        in (
            ScheduledOperation.DAILY_PIPELINE,
            ScheduledOperation.DAILY_REPORT,
        ),
        "Invalid daily operation.",
    )

    require(
        type(hour) is int and 0 <= hour <= 23,
        "Invalid daily scheduling hour.",
    )

    require(
        type(minute) is int and 0 <= minute <= 59,
        "Invalid daily scheduling minute.",
    )

    validate_now(now)

    local_now = now.astimezone(IST)

    scheduled_local = local_now.replace(
        hour=hour,
        minute=minute,
        second=0,
        microsecond=0,
    )

    scheduled_utc = scheduled_local.astimezone(
        timezone.utc,
    )

    return build_task(
        operation=operation,
        scheduled_at=scheduled_utc,
        window_seconds=DAILY_EXECUTION_WINDOW_SECONDS,
        now=now,
        measurement_date=completed_measurement_date(
            scheduled_utc,
        ),
        pipeline_paused=pipeline_paused,
    )


def plan_periodic_task(
    *,
    operation,
    interval_seconds,
    window_seconds,
    now,
    pipeline_paused,
):

    require(
        operation
        in (
            ScheduledOperation.RESOURCE_MONITORING,
            ScheduledOperation.SCHEDULER_HEARTBEAT,
            ScheduledOperation.TELEGRAM_POLLING,
        ),
        "Invalid periodic operation.",
    )

    validate_now(now)

    validate_window(
        interval_seconds,
        window_seconds,
    )

    epoch = datetime(
        1970,
        1,
        1,
        tzinfo=timezone.utc,
    )

    elapsed = now - epoch

    require(
        elapsed >= timedelta(0),
        "Unsupported scheduling timestamp.",
    )

    elapsed_seconds = elapsed.days * 86400 + elapsed.seconds

    slot_seconds = (elapsed_seconds // interval_seconds) * interval_seconds

    scheduled_at = epoch + timedelta(
        seconds=slot_seconds,
    )

    return build_task(
        operation=operation,
        scheduled_at=scheduled_at,
        window_seconds=window_seconds,
        now=now,
        pipeline_paused=pipeline_paused,
    )


def build_schedule(
    *,
    now=None,
    pipeline_paused=True,
):

    now = utc_now() if now is None else now

    validate_now(now)

    require(
        type(pipeline_paused) is bool,
        "Invalid pipeline pause state.",
    )

    tasks = (
        plan_daily_task(
            operation=ScheduledOperation.DAILY_PIPELINE,
            hour=DAILY_PIPELINE_HOUR_IST,
            minute=DAILY_PIPELINE_MINUTE_IST,
            now=now,
            pipeline_paused=pipeline_paused,
        ),
        plan_daily_task(
            operation=ScheduledOperation.DAILY_REPORT,
            hour=DAILY_REPORT_HOUR_IST,
            minute=DAILY_REPORT_MINUTE_IST,
            now=now,
            pipeline_paused=pipeline_paused,
        ),
        plan_periodic_task(
            operation=ScheduledOperation.RESOURCE_MONITORING,
            interval_seconds=RESOURCE_INTERVAL_SECONDS,
            window_seconds=RESOURCE_WINDOW_SECONDS,
            now=now,
            pipeline_paused=pipeline_paused,
        ),
        plan_periodic_task(
            operation=ScheduledOperation.SCHEDULER_HEARTBEAT,
            interval_seconds=HEARTBEAT_INTERVAL_SECONDS,
            window_seconds=HEARTBEAT_WINDOW_SECONDS,
            now=now,
            pipeline_paused=pipeline_paused,
        ),
        plan_periodic_task(
            operation=ScheduledOperation.TELEGRAM_POLLING,
            interval_seconds=TELEGRAM_INTERVAL_SECONDS,
            window_seconds=TELEGRAM_WINDOW_SECONDS,
            now=now,
            pipeline_paused=pipeline_paused,
        ),
    )

    require(
        len({task.slot_id for task in tasks}) == len(tasks),
        "Duplicate scheduled task identities.",
    )

    due_tasks = tuple(task for task in tasks if task.due)

    return {
        "schema_version": SCHEMA_VERSION,
        "status": "PLANNED",
        "evaluated_at_utc": now.isoformat(),
        "evaluated_at_ist": now.astimezone(
            IST,
        ).isoformat(),
        "pipeline_paused": pipeline_paused,
        "task_count": len(tasks),
        "due_task_count": len(due_tasks),
        "tasks": tasks,
        "due_tasks": due_tasks,
        "live_scheduler_ready": LIVE_SCHEDULER_READY,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resend_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_catchup_enabled": False,
        "cloud_requests": 0,
    }
