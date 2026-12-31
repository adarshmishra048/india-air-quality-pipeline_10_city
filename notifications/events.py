"""Validated lifecycle events for pipeline notifications."""

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum
from uuid import uuid4
import re


class NotificationEventError(ValueError):
    """Raised when notification event validation fails."""


class EventType(StrEnum):
    PIPELINE_STARTED = "pipeline_started"
    PIPELINE_COMPLETED = "pipeline_completed"
    PIPELINE_FAILED = "pipeline_failed"
    PIPELINE_STOPPED = "pipeline_stopped"
    PIPELINE_PAUSED = "pipeline_paused"
    PIPELINE_RESUMED = "pipeline_resumed"
    PIPELINE_INTERRUPTED = "pipeline_interrupted"

    STAGE_STARTED = "stage_started"
    STAGE_COMPLETED = "stage_completed"
    STAGE_FAILED = "stage_failed"

    EXECUTION_UNCERTAIN = "execution_uncertain"
    EXECUTION_BLOCKED = "execution_blocked"
    DUPLICATE_PREVENTED = "duplicate_prevented"

    BUDGET_WARNING = "budget_warning"
    BUDGET_EXHAUSTED = "budget_exhausted"

    HEARTBEAT_MISSING = "heartbeat_missing"
    HEARTBEAT_RECOVERED = "heartbeat_recovered"

    SCHEDULE_MISSED = "schedule_missed"

    SERVICE_UNAVAILABLE = "service_unavailable"
    SERVICE_RECOVERED = "service_recovered"


EVENT_TITLES = {
    EventType.PIPELINE_STARTED: "🟢 PIPELINE STARTED",
    EventType.PIPELINE_COMPLETED: "✅ PIPELINE COMPLETED",
    EventType.PIPELINE_FAILED: "🔴 PIPELINE FAILED",
    EventType.PIPELINE_STOPPED: "🛑 PIPELINE STOPPED",
    EventType.PIPELINE_PAUSED: "⏸️ PIPELINE PAUSED",
    EventType.PIPELINE_RESUMED: "▶️ PIPELINE RESUMED",
    EventType.PIPELINE_INTERRUPTED: "⚠️ PIPELINE INTERRUPTED",
    EventType.STAGE_STARTED: "🔵 STAGE STARTED",
    EventType.STAGE_COMPLETED: "✅ STAGE COMPLETED",
    EventType.STAGE_FAILED: "🔴 STAGE FAILED",
    EventType.EXECUTION_UNCERTAIN: "⚠️ EXECUTION UNCERTAIN",
    EventType.EXECUTION_BLOCKED: "🚫 EXECUTION BLOCKED",
    EventType.DUPLICATE_PREVENTED: "🛡️ DUPLICATE PREVENTED",
    EventType.BUDGET_WARNING: "💰 BUDGET WARNING",
    EventType.BUDGET_EXHAUSTED: "🚫 BUDGET EXHAUSTED",
    EventType.HEARTBEAT_MISSING: "🔴 HOST UNAVAILABLE",
    EventType.HEARTBEAT_RECOVERED: "🟢 HEARTBEAT RECOVERED",
    EventType.SCHEDULE_MISSED: "⚠️ SCHEDULE MISSED",
    EventType.SERVICE_UNAVAILABLE: "🔴 SERVICE UNAVAILABLE",
    EventType.SERVICE_RECOVERED: "🟢 SERVICE RECOVERED",
}


ALLOWED_STAGES = frozenset(
    {
        "pipeline",
        "extraction",
        "metadata_refresh",
        "supabase_ingestion",
        "databricks_handoff",
        "databricks_submission",
        "databricks_monitoring",
        "bronze_processing",
        "silver_processing",
        "gold_processing",
        "resource_monitoring",
        "scheduler",
        "heartbeat",
        "telegram",
    }
)


REASON_MESSAGES = {
    "manual_stop": "Manual stop requested.",
    "manual_pause": "Manual pause requested.",
    "manual_resume": "Manual resume requested.",
    "execution_failed": "Execution failed. Review local evidence.",
    "execution_interrupted": "Execution was interrupted.",
    "execution_uncertain": "Execution outcome requires manual review.",
    "unresolved_execution": "An unresolved execution blocks new work.",
    "budget_threshold": "Configured budget threshold reached.",
    "budget_exhausted": "Configured operation budget exhausted.",
    "duplicate_execution": "Duplicate execution prevented.",
    "heartbeat_timeout": "Expected heartbeat was not received.",
    "heartbeat_restored": "Heartbeat communication restored.",
    "schedule_missed": "Expected scheduled execution was not observed.",
    "service_unavailable": "Provider connectivity is unavailable.",
    "service_recovered": "Provider connectivity restored.",
    "authorization_required": "Explicit authorization is required.",
    "validation_failed": "Safety validation failed.",
}


CRITICAL_EVENTS = frozenset(
    {
        EventType.PIPELINE_FAILED,
        EventType.PIPELINE_INTERRUPTED,
        EventType.STAGE_FAILED,
        EventType.EXECUTION_UNCERTAIN,
        EventType.EXECUTION_BLOCKED,
        EventType.BUDGET_EXHAUSTED,
        EventType.HEARTBEAT_MISSING,
        EventType.SCHEDULE_MISSED,
        EventType.SERVICE_UNAVAILABLE,
    }
)


def require(condition, message):
    if not condition:
        raise NotificationEventError(message)


@dataclass(frozen=True, slots=True)
class NotificationEvent:
    """Immutable, validated notification event."""

    event_id: str
    event_type: EventType
    occurred_at_utc: str
    stage: str
    reason_code: str | None = None

    def __post_init__(self):
        require(
            type(self.event_id) is str
            and re.fullmatch(r"[0-9a-f]{32}", self.event_id) is not None,
            "Invalid notification event ID.",
        )

        require(
            type(self.event_type) is EventType,
            "Invalid notification event type.",
        )

        require(
            type(self.stage) is str and self.stage in ALLOWED_STAGES,
            "Invalid notification stage.",
        )

        require(
            self.reason_code is None
            or (type(self.reason_code) is str and self.reason_code in REASON_MESSAGES),
            "Invalid notification reason code.",
        )

        require(
            type(self.occurred_at_utc) is str,
            "Invalid notification timestamp.",
        )

        try:
            timestamp = datetime.fromisoformat(self.occurred_at_utc)
        except ValueError:
            raise NotificationEventError("Invalid notification timestamp.") from None

        require(
            timestamp.tzinfo is not None
            and timestamp.utcoffset() == timezone.utc.utcoffset(None),
            "Notification timestamp must be UTC.",
        )

        require(
            timestamp <= datetime.now(timezone.utc),
            "Notification timestamp is in the future.",
        )

    @property
    def critical(self):
        return self.event_type in CRITICAL_EVENTS


def create_event(
    event_type,
    *,
    stage="pipeline",
    reason_code=None,
):
    """Create an event without performing external operations."""

    return NotificationEvent(
        event_id=uuid4().hex,
        event_type=event_type,
        occurred_at_utc=datetime.now(timezone.utc).isoformat(),
        stage=stage,
        reason_code=reason_code,
    )


def format_event(event):
    """Format approved fields only; never include raw exceptions."""

    require(
        type(event) is NotificationEvent,
        "Invalid notification event.",
    )

    lines = [
        "🇮🇳 INDIA AIR QUALITY MONITOR",
        "",
        EVENT_TITLES[event.event_type],
        "",
        f"Stage: {event.stage.replace('_', ' ').title()}",
        f"Timestamp: {event.occurred_at_utc}",
        f"Priority: {'Critical' if event.critical else 'Normal'}",
    ]

    if event.reason_code is not None:
        lines.extend(
            [
                "",
                f"Reason: {REASON_MESSAGES[event.reason_code]}",
            ]
        )

    lines.extend(
        [
            "",
            f"Event ID: {event.event_id}",
        ]
    )

    return "\n".join(lines)
