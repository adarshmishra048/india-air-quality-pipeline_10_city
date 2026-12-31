"""Failure-isolated pipeline lifecycle notifications."""

from notifications import dispatcher

from notifications.delivery import deliver_event

from notifications.events import (
    EventType,
    create_event,
)

from notifications.ledger import (
    NotificationLedger,
)

from notifications.preferences import (
    NotificationPreferenceStore,
)

LIVE_LIFECYCLE_READY = False


PIPELINE_STAGES = frozenset(
    {
        "extraction",
        "supabase_ingestion",
        "databricks_handoff",
        "databricks_submission",
        "databricks_monitoring",
    }
)


def emit_lifecycle_event(
    event_type,
    *,
    stage="pipeline",
    reason_code=None,
    authorized=False,
):
    """Emit one lifecycle notification without exposing errors."""

    if LIVE_LIFECYCLE_READY is not True:
        return "DISABLED"

    if not dispatcher.notifications_authorized(authorized=authorized):
        return "DISABLED"

    try:

        event = create_event(
            event_type,
            stage=stage,
            reason_code=reason_code,
        )

        ledger = NotificationLedger()

        preferences = NotificationPreferenceStore()

        result = deliver_event(
            event,
            ledger=ledger,
            preferences=preferences,
            authorized=authorized,
        )

        return result.status

    except Exception:

        # Notification failures must not replace
        # pipeline execution outcomes.

        return "NOTIFICATION_ERROR"


def notify_pipeline_started(
    *,
    authorized=False,
):

    return emit_lifecycle_event(
        EventType.PIPELINE_STARTED,
        authorized=authorized,
    )


def notify_stage_started(
    stage,
    *,
    authorized=False,
):

    if stage not in PIPELINE_STAGES:
        return "INVALID_STAGE"

    return emit_lifecycle_event(
        EventType.STAGE_STARTED,
        stage=stage,
        authorized=authorized,
    )


def notify_stage_result(
    stage,
    result,
    *,
    authorized=False,
):
    """Classify returned stage evidence conservatively."""

    if stage not in PIPELINE_STAGES:
        return "INVALID_STAGE"

    if type(result) is not dict:
        return "INVALID_EVIDENCE"

    if result.get("stage") != stage:
        return "INVALID_EVIDENCE"

    status = result.get("status")

    if type(status) is not str:
        return "INVALID_EVIDENCE"

    if status == "FAILED":

        return emit_lifecycle_event(
            EventType.STAGE_FAILED,
            stage=stage,
            reason_code="execution_failed",
            authorized=authorized,
        )

    if status == "UNCERTAIN":

        return emit_lifecycle_event(
            EventType.EXECUTION_UNCERTAIN,
            stage=stage,
            reason_code="execution_uncertain",
            authorized=authorized,
        )

    # Reused evidence does not represent fresh execution.
    if status == "REUSED":
        return "REUSED"

    if stage == "databricks_monitoring":

        if status != "COMPLETED" or result.get("execution_successful") is not True:
            return "UNCONFIRMED"

    elif status not in {
        "COMPLETED",
        "PREPARED",
        "SUBMITTED",
    }:

        return "UNCONFIRMED"

    return emit_lifecycle_event(
        EventType.STAGE_COMPLETED,
        stage=stage,
        authorized=authorized,
    )


def notify_stage_exception(
    stage,
    failure_code,
    *,
    authorized=False,
):

    if stage not in PIPELINE_STAGES:
        return "INVALID_STAGE"

    if failure_code == "EXECUTION_INTERRUPTED":

        return emit_lifecycle_event(
            EventType.PIPELINE_INTERRUPTED,
            stage=stage,
            reason_code="execution_interrupted",
            authorized=authorized,
        )

    if failure_code == "EXECUTION_UNCERTAIN":

        return emit_lifecycle_event(
            EventType.EXECUTION_UNCERTAIN,
            stage=stage,
            reason_code="execution_uncertain",
            authorized=authorized,
        )

    return "UNCONFIRMED"


def notify_final_report(
    report,
    *,
    authorized=False,
):
    """Classify the persisted final execution report."""

    if type(report) is not dict:
        return "INVALID_REPORT"

    if report.get("report_type") != "end_to_end_pipeline_execution":
        return "INVALID_REPORT"

    status = report.get("status")

    if status == "DRY_RUN":
        return "DRY_RUN"

    if status == "REUSED":
        return "REUSED"

    if status == "COMPLETED":

        if report.get("execution_successful") is not True:
            return "INVALID_REPORT"

        # Do not describe extraction-only or ingestion-only
        # execution as a complete end-to-end pipeline.

        if report.get("execution_mode") != "end_to_end":
            return "PARTIAL_EXECUTION_COMPLETED"

        return emit_lifecycle_event(
            EventType.PIPELINE_COMPLETED,
            authorized=authorized,
        )

    if status == "FAILED":

        if report.get("execution_successful") is not False:
            return "INVALID_REPORT"

        return emit_lifecycle_event(
            EventType.PIPELINE_FAILED,
            reason_code="execution_failed",
            authorized=authorized,
        )

    if status == "UNCERTAIN":

        if report.get("execution_successful") is not False:
            return "INVALID_REPORT"

        return emit_lifecycle_event(
            EventType.EXECUTION_UNCERTAIN,
            reason_code="execution_uncertain",
            authorized=authorized,
        )

    return "INVALID_REPORT"


def safe_notify(operation, *args, **kwargs):
    """Isolate notification errors from pipeline operations."""

    try:

        return operation(*args, **kwargs)

    except Exception:

        return "NOTIFICATION_ERROR"
