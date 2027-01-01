"""Offline lifecycle notification regression tests."""

from unittest.mock import Mock

import pytest

from notifications import lifecycle as n

from notifications import dispatcher

from notifications.events import EventType


@pytest.fixture
def emitter(monkeypatch):

    mock = Mock(return_value="SENT")

    monkeypatch.setattr(
        n,
        "emit_lifecycle_event",
        mock,
    )

    return mock


def test_development_interlock(monkeypatch):

    monkeypatch.setattr(
        n,
        "LIVE_LIFECYCLE_READY",
        False,
    )

    factory = Mock()

    monkeypatch.setattr(
        n,
        "NotificationLedger",
        factory,
    )

    result = n.emit_lifecycle_event(
        EventType.PIPELINE_STARTED,
        authorized=True,
    )

    assert result == "DISABLED"

    factory.assert_not_called()


def test_pipeline_started(emitter):

    assert n.notify_pipeline_started(authorized=True) == "SENT"

    emitter.assert_called_once_with(
        EventType.PIPELINE_STARTED,
        authorized=True,
    )


@pytest.mark.parametrize(
    "stage",
    sorted(n.PIPELINE_STAGES),
)
def test_stage_started(emitter, stage):

    assert (
        n.notify_stage_started(
            stage,
            authorized=True,
        )
        == "SENT"
    )

    emitter.assert_called_once_with(
        EventType.STAGE_STARTED,
        stage=stage,
        authorized=True,
    )


@pytest.mark.parametrize(
    "stage,status",
    [
        ("extraction", "COMPLETED"),
        ("supabase_ingestion", "COMPLETED"),
        ("databricks_handoff", "PREPARED"),
        ("databricks_submission", "SUBMITTED"),
        ("databricks_monitoring", "COMPLETED"),
    ],
)
def test_stage_completed(
    emitter,
    stage,
    status,
):

    result = n.notify_stage_result(
        stage,
        {
            "stage": stage,
            "status": status,
            "execution_successful": True,
        },
        authorized=True,
    )

    assert result == "SENT"

    emitter.assert_called_once_with(
        EventType.STAGE_COMPLETED,
        stage=stage,
        authorized=True,
    )


def test_failed_monitoring(emitter):

    result = n.notify_stage_result(
        "databricks_monitoring",
        {
            "stage": "databricks_monitoring",
            "status": "FAILED",
            "execution_successful": False,
        },
        authorized=True,
    )

    assert result == "SENT"

    emitter.assert_called_once_with(
        EventType.STAGE_FAILED,
        stage="databricks_monitoring",
        reason_code="execution_failed",
        authorized=True,
    )


def test_unconfirmed_monitoring(emitter):

    result = n.notify_stage_result(
        "databricks_monitoring",
        {
            "stage": "databricks_monitoring",
            "status": "COMPLETED",
            "execution_successful": False,
        },
    )

    assert result == "UNCONFIRMED"

    emitter.assert_not_called()


@pytest.mark.parametrize(
    "stage",
    sorted(n.PIPELINE_STAGES),
)
def test_reused_stage(emitter, stage):

    result = n.notify_stage_result(
        stage,
        {
            "stage": stage,
            "status": "REUSED",
        },
    )

    assert result == "REUSED"

    emitter.assert_not_called()


@pytest.mark.parametrize(
    "value",
    [None, True, 123, "", [], {}],
)
def test_invalid_stage_evidence(
    emitter,
    value,
):

    assert (
        n.notify_stage_result(
            "extraction",
            value,
        )
        == "INVALID_EVIDENCE"
    )

    emitter.assert_not_called()


@pytest.mark.parametrize(
    "failure_code,event_type,reason",
    [
        (
            "EXECUTION_INTERRUPTED",
            EventType.PIPELINE_INTERRUPTED,
            "execution_interrupted",
        ),
        (
            "EXECUTION_UNCERTAIN",
            EventType.EXECUTION_UNCERTAIN,
            "execution_uncertain",
        ),
    ],
)
def test_stage_exception(
    emitter,
    failure_code,
    event_type,
    reason,
):

    result = n.notify_stage_exception(
        "databricks_submission",
        failure_code,
        authorized=True,
    )

    assert result == "SENT"

    emitter.assert_called_once_with(
        event_type,
        stage="databricks_submission",
        reason_code=reason,
        authorized=True,
    )


@pytest.mark.parametrize(
    "status,successful,expected",
    [
        (
            "COMPLETED",
            True,
            EventType.PIPELINE_COMPLETED,
        ),
        (
            "FAILED",
            False,
            EventType.PIPELINE_FAILED,
        ),
        (
            "UNCERTAIN",
            False,
            EventType.EXECUTION_UNCERTAIN,
        ),
    ],
)
def test_final_report(
    emitter,
    status,
    successful,
    expected,
):

    result = n.notify_final_report(
        {
            "report_type": "end_to_end_pipeline_execution",
            "execution_mode": "end_to_end",
            "status": status,
            "execution_successful": successful,
        },
        authorized=True,
    )

    assert result == "SENT"

    assert emitter.call_count == 1

    assert emitter.call_args.args[0] is expected


@pytest.mark.parametrize(
    "status",
    ["DRY_RUN", "REUSED"],
)
def test_non_live_report(emitter, status):

    result = n.notify_final_report(
        {
            "report_type": "end_to_end_pipeline_execution",
            "status": status,
        }
    )

    assert result == status

    emitter.assert_not_called()


@pytest.mark.parametrize(
    "mode",
    [
        "extraction_only",
        "extraction_and_ingestion",
    ],
)
def test_partial_execution(emitter, mode):

    result = n.notify_final_report(
        {
            "report_type": "end_to_end_pipeline_execution",
            "execution_mode": mode,
            "status": "COMPLETED",
            "execution_successful": True,
        }
    )

    assert result == "PARTIAL_EXECUTION_COMPLETED"

    emitter.assert_not_called()


def test_notification_failure_isolation():

    def fail():

        raise RuntimeError("Synthetic notification failure.")

    assert n.safe_notify(fail) == "NOTIFICATION_ERROR"


def test_safe_notify_returns_result():

    assert n.safe_notify(lambda: "SENT") == "SENT"


def test_explicit_authorization(monkeypatch):

    monkeypatch.setattr(
        n,
        "LIVE_LIFECYCLE_READY",
        True,
    )

    monkeypatch.setattr(
        dispatcher,
        "LIVE_DELIVERY_READY",
        True,
    )

    monkeypatch.setenv(
        dispatcher.AUTHORIZATION_ENV,
        "true",
    )

    factory = Mock()

    monkeypatch.setattr(
        n,
        "NotificationLedger",
        factory,
    )

    assert (
        n.emit_lifecycle_event(
            EventType.PIPELINE_STARTED,
            authorized=False,
        )
        == "DISABLED"
    )

    factory.assert_not_called()
