"""Offline tests for pipeline notification events."""

from dataclasses import FrozenInstanceError, replace
from datetime import datetime, timedelta, timezone

import pytest

from notifications.events import (
    ALLOWED_STAGES,
    CRITICAL_EVENTS,
    EVENT_TITLES,
    REASON_MESSAGES,
    EventType,
    NotificationEvent,
    NotificationEventError,
    create_event,
    format_event,
)


@pytest.fixture
def event():
    return create_event(EventType.PIPELINE_STARTED)


# ==================================================
# EVENT TYPE VALIDATION
# ==================================================


def test_event_type_count():
    assert len(EventType) == 20


def test_all_event_types_have_titles():
    assert set(EVENT_TITLES) == set(EventType)


@pytest.mark.parametrize("event_type", list(EventType))
def test_create_every_event_type(event_type):
    event = create_event(event_type)

    assert type(event) is NotificationEvent
    assert event.event_type is event_type
    assert len(event.event_id) == 32
    assert event.stage == "pipeline"
    assert event.reason_code is None


@pytest.mark.parametrize(
    "invalid_type",
    [
        None,
        True,
        False,
        1,
        "",
        "pipeline_started",
        "unknown",
        [],
        {},
    ],
)
def test_invalid_event_type(invalid_type):
    with pytest.raises(NotificationEventError):
        create_event(invalid_type)


# ==================================================
# EVENT ID VALIDATION
# ==================================================


def test_unique_event_ids():
    ids = {create_event(EventType.PIPELINE_STARTED).event_id for _ in range(1000)}

    assert len(ids) == 1000


@pytest.mark.parametrize(
    "invalid_id",
    [
        None,
        True,
        123,
        "",
        "a" * 31,
        "a" * 33,
        "G" * 32,
        "A" * 32,
        " " * 32,
        "a" * 32 + "\n",
    ],
)
def test_invalid_event_id(event, invalid_id):
    with pytest.raises(NotificationEventError):
        replace(event, event_id=invalid_id)


# ==================================================
# STAGE VALIDATION
# ==================================================


@pytest.mark.parametrize("stage", sorted(ALLOWED_STAGES))
def test_allowed_stages(stage):
    event = create_event(
        EventType.STAGE_STARTED,
        stage=stage,
    )

    assert event.stage == stage


@pytest.mark.parametrize(
    "stage",
    [
        None,
        True,
        123,
        "",
        "unknown",
        "Extraction",
        " extraction",
        "extraction\n",
        "password=secret",
        "api_key=secret",
        [],
        {},
    ],
)
def test_invalid_stages(stage):
    with pytest.raises(NotificationEventError):
        create_event(
            EventType.STAGE_STARTED,
            stage=stage,
        )


# ==================================================
# REASON CODE VALIDATION
# ==================================================


@pytest.mark.parametrize(
    "reason_code",
    sorted(REASON_MESSAGES),
)
def test_allowed_reason_codes(reason_code):
    event = create_event(
        EventType.PIPELINE_FAILED,
        reason_code=reason_code,
    )

    message = format_event(event)

    assert event.reason_code == reason_code
    assert REASON_MESSAGES[reason_code] in message


@pytest.mark.parametrize(
    "reason_code",
    [
        True,
        False,
        123,
        "",
        "unknown",
        "execution_failed\n",
        "password=secret",
        "token=secret",
        "Traceback: credentials exposed",
        [],
        {},
    ],
)
def test_invalid_reason_codes(reason_code):
    with pytest.raises(NotificationEventError):
        create_event(
            EventType.PIPELINE_FAILED,
            reason_code=reason_code,
        )


def test_optional_reason():
    event = create_event(EventType.PIPELINE_STARTED)

    assert event.reason_code is None
    assert "Reason:" not in format_event(event)


# ==================================================
# TIMESTAMP VALIDATION
# ==================================================


def test_generated_timestamp_is_utc(event):
    timestamp = datetime.fromisoformat(event.occurred_at_utc)

    assert timestamp.tzinfo is not None
    assert timestamp.utcoffset() == timedelta(0)
    assert timestamp <= datetime.now(timezone.utc)


@pytest.mark.parametrize(
    "timestamp",
    [
        None,
        True,
        123,
        "",
        "invalid",
        "2026-13-01T00:00:00+00:00",
        "2026-02-30T00:00:00+00:00",
        "2026-01-01",
        "2026-01-01T00:00:00",
        "2026-01-01T00:00:00+05:30",
        "2026-01-01T00:00:00-05:00",
        [],
        {},
    ],
)
def test_invalid_timestamps(event, timestamp):
    with pytest.raises(NotificationEventError):
        replace(
            event,
            occurred_at_utc=timestamp,
        )


def test_future_timestamp_rejected(event):
    future = datetime.now(timezone.utc) + timedelta(days=1)

    with pytest.raises(NotificationEventError):
        replace(
            event,
            occurred_at_utc=future.isoformat(),
        )


def test_historical_timestamp_accepted(event):
    past = datetime.now(timezone.utc) - timedelta(days=1)

    updated = replace(
        event,
        occurred_at_utc=past.isoformat(),
    )

    assert updated.occurred_at_utc == past.isoformat()


# ==================================================
# PRIORITY CLASSIFICATION
# ==================================================


@pytest.mark.parametrize("event_type", list(EventType))
def test_priority_classification(event_type):
    event = create_event(event_type)

    assert event.critical is (event_type in CRITICAL_EVENTS)


@pytest.mark.parametrize(
    "event_type",
    [
        EventType.PIPELINE_FAILED,
        EventType.PIPELINE_INTERRUPTED,
        EventType.STAGE_FAILED,
        EventType.EXECUTION_UNCERTAIN,
        EventType.EXECUTION_BLOCKED,
        EventType.BUDGET_EXHAUSTED,
        EventType.HEARTBEAT_MISSING,
        EventType.SCHEDULE_MISSED,
        EventType.SERVICE_UNAVAILABLE,
    ],
)
def test_critical_event_formatting(event_type):
    event = create_event(event_type)

    assert event.critical is True
    assert "Priority: Critical" in format_event(event)


@pytest.mark.parametrize(
    "event_type",
    [
        EventType.PIPELINE_STARTED,
        EventType.PIPELINE_COMPLETED,
        EventType.PIPELINE_STOPPED,
        EventType.PIPELINE_PAUSED,
        EventType.PIPELINE_RESUMED,
    ],
)
def test_normal_event_formatting(event_type):
    event = create_event(event_type)

    assert event.critical is False
    assert "Priority: Normal" in format_event(event)


# ==================================================
# MESSAGE FORMATTING
# ==================================================


@pytest.mark.parametrize("event_type", list(EventType))
def test_format_every_event(event_type):
    event = create_event(event_type)
    message = format_event(event)

    assert isinstance(message, str)
    assert "INDIA AIR QUALITY MONITOR" in message
    assert EVENT_TITLES[event_type] in message
    assert event.event_id in message
    assert event.occurred_at_utc in message

    assert len(message.encode("utf-16-le")) // 2 <= 4096


def test_stage_display_format():
    event = create_event(
        EventType.STAGE_STARTED,
        stage="databricks_submission",
    )

    assert "Stage: Databricks Submission" in format_event(event)


@pytest.mark.parametrize(
    "invalid_event",
    [
        None,
        True,
        123,
        "",
        "pipeline_started",
        [],
        {},
    ],
)
def test_invalid_format_input(invalid_event):
    with pytest.raises(NotificationEventError):
        format_event(invalid_event)


# ==================================================
# IMMUTABILITY AND SECRET PROTECTION
# ==================================================


def test_event_is_immutable(event):
    with pytest.raises(FrozenInstanceError):
        event.stage = "extraction"


def test_arbitrary_error_message_rejected():
    with pytest.raises(NotificationEventError):
        create_event(
            EventType.PIPELINE_FAILED,
            reason_code="SECRET_API_KEY=example",
        )


def test_environment_credentials_not_in_message(
    monkeypatch,
):
    credentials = {
        "TELEGRAM_BOT_TOKEN": "test-secret-bot-token",
        "TELEGRAM_CHAT_ID": "test-secret-chat-id",
        "OPENAQ_API_KEY": "test-secret-openaq-key",
        "SUPABASE_S3_SECRET_ACCESS_KEY": "test-secret-storage-key",
        "DATABRICKS_TOKEN": "test-secret-databricks-token",
    }

    for name, value in credentials.items():
        monkeypatch.setenv(name, value)

    event = create_event(
        EventType.PIPELINE_FAILED,
        reason_code="execution_failed",
    )

    message = format_event(event)

    for value in credentials.values():
        assert value not in message


# ==================================================
# OFFLINE OPERATION
# ==================================================


def test_event_creation_and_formatting_are_offline(
    monkeypatch,
):
    import socket
    import subprocess
    import requests

    def forbidden(*args, **kwargs):
        pytest.fail("External operation attempted.")

    monkeypatch.setattr(
        socket.socket,
        "connect",
        forbidden,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        forbidden,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        forbidden,
    )

    monkeypatch.setattr(
        subprocess,
        "Popen",
        forbidden,
    )

    monkeypatch.setattr(
        requests.Session,
        "request",
        forbidden,
    )

    for event_type in EventType:
        event = create_event(event_type)
        message = format_event(event)

        assert message
