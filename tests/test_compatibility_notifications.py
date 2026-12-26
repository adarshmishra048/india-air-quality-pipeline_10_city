"""Tests for Supabase compatibility notifications."""

from unittest.mock import patch

import pytest

from scripts.integration import (
    compatibility_notifications as module,
)


@pytest.fixture
def summary():
    return {
        "unique_objects": 1,
        "upload_attempts": 2,
        "read_attempts": 2,
        "total_requests": 4,
        "upload_bytes_reserved": 138,
        "download_bytes_reserved": 10001,
    }


@pytest.fixture(autouse=True)
def mock_notifier():
    """Prevent real Telegram requests in every test."""

    with patch.object(module, "TelegramNotifier") as notifier:
        yield notifier


@pytest.mark.parametrize(
    "status,label",
    [
        ("started", "STARTED"),
        ("success", "SUCCESS"),
        ("failed", "FAILED"),
        ("blocked", "BLOCKED"),
        ("budget_exhausted", "SAFETY STOP"),
    ],
)
def test_valid_statuses(summary, status, label):
    message = module.build_notification(
        status=status,
        summary=summary,
    )

    assert label in message


@pytest.mark.parametrize(
    "status",
    ["", "unknown", "SUCCESS", None, True, 123, []],
)
def test_invalid_statuses(summary, status):
    with pytest.raises(ValueError):
        module.build_notification(
            status=status,
            summary=summary,
        )


@pytest.mark.parametrize(
    "summary",
    [None, [], "", 123, True],
)
def test_invalid_summary(summary):
    with pytest.raises(ValueError):
        module.build_notification(
            status="success",
            summary=summary,
        )


@pytest.mark.parametrize(
    "field",
    [
        "unique_objects",
        "upload_attempts",
        "read_attempts",
        "total_requests",
        "upload_bytes_reserved",
        "download_bytes_reserved",
    ],
)
@pytest.mark.parametrize(
    "value",
    [-1, True, False, 1.5, "10", None],
)
def test_invalid_counters(summary, field, value):
    summary[field] = value

    with pytest.raises(ValueError):
        module.build_notification(
            status="success",
            summary=summary,
        )


def test_missing_counters_default_to_zero():
    message = module.build_notification(
        status="started",
        summary={},
    )

    assert "Unique test objects: 0" in message
    assert "Upload attempts: 0" in message
    assert "Read attempts: 0" in message
    assert "Total operation attempts: 0" in message


def test_counter_formatting(summary):
    message = module.build_notification(
        status="success",
        summary=summary,
    )

    assert "Reserved download bytes: 10,001" in message
    assert "Reserved upload bytes: 138" in message


def test_sensitive_fields_excluded(summary):
    summary.update(
        {
            "access_key": "synthetic-access-key",
            "secret_key": "synthetic-secret-key",
            "bot_token": "synthetic-bot-token",
            "chat_id": "synthetic-chat-id",
            "error": "synthetic-provider-error",
            "endpoint": "synthetic-private-endpoint",
        }
    )

    message = module.build_notification(
        status="failed",
        summary=summary,
    )

    for value in summary.values():
        if isinstance(value, str):
            assert value not in message


def test_safety_statements(summary):
    message = module.build_notification(
        status="success",
        summary=summary,
    )

    assert "Production enabled: No" in message
    assert "Deletion allowed: No" in message
    assert "Automatic retries configured: No" in message
    assert "not confirmed provider billing" in message


def test_notifications_disabled_by_default(monkeypatch):
    monkeypatch.delenv(
        module.NOTIFICATION_ENV_VAR,
        raising=False,
    )

    assert module.notifications_enabled() is False


@pytest.mark.parametrize(
    "value",
    ["false", "TRUE", "True", "1", "yes", "", " true "],
)
def test_invalid_authorization_values(monkeypatch, value):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        value,
    )

    assert module.notifications_enabled() is False


def test_explicit_notification_authorization(monkeypatch):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        "true",
    )

    assert module.notifications_enabled() is True


@pytest.mark.parametrize(
    "authorization",
    [False, None, 0, 1, "true", [], {}],
)
def test_unauthorized_cloud_notification(
    monkeypatch,
    mock_notifier,
    summary,
    authorization,
):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        "true",
    )

    result = module.send_compatibility_notification(
        status="success",
        summary=summary,
        cloud_authorized=authorization,
    )

    assert result is False
    mock_notifier.assert_not_called()


def test_notification_disabled(
    monkeypatch,
    mock_notifier,
    summary,
):
    monkeypatch.delenv(
        module.NOTIFICATION_ENV_VAR,
        raising=False,
    )

    result = module.send_compatibility_notification(
        status="success",
        summary=summary,
        cloud_authorized=True,
    )

    assert result is False
    mock_notifier.assert_not_called()


def test_successful_notification(
    monkeypatch,
    mock_notifier,
    summary,
):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        "true",
    )

    result = module.send_compatibility_notification(
        status="success",
        summary=summary,
        cloud_authorized=True,
    )

    assert result is True

    mock_notifier.assert_called_once_with()

    sender = mock_notifier.return_value.send_message

    sender.assert_called_once_with(
        module.build_notification(
            status="success",
            summary=summary,
        )
    )


def test_notifier_initialization_failure(
    monkeypatch,
    mock_notifier,
    summary,
):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        "true",
    )

    mock_notifier.side_effect = RuntimeError("synthetic-sensitive-error")

    result = module.send_compatibility_notification(
        status="failed",
        summary=summary,
        cloud_authorized=True,
    )

    assert result is False


def test_notification_delivery_failure(
    monkeypatch,
    mock_notifier,
    summary,
):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        "true",
    )

    sender = mock_notifier.return_value.send_message

    sender.side_effect = RuntimeError("synthetic-sensitive-error")

    result = module.send_compatibility_notification(
        status="failed",
        summary=summary,
        cloud_authorized=True,
    )

    assert result is False
    sender.assert_called_once()


def test_invalid_message_not_sent(
    monkeypatch,
    mock_notifier,
    summary,
):
    monkeypatch.setenv(
        module.NOTIFICATION_ENV_VAR,
        "true",
    )

    result = module.send_compatibility_notification(
        status="invalid",
        summary=summary,
        cloud_authorized=True,
    )

    assert result is False
    mock_notifier.assert_not_called()
