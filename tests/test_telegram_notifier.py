"""Unit tests for the Telegram notification client."""

from unittest.mock import Mock

import pytest
import requests

from telegram_notifier import (
    TelegramNotifier,
    TelegramNotificationError,
)


@pytest.fixture
def mock_session():
    """Create a mocked HTTP session."""

    session = Mock(spec=requests.Session)

    response = Mock(spec=requests.Response)
    response.status_code = 200
    response.json.return_value = {
        "ok": True,
        "result": {"message_id": 101},
    }

    session.post.return_value = response

    return session


@pytest.fixture
def notifier(mock_session):
    """Create a notifier with fake credentials."""

    return TelegramNotifier(
        bot_token="fake-test-token",
        chat_id="123456789",
        session=mock_session,
    )


# ==========================================================
# CONFIGURATION TESTS
# ==========================================================


def test_explicit_credentials(mock_session):
    notifier = TelegramNotifier(
        bot_token="test-token",
        chat_id="123456789",
        session=mock_session,
    )

    assert notifier.send_message("Test") == 101


def test_environment_credentials(monkeypatch, mock_session):
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "123456789")

    notifier = TelegramNotifier(session=mock_session)

    assert notifier.send_message("Test") == 101


def test_missing_bot_token(monkeypatch):
    monkeypatch.delenv("TELEGRAM_BOT_TOKEN", raising=False)

    with pytest.raises(ValueError, match="TELEGRAM_BOT_TOKEN"):
        TelegramNotifier(chat_id="123456789")


def test_missing_chat_id(monkeypatch):
    monkeypatch.delenv("TELEGRAM_CHAT_ID", raising=False)

    with pytest.raises(ValueError, match="TELEGRAM_CHAT_ID"):
        TelegramNotifier(bot_token="test-token")


@pytest.mark.parametrize("token", ["", " ", "   "])
def test_blank_bot_token(token):
    with pytest.raises(ValueError, match="TELEGRAM_BOT_TOKEN"):
        TelegramNotifier(
            bot_token=token,
            chat_id="123456789",
        )


@pytest.mark.parametrize("chat_id", ["", " ", "   "])
def test_blank_chat_id(chat_id):
    with pytest.raises(ValueError, match="TELEGRAM_CHAT_ID"):
        TelegramNotifier(
            bot_token="test-token",
            chat_id=chat_id,
        )


@pytest.mark.parametrize("timeout", [0, -1, -15])
def test_invalid_timeout(timeout):
    with pytest.raises(ValueError, match="Timeout"):
        TelegramNotifier(
            bot_token="test-token",
            chat_id="123456789",
            timeout=timeout,
        )


# ==========================================================
# MESSAGE VALIDATION TESTS
# ==========================================================


@pytest.mark.parametrize(
    "message",
    ["", " ", "\n", None, 123, [], {}],
)
def test_invalid_message(notifier, mock_session, message):
    with pytest.raises(ValueError, match="non-empty string"):
        notifier.send_message(message)

    mock_session.post.assert_not_called()


def test_message_exceeds_length_limit(notifier, mock_session):
    with pytest.raises(ValueError, match="length limit"):
        notifier.send_message("A" * 4097)

    mock_session.post.assert_not_called()


def test_maximum_message_length(notifier):
    assert notifier.send_message("A" * 4096) == 101


def test_unicode_message(notifier):
    assert notifier.send_message("🚀 India Air Quality Monitor") == 101


def test_unicode_length_limit(notifier, mock_session):
    with pytest.raises(ValueError, match="length limit"):
        notifier.send_message("🚀" * 2049)

    mock_session.post.assert_not_called()


# ==========================================================
# SUCCESSFUL NOTIFICATION TESTS
# ==========================================================


def test_successful_notification(notifier):
    message_id = notifier.send_message("Test notification")

    assert message_id == 101


def test_correct_api_request(notifier, mock_session):
    notifier.send_message("Test notification")

    mock_session.post.assert_called_once_with(
        "https://api.telegram.org/" "botfake-test-token/sendMessage",
        json={
            "chat_id": "123456789",
            "text": "Test notification",
        },
        timeout=15,
    )


def test_custom_timeout(mock_session):
    notifier = TelegramNotifier(
        bot_token="test-token",
        chat_id="123456789",
        timeout=30,
        session=mock_session,
    )

    notifier.send_message("Test")

    assert mock_session.post.call_args.kwargs["timeout"] == 30


def test_inline_buttons(notifier, mock_session):
    buttons = [
        [
            {
                "text": "Stop notifications",
                "callback_data": "stop_notifications",
            }
        ],
        [
            {
                "text": "Resume notifications",
                "callback_data": "resume_notifications",
            }
        ],
    ]

    message_id = notifier.send_message(
        "Daily usage report",
        buttons=buttons,
    )

    payload = mock_session.post.call_args.kwargs["json"]

    assert message_id == 101
    assert payload["reply_markup"] == {
        "inline_keyboard": buttons,
    }


def test_message_without_buttons(notifier, mock_session):
    notifier.send_message("Test")

    payload = mock_session.post.call_args.kwargs["json"]

    assert "reply_markup" not in payload


# ==========================================================
# API FAILURE TESTS
# ==========================================================


def test_request_timeout(notifier, mock_session):
    mock_session.post.side_effect = requests.Timeout()

    with pytest.raises(
        TelegramNotificationError,
        match="timed out",
    ):
        notifier.send_message("Test")


def test_connection_failure(notifier, mock_session):
    mock_session.post.side_effect = requests.ConnectionError()

    with pytest.raises(
        TelegramNotificationError,
        match="API request failed",
    ):
        notifier.send_message("Test")


def test_http_failure(notifier, mock_session):
    response = mock_session.post.return_value
    response.raise_for_status.side_effect = requests.HTTPError()

    with pytest.raises(
        TelegramNotificationError,
        match="API request failed",
    ):
        notifier.send_message("Test")


def test_invalid_json_response(notifier, mock_session):
    mock_session.post.return_value.json.side_effect = ValueError()

    with pytest.raises(
        TelegramNotificationError,
        match="invalid JSON",
    ):
        notifier.send_message("Test")


def test_requests_json_decode_error(notifier, mock_session):
    """Verify that requests JSON errors are classified correctly."""

    mock_session.post.return_value.json.side_effect = (
        requests.exceptions.JSONDecodeError(
            "Expecting value",
            "",
            0,
        )
    )

    with pytest.raises(
        TelegramNotificationError,
        match="invalid JSON",
    ):
        notifier.send_message("Test")


@pytest.mark.parametrize(
    "response_data",
    [
        {"ok": False},
        {"ok": False, "description": "Unauthorized"},
        {},
        [],
        None,
        "invalid response",
    ],
)
def test_rejected_notification(
    notifier,
    mock_session,
    response_data,
):
    mock_session.post.return_value.json.return_value = response_data

    with pytest.raises(
        TelegramNotificationError,
        match="rejected",
    ):
        notifier.send_message("Test")


@pytest.mark.parametrize("result", [None, [], "invalid"])
def test_invalid_result(notifier, mock_session, result):
    mock_session.post.return_value.json.return_value = {
        "ok": True,
        "result": result,
    }

    with pytest.raises(
        TelegramNotificationError,
        match="invalid result",
    ):
        notifier.send_message("Test")


@pytest.mark.parametrize(
    "message_id",
    [None, "101", 101.5, True, []],
)
def test_invalid_message_id(
    notifier,
    mock_session,
    message_id,
):
    mock_session.post.return_value.json.return_value = {
        "ok": True,
        "result": {"message_id": message_id},
    }

    with pytest.raises(
        TelegramNotificationError,
        match="valid message ID",
    ):
        notifier.send_message("Test")


# ==========================================================
# SECURITY TESTS
# ==========================================================


def test_token_not_exposed_in_error(notifier, mock_session):
    mock_session.post.side_effect = requests.ConnectionError(
        "Request failed for fake-test-token"
    )

    with pytest.raises(TelegramNotificationError) as error:
        notifier.send_message("Test")

    assert "fake-test-token" not in str(error.value)


def test_api_description_not_exposed(notifier, mock_session):
    mock_session.post.return_value.json.return_value = {
        "ok": False,
        "description": "Sensitive internal information",
    }

    with pytest.raises(TelegramNotificationError) as error:
        notifier.send_message("Test")

    assert "Sensitive internal information" not in str(error.value)
