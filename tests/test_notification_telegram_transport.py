"""Offline regression tests for guarded Telegram transport."""

import copy
import json
import socket
import subprocess

from unittest.mock import MagicMock

import pytest
import requests

from notifications import telegram_transport as t
from notifications import controls as c

ADMIN_ID = 123456789

TEST_TOKEN = "123456789:" + "offline_test_only_" * 3


# ==================================================
# OFFLINE SAFETY AND FIXTURES
# ==================================================


@pytest.fixture(autouse=True)
def offline_safety(monkeypatch):

    def blocked(*args, **kwargs):

        pytest.fail("Unexpected external operation.")

    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)
    monkeypatch.setattr(subprocess, "Popen", blocked)
    monkeypatch.setattr(requests.Session, "send", blocked)

    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    for variable in (
        t.AUTHORIZATION_ENV,
        t.TOKEN_ENV,
        c.ADMIN_CHAT_ENV,
    ):

        monkeypatch.delenv(
            variable,
            raising=False,
        )


@pytest.fixture
def authorized_environment(monkeypatch):

    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        True,
    )

    monkeypatch.setenv(
        t.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setenv(
        t.TOKEN_ENV,
        TEST_TOKEN,
    )

    monkeypatch.setenv(
        c.ADMIN_CHAT_ENV,
        str(ADMIN_ID),
    )


@pytest.fixture
def poll():

    return t.build_poll_payload(offset=1001)


@pytest.fixture
def message():

    return t.build_message_payload(
        ADMIN_ID,
        "Offline report.",
        keyboard=c.build_control_keyboard(),
    )


@pytest.fixture
def callback():

    return t.build_callback_payload(
        "offline_callback_1001",
        text="Acknowledged.",
    )


def encode(value):

    return json.dumps(value).encode("utf-8")


def fake_response(
    body=b'{"ok":true,"result":[]}',
    *,
    status=200,
    headers=None,
    chunks=None,
):

    response = MagicMock()

    response.status_code = status

    response.headers = (
        {
            "Content-Type": "application/json",
            "Content-Length": str(len(body)),
        }
        if headers is None
        else headers
    )

    response.iter_content.return_value = [body] if chunks is None else chunks

    response.__enter__.return_value = response

    return response


@pytest.fixture
def mock_transport(monkeypatch):

    response = fake_response()

    session = MagicMock()

    session.__enter__.return_value = session

    session.post.return_value = response

    factory = MagicMock(return_value=session)

    reserve = MagicMock(return_value=True)

    monkeypatch.setattr(
        t,
        "build_session",
        factory,
    )

    monkeypatch.setattr(
        t,
        "reserve_request_budget",
        reserve,
    )

    return {
        "session": session,
        "response": response,
        "factory": factory,
        "reserve": reserve,
    }


def assert_safe_result(result):

    assert result.automatic_retry_enabled is False

    assert result.automatic_resend_enabled is False


# ==================================================
# TOKEN AND METHOD VALIDATION
# ==================================================


def test_valid_token():

    assert t.validate_token(TEST_TOKEN) == TEST_TOKEN


@pytest.mark.parametrize(
    "token",
    [
        None,
        True,
        123,
        "",
        "invalid",
        "123:short",
        "abc:" + "x" * 30,
        "123:" + "x" * 129,
        "123:" + "x" * 30 + "/",
        "123:" + "x" * 30 + "\n",
        "123:" + "x" * 30 + "?",
    ],
)
def test_invalid_token(token):

    with pytest.raises(t.TelegramTransportError):

        t.validate_token(token)


@pytest.mark.parametrize(
    "method",
    [
        None,
        True,
        "",
        "getUpdates",
        "getMe",
        "setWebhook",
        "deleteWebhook",
    ],
)
def test_invalid_method(method):

    with pytest.raises(t.TelegramTransportError):

        t.validate_method(method)


@pytest.mark.parametrize(
    "method",
    list(t.TelegramMethod),
)
def test_supported_method(method):

    assert t.validate_method(method) is method


# ==================================================
# POLLING PAYLOADS
# ==================================================


def test_default_poll_payload():

    payload = t.build_poll_payload()

    assert payload == {
        "limit": 20,
        "timeout": 15,
        "allowed_updates": [
            "message",
            "callback_query",
        ],
    }


def test_poll_with_offset(poll):

    assert poll["offset"] == 1001

    assert isinstance(
        t.validate_payload(
            t.TelegramMethod.GET_UPDATES,
            poll,
        ),
        bytes,
    )


@pytest.mark.parametrize(
    "offset",
    [
        True,
        False,
        -1,
        "1001",
        1.0,
        t.MAX_TELEGRAM_ID + 1,
    ],
)
def test_invalid_poll_offset(offset):

    with pytest.raises(t.TelegramTransportError):

        t.build_poll_payload(offset=offset)


@pytest.mark.parametrize(
    "limit",
    [
        None,
        True,
        0,
        -1,
        21,
        "20",
        20.0,
    ],
)
def test_invalid_poll_limit(limit):

    with pytest.raises(t.TelegramTransportError):

        t.build_poll_payload(limit=limit)


@pytest.mark.parametrize(
    "timeout",
    [
        None,
        True,
        -1,
        16,
        "15",
        15.0,
    ],
)
def test_invalid_poll_timeout(timeout):

    with pytest.raises(t.TelegramTransportError):

        t.build_poll_payload(timeout=timeout)


@pytest.mark.parametrize(
    "limit,timeout",
    [
        (1, 0),
        (20, 15),
        (10, 5),
    ],
)
def test_valid_poll_boundaries(limit, timeout):

    payload = t.build_poll_payload(
        limit=limit,
        timeout=timeout,
    )

    assert payload["limit"] == limit

    assert payload["timeout"] == timeout


def test_unexpected_poll_field(poll):

    poll["unexpected"] = True

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.GET_UPDATES,
            poll,
        )


def test_unapproved_update_types(poll):

    poll["allowed_updates"].append("channel_post")

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.GET_UPDATES,
            poll,
        )


# ==================================================
# CALLBACK PAYLOADS
# ==================================================


def test_callback_payload(callback):

    assert callback["callback_query_id"] == ("offline_callback_1001")

    assert callback["show_alert"] is False

    assert callback["cache_time"] == 0

    t.validate_payload(
        t.TelegramMethod.ANSWER_CALLBACK,
        callback,
    )


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        "",
        "callback id",
        "callback\n",
        "x" * 129,
        "😀",
    ],
)
def test_invalid_callback_id(value):

    with pytest.raises(t.TelegramTransportError):

        t.build_callback_payload(value)


def test_callback_text_limit():

    t.build_callback_payload(
        "callback_1",
        text="x" * 200,
    )

    with pytest.raises(t.TelegramTransportError):

        t.build_callback_payload(
            "callback_1",
            text="x" * 201,
        )


def test_callback_url_rejected(callback):

    callback["url"] = "https://example.com"

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.ANSWER_CALLBACK,
            callback,
        )


def test_callback_cache_rejected(callback):

    callback["cache_time"] = 100

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.ANSWER_CALLBACK,
            callback,
        )


# ==================================================
# MESSAGE AND KEYBOARD VALIDATION
# ==================================================


@pytest.mark.parametrize(
    "chat_id",
    [
        None,
        True,
        False,
        0,
        "123456789",
        1.0,
        t.MAX_TELEGRAM_ID + 1,
        -t.MAX_TELEGRAM_ID - 1,
    ],
)
def test_invalid_chat_id(chat_id):

    with pytest.raises(t.TelegramTransportError):

        t.build_message_payload(
            chat_id,
            "Offline report.",
        )


@pytest.mark.parametrize(
    "text",
    [
        None,
        True,
        123,
        "",
        " ",
        "\n",
        "\ud800",
        "x" * 4097,
        "😀" * 2049,
    ],
)
def test_invalid_message_text(text):

    with pytest.raises(t.TelegramTransportError):

        t.build_message_payload(
            ADMIN_ID,
            text,
        )


@pytest.mark.parametrize(
    "text",
    [
        "x" * 4096,
        "😀" * 2048,
        "Offline report.",
    ],
)
def test_valid_message_text(text):

    payload = t.build_message_payload(
        ADMIN_ID,
        text,
    )

    assert payload["text"] == text


def test_message_keyboard(message):

    keyboard = message["reply_markup"]["inline_keyboard"]

    assert len(keyboard) == 4

    assert sum(len(row) for row in keyboard) == 7

    t.validate_payload(
        t.TelegramMethod.SEND_MESSAGE,
        message,
    )


@pytest.mark.parametrize(
    "keyboard",
    [
        [],
        {},
        "",
        [None],
        [[]],
        [[{}]],
        [[{"text": "Invalid"}]],
        [
            [
                {
                    "text": "External link",
                    "url": "https://example.com",
                }
            ]
        ],
    ],
)
def test_invalid_keyboard(keyboard):

    with pytest.raises(t.TelegramTransportError):

        t.build_message_payload(
            ADMIN_ID,
            "Offline report.",
            keyboard=keyboard,
        )


def test_keyboard_label_mismatch():

    keyboard = c.build_control_keyboard()

    keyboard[0][0]["text"] = "Incorrect label"

    with pytest.raises(t.TelegramTransportError):

        t.validate_keyboard(keyboard)


def test_keyboard_action_mismatch():

    keyboard = c.build_control_keyboard()

    keyboard[0][0]["callback_data"] = "iaq:v1:unknown"

    with pytest.raises(t.TelegramTransportError):

        t.validate_keyboard(keyboard)


def test_keyboard_independent_copy():

    original = c.build_control_keyboard()

    expected = copy.deepcopy(original)

    payload = t.build_message_payload(
        ADMIN_ID,
        "Offline report.",
        keyboard=original,
    )

    original[0][0]["text"] = "Modified"

    assert payload["reply_markup"]["inline_keyboard"] == expected


def test_message_parse_mode_rejected(message):

    message["parse_mode"] = "HTML"

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.SEND_MESSAGE,
            message,
        )


def test_link_preview_enable_rejected(message):

    message["link_preview_options"] = {
        "is_disabled": False,
    }

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.SEND_MESSAGE,
            message,
        )


def test_request_size_limit(
    message,
    monkeypatch,
):

    monkeypatch.setattr(
        t,
        "MAX_REQUEST_BYTES",
        10,
    )

    with pytest.raises(t.TelegramTransportError):

        t.validate_payload(
            t.TelegramMethod.SEND_MESSAGE,
            message,
        )


# ==================================================
# RESPONSE VALIDATION
# ==================================================


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b"\xff",
        b"null",
        b"[]",
        b"{}",
        b'{"ok":false,"result":[]}',
        b'{"ok":1,"result":[]}',
        b'{"ok":true}',
        b'{"ok":true,"ok":true,"result":[]}',
        b'{"ok":true,"result":NaN}',
        b'{"ok":true,"result":Infinity}',
        b'{"ok":true,"result":null}',
        b'{"ok":true,"result":{}}',
    ],
)
def test_invalid_response_json(poll, body):

    with pytest.raises(t.TelegramTransportError):

        t.parse_response(
            t.TelegramMethod.GET_UPDATES,
            poll,
            body,
        )


def test_empty_update_batch(poll):

    result = t.parse_response(
        t.TelegramMethod.GET_UPDATES,
        poll,
        b'{"ok":true,"result":[]}',
    )

    assert result == []


def test_valid_update_batch(poll):

    updates = [
        {"update_id": 1001},
        {"update_id": 1002},
        {"update_id": 1005},
    ]

    assert (
        t.parse_response(
            t.TelegramMethod.GET_UPDATES,
            poll,
            encode(
                {
                    "ok": True,
                    "result": updates,
                }
            ),
        )
        == updates
    )


@pytest.mark.parametrize(
    "updates",
    [
        [None],
        [{}],
        [{"update_id": True}],
        [{"update_id": -1}],
        [{"update_id": "1001"}],
        [{"update_id": 1000}],
        [{"update_id": t.MAX_TELEGRAM_ID}],
        [
            {"update_id": 1001},
            {"update_id": 1001},
        ],
        [
            {"update_id": 1002},
            {"update_id": 1001},
        ],
    ],
)
def test_invalid_update_batch(poll, updates):

    with pytest.raises(t.TelegramTransportError):

        t.parse_response(
            t.TelegramMethod.GET_UPDATES,
            poll,
            encode(
                {
                    "ok": True,
                    "result": updates,
                }
            ),
        )


def test_oversized_update_batch(poll):

    updates = [{"update_id": 1001 + index} for index in range(21)]

    with pytest.raises(t.TelegramTransportError):

        t.parse_response(
            t.TelegramMethod.GET_UPDATES,
            poll,
            encode(
                {
                    "ok": True,
                    "result": updates,
                }
            ),
        )


def test_valid_callback_response(callback):

    assert (
        t.parse_response(
            t.TelegramMethod.ANSWER_CALLBACK,
            callback,
            b'{"ok":true,"result":true}',
        )
        is True
    )


@pytest.mark.parametrize(
    "value",
    [
        False,
        None,
        1,
        "true",
        {},
        [],
    ],
)
def test_invalid_callback_response(callback, value):

    with pytest.raises(t.TelegramTransportError):

        t.parse_response(
            t.TelegramMethod.ANSWER_CALLBACK,
            callback,
            encode(
                {
                    "ok": True,
                    "result": value,
                }
            ),
        )


def test_valid_message_response(message):

    result = t.parse_response(
        t.TelegramMethod.SEND_MESSAGE,
        message,
        encode(
            {
                "ok": True,
                "result": {
                    "message_id": 501,
                    "chat": {
                        "id": ADMIN_ID,
                    },
                },
            }
        ),
    )

    assert result == {
        "message_id": 501,
        "chat_id": ADMIN_ID,
    }


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        0,
        -1,
        "501",
        t.MAX_TELEGRAM_ID + 1,
    ],
)
def test_invalid_response_message_id(
    message,
    value,
):

    with pytest.raises(t.TelegramTransportError):

        t.parse_response(
            t.TelegramMethod.SEND_MESSAGE,
            message,
            encode(
                {
                    "ok": True,
                    "result": {
                        "message_id": value,
                        "chat": {
                            "id": ADMIN_ID,
                        },
                    },
                }
            ),
        )


def test_response_destination_mismatch(message):

    with pytest.raises(t.TelegramTransportError):

        t.parse_response(
            t.TelegramMethod.SEND_MESSAGE,
            message,
            encode(
                {
                    "ok": True,
                    "result": {
                        "message_id": 501,
                        "chat": {
                            "id": ADMIN_ID + 1,
                        },
                    },
                }
            ),
        )


# ==================================================
# BOUNDED RESPONSE STREAMING
# ==================================================


def test_valid_response_stream():

    body = b'{"ok":true,"result":[]}'

    response = fake_response(
        body,
        chunks=[
            body[:5],
            b"",
            body[5:],
        ],
    )

    assert t.read_response(response) == body


@pytest.mark.parametrize(
    "status",
    [
        201,
        301,
        302,
        400,
        401,
        403,
        429,
        500,
        503,
    ],
)
def test_non_success_http_status(status):

    response = fake_response(status=status)

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)

    response.iter_content.assert_not_called()


@pytest.mark.parametrize(
    "content_type",
    [
        "",
        "text/html",
        "text/plain",
        "application/xml",
    ],
)
def test_invalid_content_type(content_type):

    response = fake_response(
        headers={
            "Content-Type": content_type,
        },
    )

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)


def test_content_type_with_charset():

    body = b'{"ok":true,"result":[]}'

    response = fake_response(
        body,
        headers={
            "Content-Type": ("application/json; charset=utf-8"),
        },
    )

    assert t.read_response(response) == body


@pytest.mark.parametrize(
    "encoding",
    [
        "gzip",
        "deflate",
        "br",
    ],
)
def test_compressed_response_rejected(encoding):

    response = fake_response(
        headers={
            "Content-Type": "application/json",
            "Content-Encoding": encoding,
        },
    )

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)


@pytest.mark.parametrize(
    "length",
    [
        "",
        "-1",
        "0",
        "abc",
        "1.5",
        "1000001",
        "99999999999",
    ],
)
def test_invalid_content_length(length):

    response = fake_response(
        headers={
            "Content-Type": "application/json",
            "Content-Length": length,
        },
    )

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)


def test_content_length_mismatch():

    response = fake_response(
        b"{}",
        headers={
            "Content-Type": "application/json",
            "Content-Length": "3",
        },
    )

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)


def test_streaming_size_limit(monkeypatch):

    monkeypatch.setattr(
        t,
        "MAX_RESPONSE_BYTES",
        10,
    )

    response = fake_response(
        headers={
            "Content-Type": "application/json",
        },
        chunks=[
            b"x" * 6,
            b"x" * 5,
        ],
    )

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)


def test_empty_response_stream():

    response = fake_response(
        headers={
            "Content-Type": "application/json",
        },
        chunks=[],
    )

    with pytest.raises(t.TelegramTransportError):

        t.read_response(response)


# ==================================================
# HTTPS SESSION SAFETY
# ==================================================


def test_restricted_https_session():

    with t.build_session() as session:

        assert session.trust_env is False

        assert session.verify is True

        adapter = session.get_adapter(t.API_BASE_URL)

        retry = adapter.max_retries

        assert retry.total == 0

        assert retry.connect == 0

        assert retry.read == 0

        assert retry.redirect == 0

        assert retry.status == 0

        assert retry.other == 0

        assert session.headers["Accept-Encoding"] == "identity"


# ==================================================
# AUTHORIZATION AND BUDGET PROTECTION
# ==================================================


def test_transport_disabled_by_default(
    poll,
    mock_transport,
):

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BLOCKED"

    assert result.request_attempted is False

    mock_transport["reserve"].assert_not_called()

    mock_transport["factory"].assert_not_called()

    assert_safe_result(result)


@pytest.mark.parametrize(
    "authorized",
    [
        False,
        None,
        1,
        "true",
        [],
    ],
)
def test_explicit_authorization_required(
    authorized_environment,
    poll,
    mock_transport,
    authorized,
):

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=authorized,
    )

    assert result.status == "BLOCKED"

    mock_transport["reserve"].assert_not_called()

    mock_transport["factory"].assert_not_called()


def test_environment_gate_required(
    authorized_environment,
    poll,
    mock_transport,
    monkeypatch,
):

    monkeypatch.setenv(
        t.AUTHORIZATION_ENV,
        "false",
    )

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BLOCKED"

    mock_transport["reserve"].assert_not_called()


def test_missing_token_blocks_request(
    authorized_environment,
    poll,
    mock_transport,
    monkeypatch,
):

    monkeypatch.delenv(t.TOKEN_ENV)

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "VALIDATION_FAILED"

    mock_transport["reserve"].assert_not_called()

    mock_transport["factory"].assert_not_called()


def test_invalid_payload_blocks_request(
    authorized_environment,
    mock_transport,
):

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        {},
        authorized=True,
    )

    assert result.status == "VALIDATION_FAILED"

    mock_transport["reserve"].assert_not_called()


def test_unauthorized_destination(
    authorized_environment,
    mock_transport,
):

    payload = t.build_message_payload(
        ADMIN_ID + 1,
        "Offline report.",
    )

    result = t.execute_request(
        t.TelegramMethod.SEND_MESSAGE,
        payload,
        authorized=True,
    )

    assert result.status == "VALIDATION_FAILED"

    mock_transport["reserve"].assert_not_called()

    mock_transport["factory"].assert_not_called()


def test_missing_budget_ledger(
    authorized_environment,
    poll,
    monkeypatch,
):

    factory = MagicMock()

    monkeypatch.setattr(
        t,
        "build_session",
        factory,
    )

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BUDGET_BLOCKED"

    assert result.request_attempted is False

    factory.assert_not_called()


@pytest.mark.parametrize(
    "reservation",
    [
        False,
        None,
        1,
        "true",
    ],
)
def test_invalid_budget_reservation(
    authorized_environment,
    poll,
    mock_transport,
    reservation,
):

    mock_transport["reserve"].return_value = reservation

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BUDGET_BLOCKED"

    assert result.request_attempted is False

    mock_transport["factory"].assert_not_called()


def test_budget_failure_blocks_request(
    authorized_environment,
    poll,
    mock_transport,
):

    mock_transport["reserve"].side_effect = RuntimeError("Synthetic budget failure.")

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BUDGET_BLOCKED"

    mock_transport["factory"].assert_not_called()


# ==================================================
# SIMULATED SUCCESSFUL REQUESTS
# ==================================================


def test_successful_poll_request(
    authorized_environment,
    poll,
    mock_transport,
):

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "SUCCESS"

    assert result.request_attempted is True

    assert result.result == []

    assert_safe_result(result)

    mock_transport["reserve"].assert_called_once_with(t.TelegramMethod.GET_UPDATES)

    mock_transport["session"].post.assert_called_once()

    args, kwargs = mock_transport["session"].post.call_args

    assert args[0] == (t.API_BASE_URL + "/bot" + TEST_TOKEN + "/getUpdates")

    assert kwargs["allow_redirects"] is False

    assert kwargs["verify"] is True

    assert kwargs["stream"] is True

    assert kwargs["timeout"] == (
        t.CONNECT_TIMEOUT_SECONDS,
        t.READ_TIMEOUT_SECONDS,
    )

    assert json.loads(kwargs["data"]) == poll


def test_successful_callback_request(
    authorized_environment,
    callback,
    mock_transport,
):

    mock_transport["session"].post.return_value = fake_response(
        b'{"ok":true,"result":true}'
    )

    result = t.execute_request(
        t.TelegramMethod.ANSWER_CALLBACK,
        callback,
        authorized=True,
    )

    assert result.status == "SUCCESS"

    assert result.result is True

    assert result.request_attempted is True

    assert_safe_result(result)


def test_successful_message_request(
    authorized_environment,
    message,
    mock_transport,
):

    body = encode(
        {
            "ok": True,
            "result": {
                "message_id": 501,
                "chat": {
                    "id": ADMIN_ID,
                },
            },
        }
    )

    mock_transport["session"].post.return_value = fake_response(body)

    result = t.execute_request(
        t.TelegramMethod.SEND_MESSAGE,
        message,
        authorized=True,
    )

    assert result.status == "SUCCESS"

    assert result.result["message_id"] == 501

    assert result.result["chat_id"] == ADMIN_ID

    assert_safe_result(result)


def test_budget_reserved_before_session(
    authorized_environment,
    poll,
    mock_transport,
):

    order = []

    def reserve(method):

        order.append("reserve")

        return True

    def factory():

        order.append("session")

        return mock_transport["session"]

    mock_transport["reserve"].side_effect = reserve

    mock_transport["factory"].side_effect = factory

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "SUCCESS"

    assert order == [
        "reserve",
        "session",
    ]


# ==================================================
# AUTHORIZATION REVOCATION
# ==================================================


def test_revocation_after_budget_reservation(
    authorized_environment,
    poll,
    mock_transport,
    monkeypatch,
):

    def reserve_and_revoke(method):

        monkeypatch.setenv(
            t.AUTHORIZATION_ENV,
            "false",
        )

        return True

    mock_transport["reserve"].side_effect = reserve_and_revoke

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BLOCKED"

    assert result.request_attempted is False

    mock_transport["reserve"].assert_called_once()

    mock_transport["factory"].assert_not_called()


def test_revocation_during_session_creation(
    authorized_environment,
    poll,
    mock_transport,
    monkeypatch,
):

    def create_and_revoke():

        monkeypatch.setenv(
            t.AUTHORIZATION_ENV,
            "false",
        )

        return mock_transport["session"]

    mock_transport["factory"].side_effect = create_and_revoke

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "BLOCKED"

    assert result.request_attempted is False

    mock_transport["session"].post.assert_not_called()


# ==================================================
# REQUEST FAILURE AND NO RETRY
# ==================================================


@pytest.mark.parametrize(
    "error_type",
    [
        requests.ConnectionError,
        requests.Timeout,
        requests.exceptions.SSLError,
        requests.exceptions.ReadTimeout,
        RuntimeError,
    ],
)
def test_request_failure_no_retry(
    authorized_environment,
    poll,
    mock_transport,
    error_type,
):

    mock_transport["session"].post.side_effect = error_type(
        "Synthetic transport failure."
    )

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "REQUEST_UNCERTAIN"

    assert result.request_attempted is True

    assert_safe_result(result)

    mock_transport["reserve"].assert_called_once()

    mock_transport["session"].post.assert_called_once()


@pytest.mark.parametrize(
    "status",
    [
        302,
        401,
        429,
        500,
        503,
    ],
)
def test_http_failure_no_retry(
    authorized_environment,
    poll,
    mock_transport,
    status,
):

    mock_transport["session"].post.return_value = fake_response(
        status=status,
    )

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "REQUEST_UNCERTAIN"

    assert result.request_attempted is True

    assert_safe_result(result)

    mock_transport["session"].post.assert_called_once()


def test_invalid_response_no_retry(
    authorized_environment,
    poll,
    mock_transport,
):

    mock_transport["session"].post.return_value = fake_response(b"invalid response")

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "REQUEST_UNCERTAIN"

    assert result.request_attempted is True

    mock_transport["session"].post.assert_called_once()


def test_session_preparation_failure(
    authorized_environment,
    poll,
    mock_transport,
):

    mock_transport["factory"].side_effect = RuntimeError("Synthetic session failure.")

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "PREPARATION_FAILED"

    assert result.request_attempted is False

    mock_transport["reserve"].assert_called_once()

    mock_transport["session"].post.assert_not_called()

    assert_safe_result(result)


def test_sensitive_exception_not_returned(
    authorized_environment,
    poll,
    mock_transport,
):

    mock_transport["session"].post.side_effect = RuntimeError(TEST_TOKEN)

    result = t.execute_request(
        t.TelegramMethod.GET_UPDATES,
        poll,
        authorized=True,
    )

    assert result.status == "REQUEST_UNCERTAIN"

    assert TEST_TOKEN not in repr(result)
