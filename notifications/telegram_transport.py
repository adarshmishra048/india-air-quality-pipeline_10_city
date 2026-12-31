"""Budget-guarded HTTPS transport for the Telegram Bot API."""

from __future__ import annotations

import json
import os
import re

from dataclasses import dataclass
from enum import StrEnum

import requests

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

# ==================================================
# CONFIGURATION
# ==================================================


LIVE_TRANSPORT_READY = False

AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_TRANSPORT_ENABLED"

TOKEN_ENV = "TELEGRAM_BOT_TOKEN"

API_BASE_URL = "https://api.telegram.org"

CONNECT_TIMEOUT_SECONDS = 5

READ_TIMEOUT_SECONDS = 25

MAX_POLL_TIMEOUT_SECONDS = 15

MAX_UPDATES_PER_REQUEST = 20

MAX_RESPONSE_BYTES = 1_000_000

MAX_REQUEST_BYTES = 32_000

MAX_MESSAGE_UNITS = 4096

MAX_TELEGRAM_ID = 2**63 - 1

# Proposed local safety limits.
# These are not official Telegram API quotas.

DAILY_REQUEST_LIMIT = 3000

MONTHLY_REQUEST_LIMIT = 93_000


class TelegramTransportError(RuntimeError):
    """Raised when Telegram transport validation fails."""


class TelegramMethod(StrEnum):

    GET_UPDATES = "getUpdates"

    ANSWER_CALLBACK = "answerCallbackQuery"

    SEND_MESSAGE = "sendMessage"


@dataclass(frozen=True, slots=True)
class TransportResult:

    status: str

    request_attempted: bool = False

    result: object = None

    automatic_retry_enabled: bool = False

    automatic_resend_enabled: bool = False


# ==================================================
# VALIDATION HELPERS
# ==================================================


def require(condition, message):

    if not condition:

        raise TelegramTransportError(message)


def validate_method(method):

    require(
        type(method) is TelegramMethod,
        "Unsupported Telegram API method.",
    )

    return method


def validate_token(token):

    require(
        type(token) is str,
        "Telegram bot token is not configured.",
    )

    require(
        re.fullmatch(
            r"[0-9]{1,20}:[A-Za-z0-9_-]{20,128}",
            token,
        )
        is not None,
        "Invalid Telegram bot token format.",
    )

    return token


def validate_integer(value, minimum, maximum, label):

    require(
        type(value) is int and minimum <= value <= maximum,
        f"Invalid {label}.",
    )

    return value


def validate_chat_id(value):

    require(
        type(value) is int and value != 0 and abs(value) <= MAX_TELEGRAM_ID,
        "Invalid Telegram chat identifier.",
    )

    return value


def validate_callback_id(value):

    require(
        type(value) is str
        and re.fullmatch(
            r"[A-Za-z0-9_-]{1,128}",
            value,
        )
        is not None,
        "Invalid Telegram callback identifier.",
    )

    return value


def validate_text(value, maximum):

    require(
        type(value) is str and bool(value.strip()),
        "Telegram message text is empty or invalid.",
    )

    try:

        units = len(value.encode("utf-16-le")) // 2

    except UnicodeError:

        raise TelegramTransportError("Invalid Telegram message encoding.") from None

    require(
        units <= maximum,
        "Telegram message exceeds its size limit.",
    )

    return value


# ==================================================
# AUTHORIZATION
# ==================================================


def transport_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_TRANSPORT_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


# ==================================================
# REQUEST PAYLOAD BUILDERS
# ==================================================


def build_poll_payload(
    *,
    offset=None,
    limit=MAX_UPDATES_PER_REQUEST,
    timeout=MAX_POLL_TIMEOUT_SECONDS,
):

    validate_integer(
        limit,
        1,
        MAX_UPDATES_PER_REQUEST,
        "polling limit",
    )

    validate_integer(
        timeout,
        0,
        MAX_POLL_TIMEOUT_SECONDS,
        "polling timeout",
    )

    payload = {
        "limit": limit,
        "timeout": timeout,
        "allowed_updates": [
            "message",
            "callback_query",
        ],
    }

    if offset is not None:

        validate_integer(
            offset,
            0,
            MAX_TELEGRAM_ID,
            "polling offset",
        )

        payload["offset"] = offset

    return payload


def build_callback_payload(
    callback_id,
    *,
    text=None,
):

    payload = {
        "callback_query_id": validate_callback_id(callback_id),
        "show_alert": False,
        "cache_time": 0,
    }

    if text is not None:

        payload["text"] = validate_text(
            text,
            200,
        )

    return payload


def validate_keyboard(keyboard):

    from notifications import controls as c

    require(
        type(keyboard) is list and 1 <= len(keyboard) <= 10,
        "Invalid Telegram keyboard.",
    )

    normalized = []

    button_count = 0

    for row in keyboard:

        require(
            type(row) is list and 1 <= len(row) <= 4,
            "Invalid Telegram keyboard row.",
        )

        normalized_row = []

        for button in row:

            require(
                type(button) is dict
                and set(button)
                == {
                    "text",
                    "callback_data",
                },
                "Unsupported Telegram keyboard button.",
            )

            label = validate_text(
                button["text"],
                64,
            )

            callback_data = button["callback_data"]

            try:

                action = c.parse_callback_data(callback_data)

            except (
                c.TelegramControlError,
                UnicodeError,
            ):

                raise TelegramTransportError(
                    "Invalid keyboard callback action."
                ) from None

            require(
                label == c.CONTROL_LABELS[action],
                "Keyboard label does not match its action.",
            )

            normalized_row.append(
                {
                    "text": label,
                    "callback_data": callback_data,
                }
            )

            button_count += 1

        normalized.append(normalized_row)

    require(
        button_count <= 20,
        "Too many Telegram keyboard buttons.",
    )

    return normalized


def build_message_payload(
    chat_id,
    text,
    *,
    keyboard=None,
):

    payload = {
        "chat_id": validate_chat_id(chat_id),
        "text": validate_text(
            text,
            MAX_MESSAGE_UNITS,
        ),
        "link_preview_options": {
            "is_disabled": True,
        },
    }

    if keyboard is not None:

        payload["reply_markup"] = {
            "inline_keyboard": validate_keyboard(keyboard),
        }

    return payload


# ==================================================
# STRICT REQUEST VALIDATION
# ==================================================


def validate_payload(method, payload):

    validate_method(method)

    require(
        type(payload) is dict,
        "Invalid Telegram request payload.",
    )

    if method is TelegramMethod.GET_UPDATES:

        require(
            set(payload)
            in (
                {
                    "limit",
                    "timeout",
                    "allowed_updates",
                },
                {
                    "limit",
                    "timeout",
                    "allowed_updates",
                    "offset",
                },
            ),
            "Unexpected polling request fields.",
        )

        expected = build_poll_payload(
            offset=payload.get("offset"),
            limit=payload.get("limit"),
            timeout=payload.get("timeout"),
        )

    elif method is TelegramMethod.ANSWER_CALLBACK:

        require(
            set(payload)
            in (
                {
                    "callback_query_id",
                    "show_alert",
                    "cache_time",
                },
                {
                    "callback_query_id",
                    "show_alert",
                    "cache_time",
                    "text",
                },
            ),
            "Unexpected callback request fields.",
        )

        expected = build_callback_payload(
            payload.get("callback_query_id"),
            text=payload.get("text"),
        )

    else:

        require(
            set(payload)
            in (
                {
                    "chat_id",
                    "text",
                    "link_preview_options",
                },
                {
                    "chat_id",
                    "text",
                    "link_preview_options",
                    "reply_markup",
                },
            ),
            "Unexpected message request fields.",
        )

        keyboard = None

        if "reply_markup" in payload:

            markup = payload["reply_markup"]

            require(
                type(markup) is dict
                and set(markup)
                == {
                    "inline_keyboard",
                },
                "Invalid Telegram reply markup.",
            )

            keyboard = markup["inline_keyboard"]

        expected = build_message_payload(
            payload.get("chat_id"),
            payload.get("text"),
            keyboard=keyboard,
        )

    try:

        actual_bytes = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")

        expected_bytes = json.dumps(
            expected,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")

    except (
        TypeError,
        ValueError,
        UnicodeError,
        RecursionError,
    ):

        raise TelegramTransportError("Invalid Telegram request encoding.") from None

    require(
        actual_bytes == expected_bytes,
        "Noncanonical Telegram request payload.",
    )

    require(
        1 <= len(actual_bytes) <= MAX_REQUEST_BYTES,
        "Telegram request exceeds its size limit.",
    )

    return actual_bytes


# ==================================================
# STRICT RESPONSE VALIDATION
# ==================================================


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate Telegram response key.",
        )

        result[key] = value

    return result


def reject_constant(value):

    raise TelegramTransportError("Invalid Telegram response constant.")


def parse_response(
    method,
    payload,
    response_bytes,
):

    validate_method(method)

    require(
        type(response_bytes) is bytes
        and 1 <= len(response_bytes) <= MAX_RESPONSE_BYTES,
        "Invalid Telegram response size.",
    )

    try:

        response = json.loads(
            response_bytes.decode("utf-8"),
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )

    except (
        ValueError,
        UnicodeError,
        RecursionError,
    ):

        raise TelegramTransportError("Invalid Telegram response JSON.") from None

    require(
        type(response) is dict,
        "Invalid Telegram response object.",
    )

    require(
        response.get("ok") is True,
        "Telegram did not confirm request success.",
    )

    require(
        "result" in response,
        "Telegram response result is missing.",
    )

    result = response["result"]

    if method is TelegramMethod.GET_UPDATES:

        require(
            type(result) is list and len(result) <= payload["limit"],
            "Invalid Telegram update batch.",
        )

        previous_id = None

        for update in result:

            require(
                type(update) is dict,
                "Invalid Telegram update object.",
            )

            update_id = validate_integer(
                update.get("update_id"),
                0,
                MAX_TELEGRAM_ID - 1,
                "Telegram update identifier",
            )

            if previous_id is not None:

                require(
                    update_id > previous_id,
                    "Duplicate or unordered update identifiers.",
                )

            if "offset" in payload:

                require(
                    update_id >= payload["offset"],
                    "Telegram update precedes requested offset.",
                )

            previous_id = update_id

        return result

    if method is TelegramMethod.ANSWER_CALLBACK:

        require(
            result is True,
            "Telegram callback acknowledgement failed.",
        )

        return True

    require(
        type(result) is dict,
        "Invalid Telegram message result.",
    )

    message_id = validate_integer(
        result.get("message_id"),
        1,
        MAX_TELEGRAM_ID,
        "Telegram message identifier",
    )

    chat = result.get("chat")

    require(
        type(chat) is dict,
        "Telegram response chat is missing.",
    )

    chat_id = validate_chat_id(chat.get("id"))

    require(
        chat_id == payload["chat_id"],
        "Telegram response chat mismatch.",
    )

    return {
        "message_id": message_id,
        "chat_id": chat_id,
    }


# ==================================================
# RESTRICTED HTTPS SESSION
# ==================================================


def build_session():

    session = requests.Session()

    session.trust_env = False

    retry_policy = Retry(
        total=0,
        connect=0,
        read=0,
        redirect=0,
        status=0,
        other=0,
        raise_on_redirect=True,
    )

    adapter = HTTPAdapter(
        max_retries=retry_policy,
        pool_connections=1,
        pool_maxsize=1,
        pool_block=True,
    )

    session.mount(
        "https://",
        adapter,
    )

    session.headers.update(
        {
            "Accept": "application/json",
            "Accept-Encoding": "identity",
            "Content-Type": "application/json",
            "User-Agent": "IndiaAirQualityPipeline/1.0",
        }
    )

    return session


# ==================================================
# BOUNDED RESPONSE READING
# ==================================================


def read_response(response):

    require(
        response.status_code == 200,
        "Telegram HTTP request was not successful.",
    )

    content_type = response.headers.get(
        "Content-Type",
        "",
    )

    require(
        content_type.split(";")[0].strip().lower() == "application/json",
        "Unexpected Telegram response content type.",
    )

    encoding = response.headers.get(
        "Content-Encoding",
        "identity",
    )

    require(
        encoding.lower() == "identity",
        "Compressed Telegram responses are unsupported.",
    )

    content_length = response.headers.get("Content-Length")

    if content_length is not None:

        require(
            type(content_length) is str
            and re.fullmatch(
                r"[0-9]{1,10}",
                content_length,
            )
            is not None,
            "Invalid Telegram response content length.",
        )

        require(
            1 <= int(content_length) <= MAX_RESPONSE_BYTES,
            "Telegram response exceeds its size limit.",
        )

    chunks = []

    total = 0

    for chunk in response.iter_content(chunk_size=8192):

        if not chunk:

            continue

        total += len(chunk)

        require(
            total <= MAX_RESPONSE_BYTES,
            "Telegram response exceeds its size limit.",
        )

        chunks.append(chunk)

    require(
        total > 0,
        "Telegram returned an empty response.",
    )

    if content_length is not None:

        require(
            total == int(content_length),
            "Telegram response length mismatch.",
        )

    return b"".join(chunks)


# ==================================================
# BUDGET RESERVATION INTERFACE
# ==================================================


def reserve_request_budget(method):
    """Persist a request reservation before contacting Telegram."""

    validate_method(method)

    from notifications.telegram_budget import (
        TelegramRequestLedger,
        budget_authorized,
    )

    require(
        budget_authorized(authorized=True),
        "Telegram budget authorization is disabled.",
    )

    ledger = TelegramRequestLedger()

    return ledger.reserve(
        method,
        authorized=True,
    )


# ==================================================
# GUARDED TRANSPORT
# ==================================================


def execute_request(
    method,
    payload,
    *,
    authorized=False,
):

    if not transport_authorized(authorized=authorized):

        return TransportResult(
            status="BLOCKED",
        )

    try:

        request_bytes = validate_payload(
            method,
            payload,
        )

        token = validate_token(os.environ.get(TOKEN_ENV))

        if method is TelegramMethod.SEND_MESSAGE:

            from notifications import controls as c

            configured_chat = c.parse_configured_id(
                os.environ.get(c.ADMIN_CHAT_ENV),
                allow_negative=True,
            )

            require(
                payload["chat_id"] == configured_chat,
                "Unauthorized Telegram destination.",
            )

    except Exception:

        return TransportResult(
            status="VALIDATION_FAILED",
        )

    try:

        reserved = reserve_request_budget(method)

        require(
            reserved is True,
            "Telegram request budget was not reserved.",
        )

    except Exception:

        return TransportResult(
            status="BUDGET_BLOCKED",
        )

    if not transport_authorized(authorized=authorized):

        return TransportResult(
            status="BLOCKED",
        )

    attempted = False

    try:

        with build_session() as session:

            url = API_BASE_URL + "/bot" + token + "/" + method.value

            if not transport_authorized(authorized=authorized):

                return TransportResult(
                    status="BLOCKED",
                )

            attempted = True

            with session.post(
                url,
                data=request_bytes,
                timeout=(
                    CONNECT_TIMEOUT_SECONDS,
                    READ_TIMEOUT_SECONDS,
                ),
                allow_redirects=False,
                verify=True,
                stream=True,
            ) as response:

                response_bytes = read_response(response)

            result = parse_response(
                method,
                payload,
                response_bytes,
            )

        return TransportResult(
            status="SUCCESS",
            request_attempted=True,
            result=result,
        )

    except Exception:

        return TransportResult(
            status=("REQUEST_UNCERTAIN" if attempted else "PREPARATION_FAILED"),
            request_attempted=attempted,
        )
