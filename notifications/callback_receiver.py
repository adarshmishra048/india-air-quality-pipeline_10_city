"""Offline Telegram update validation and replay protection."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import sqlite3

from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from notifications import controls as c

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

from notifications import manual_commands as mc
from notifications import telegram_transport as transport
from notifications import telegram_budget as budget

LOGGER = logging.getLogger(__name__)

# ==================================================
# CONFIGURATION
# ==================================================


LIVE_RECEIVER_READY = False

# Independent opt-in for direct administrator confirmations. Unsolicited
# notifications continue to use their own preferences and delivery ledgers.
LIVE_CONTROL_REPLIES_READY = False
CONTROL_REPLY_AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_CONTROL_REPLIES_ENABLED"

AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_RECEIVER_ENABLED"

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "telegram_callback_ledger" / "updates.sqlite3"
)

SCHEMA_VERSION = 1

MAX_UPDATE_ID = 2**63 - 1

MAX_CALLBACK_ID_LENGTH = 128


class CallbackReceiverError(RuntimeError):
    """Raised when Telegram update validation fails."""


# ==================================================
# DATA MODELS
# ==================================================


@dataclass(frozen=True, slots=True)
class ValidatedUpdate:

    update_id: int

    user_id: int

    chat_id: int

    action: c.ControlAction

    callback_id: str | None = None

    message_id: int | None = None


@dataclass(frozen=True, slots=True)
class ReceiverResult:

    status: str

    message: str

    update_id: int | None = None

    control_result: c.ControlResult | None = None

    automatic_retry_enabled: bool = False

    automatic_resume_enabled: bool = False

    # The command outcome and the confirmation's delivery outcome are distinct.
    reply_status: str = "NOT_REQUESTED"
    reply_request_attempted: bool | None = False


# ==================================================
# VALIDATION HELPERS
# ==================================================


def require(condition, message):

    if not condition:

        raise CallbackReceiverError(message)


def require_dict(value, label):

    require(
        type(value) is dict,
        f"Invalid {label}.",
    )

    return value


def validate_update_id(value):

    require(
        type(value) is int and 0 <= value <= MAX_UPDATE_ID,
        "Invalid Telegram update identifier.",
    )

    return value


def validate_message_id(value):

    require(
        type(value) is int and 0 < value <= MAX_UPDATE_ID,
        "Invalid Telegram message identifier.",
    )

    return value


def validate_callback_id(value):

    require(
        type(value) is str,
        "Invalid callback identifier.",
    )

    require(
        1 <= len(value) <= MAX_CALLBACK_ID_LENGTH,
        "Invalid callback identifier length.",
    )

    require(
        re.fullmatch(r"[A-Za-z0-9_-]+", value) is not None,
        "Invalid callback identifier characters.",
    )

    return value


def validate_identity(user, chat):

    user = require_dict(user, "Telegram user")

    chat = require_dict(chat, "Telegram chat")

    require(
        user.get("is_bot") is False,
        "Bot-originated control requests are rejected.",
    )

    require(
        chat.get("type") == "private",
        "Controls require a private Telegram chat.",
    )

    try:

        user_id = c.validate_telegram_id(user.get("id"))

        chat_id = c.validate_telegram_id(chat.get("id"))

    except c.TelegramControlError:

        raise CallbackReceiverError("Invalid Telegram identity.") from None

    require(
        user_id == chat_id,
        "Private chat identity mismatch.",
    )

    return user_id, chat_id


# ==================================================
# INCOMING UPDATE PARSING
# ==================================================


def parse_update(update):

    update = require_dict(update, "Telegram update")

    update_id = validate_update_id(update.get("update_id"))

    update_types = set(update) - {"update_id"}

    require(
        update_types
        in (
            {"message"},
            {"callback_query"},
        ),
        "Unsupported or ambiguous Telegram update.",
    )

    if "callback_query" in update:

        callback = require_dict(
            update["callback_query"],
            "callback query",
        )

        callback_id = validate_callback_id(callback.get("id"))

        require(
            "inline_message_id" not in callback,
            "Inline callback messages are unsupported.",
        )

        message = require_dict(
            callback.get("message"),
            "callback message",
        )

        message_id = validate_message_id(message.get("message_id"))

        require(
            type(message.get("date")) is int and message["date"] > 0,
            "Inaccessible callback message.",
        )

        user_id, chat_id = validate_identity(
            callback.get("from"),
            message.get("chat"),
        )

        try:

            action = c.parse_callback_data(callback.get("data"))

        except c.TelegramControlError:

            raise CallbackReceiverError("Unsupported callback action.") from None

        return ValidatedUpdate(
            update_id=update_id,
            user_id=user_id,
            chat_id=chat_id,
            action=action,
            callback_id=callback_id,
            message_id=message_id,
        )

    message = require_dict(
        update["message"],
        "Telegram message",
    )

    require(
        "sender_chat" not in message,
        "Anonymous sender controls are rejected.",
    )

    require(
        "forward_origin" not in message and "forward_date" not in message,
        "Forwarded control commands are rejected.",
    )

    message_id = validate_message_id(message.get("message_id"))

    user_id, chat_id = validate_identity(
        message.get("from"),
        message.get("chat"),
    )

    try:

        action = c.parse_command(message.get("text"))

    except c.TelegramControlError:

        raise CallbackReceiverError("Unsupported Telegram command.") from None

    return ValidatedUpdate(
        update_id=update_id,
        user_id=user_id,
        chat_id=chat_id,
        action=action,
        message_id=message_id,
    )


# ==================================================
# CANONICAL UPDATE FINGERPRINT
# ==================================================


def update_fingerprint(update):

    require(
        type(update) is ValidatedUpdate,
        "Invalid validated update.",
    )

    validate_update_id(update.update_id)

    validate_message_id(update.message_id)

    c.validate_telegram_id(update.user_id)

    c.validate_telegram_id(update.chat_id)

    c.validate_action(update.action)

    require(
        update.user_id == update.chat_id,
        "Private chat identity mismatch.",
    )

    if update.callback_id is not None:

        validate_callback_id(update.callback_id)

    payload = {
        "update_id": update.update_id,
        "user_id": update.user_id,
        "chat_id": update.chat_id,
        "action": update.action.value,
        "callback_id": update.callback_id,
        "message_id": update.message_id,
    }

    encoded = json.dumps(
        payload,
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


# ==================================================
# REPLAY LEDGER
# ==================================================


TABLE_SQL = """
CREATE TABLE telegram_updates (
    update_id INTEGER PRIMARY KEY
        CHECK (update_id >= 0),

    update_sha256 TEXT NOT NULL
        CHECK (length(update_sha256) = 64),

    callback_id TEXT UNIQUE,

    reserved_at_utc TEXT NOT NULL
) STRICT
"""


UPDATE_TRIGGER_SQL = """
CREATE TRIGGER telegram_updates_no_update
BEFORE UPDATE ON telegram_updates
BEGIN
    SELECT RAISE(ABORT, 'Immutable update reservation');
END
"""


DELETE_TRIGGER_SQL = """
CREATE TRIGGER telegram_updates_no_delete
BEFORE DELETE ON telegram_updates
BEGIN
    SELECT RAISE(ABORT, 'Immutable update reservation');
END
"""


EXPECTED_SCHEMA = {
    ("table", "telegram_updates"): TABLE_SQL,
    (
        "trigger",
        "telegram_updates_no_update",
    ): UPDATE_TRIGGER_SQL,
    (
        "trigger",
        "telegram_updates_no_delete",
    ): DELETE_TRIGGER_SQL,
}


def normalize_sql(value):

    require(
        type(value) is str,
        "Invalid ledger schema SQL.",
    )

    return " ".join(value.strip().rstrip(";").split())


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported callback ledger schema version.",
    )

    rows = connection.execute("""
        SELECT type, name, sql
        FROM sqlite_schema
        WHERE name NOT LIKE 'sqlite_%'
        """).fetchall()

    actual = {(kind, name): normalize_sql(sql) for kind, name, sql in rows}

    expected = {key: normalize_sql(sql) for key, sql in EXPECTED_SCHEMA.items()}

    require(
        actual == expected,
        "Unexpected callback ledger schema.",
    )

    integrity = connection.execute("PRAGMA quick_check").fetchall()

    require(
        integrity == [("ok",)],
        "Callback ledger integrity check failed.",
    )


class CallbackReplayLedger:

    def __init__(self, path=DEFAULT_PATH):

        self.path = Path(path).absolute()

    def _connect(self, *, initialize=False):

        if initialize:

            prepare_file(self.path)

        validate_path(self.path)

        connection = sqlite3.connect(
            self.path.as_uri() + "?mode=rw",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            connection.execute("PRAGMA synchronous=FULL")

            connection.execute("PRAGMA recursive_triggers=ON")

            connection.execute("BEGIN IMMEDIATE")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if initialize and version == 0:

                objects = connection.execute("""
                    SELECT name
                    FROM sqlite_schema
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                require(
                    not objects,
                    "Unexpected uninitialized ledger contents.",
                )

                connection.execute(TABLE_SQL)

                connection.execute(UPDATE_TRIGGER_SQL)

                connection.execute(DELETE_TRIGGER_SQL)

                connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

            validate_schema(connection)

            return connection

        except BaseException:

            try:

                connection.rollback()

            finally:

                connection.close()

            raise

    def initialize(self):

        connection = self._connect(initialize=True)

        try:

            connection.commit()

        finally:

            connection.close()

    def reserve(self, update):

        fingerprint = update_fingerprint(update)

        connection = self._connect()

        try:

            existing = connection.execute(
                """
                SELECT update_sha256
                FROM telegram_updates
                WHERE update_id = ?
                """,
                (update.update_id,),
            ).fetchone()

            if existing is not None:

                require(
                    existing[0] == fingerprint,
                    "Conflicting Telegram update identifier.",
                )

                connection.commit()

                return False

            if update.callback_id is not None:

                existing_callback = connection.execute(
                    """
                    SELECT update_id
                    FROM telegram_updates
                    WHERE callback_id = ?
                    """,
                    (update.callback_id,),
                ).fetchone()

                require(
                    existing_callback is None,
                    "Conflicting Telegram callback identifier.",
                )

            connection.execute(
                """
                INSERT INTO telegram_updates (
                    update_id,
                    update_sha256,
                    callback_id,
                    reserved_at_utc
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    update.update_id,
                    fingerprint,
                    update.callback_id,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )

            connection.commit()

            return True

        except BaseException:

            connection.rollback()

            raise

        finally:

            connection.close()


# ==================================================
# RECEIVER AUTHORIZATION
# ==================================================


def receiver_authorized(
    *,
    authorized=False,
    transport_authenticated=False,
):

    return (
        authorized is True
        and transport_authenticated is True
        and LIVE_RECEIVER_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and c.controls_authorized(authorized=True)
    )


# ==================================================
# GUARDED UPDATE ROUTING
# ==================================================


def _reply_authorized(parsed, *, authorized, transport_authenticated):
    return (
        LIVE_CONTROL_REPLIES_READY is True
        and os.environ.get(CONTROL_REPLY_AUTHORIZATION_ENV) == "true"
        and receiver_authorized(
            authorized=authorized,
            transport_authenticated=transport_authenticated,
        )
        and c.administrator_matches(user_id=parsed.user_id, chat_id=parsed.chat_id)
        and transport.transport_authorized(authorized=True)
        and budget.budget_authorized(authorized=True)
    )


def _send_control_reply(parsed, result, *, authorized, transport_authenticated):
    """Send one bounded confirmation after a durable update reservation.

    This is a direct answer to the authenticated administrator, not an
    unsolicited notification. Never rerun a control on reply failure.
    """
    if parsed.action in (c.ControlAction.REFRESH_USAGE, c.ControlAction.DAILY_REPORT):
        # Those handlers own their own delivery and must not send a second reply.
        return "NOT_REQUESTED", False

    request_started = False
    try:
        if not _reply_authorized(
            parsed,
            authorized=authorized,
            transport_authenticated=transport_authenticated,
        ):
            return "BLOCKED", False

        require(
            type(result) is c.ControlResult and result.action is parsed.action,
            "Invalid control result.",
        )
        require(
            type(result.message) is str and bool(result.message.strip()),
            "Invalid control response.",
        )
        message = "INDIA AIR QUALITY MONITOR\n\n" + result.message
        require(
            len(message.encode("utf-16-le")) // 2 <= 4096,
            "Control confirmation exceeds message limit.",
        )
        payload = transport.build_message_payload(parsed.chat_id, message)

        if not _reply_authorized(
            parsed,
            authorized=authorized,
            transport_authenticated=transport_authenticated,
        ):
            return "BLOCKED", False

        # The transport reserves from its persistent Telegram request budget.
        # The replay ledger already durably reserved this update before control.
        request_started = True
        response = transport.execute_request(
            transport.TelegramMethod.SEND_MESSAGE,
            payload,
            authorized=True,
        )
        if response.status == "SUCCESS" and response.request_attempted is True:
            message_id = (
                response.result.get("message_id")
                if type(response.result) is dict
                else None
            )
            if type(message_id) is int and 0 < message_id <= c.MAX_TELEGRAM_ID:
                return "SENT", True
        if response.request_attempted is False and response.status != "SUCCESS":
            LOGGER.warning("Telegram control confirmation not delivered; no resend.")
            return "NOT_DELIVERED", False
        LOGGER.warning("Telegram control confirmation uncertain; no resend.")
        return "UNCERTAIN", (True if response.request_attempted is True else None)
    except Exception:
        LOGGER.warning("Telegram control confirmation failed; no resend.")
        return ("UNCERTAIN", None) if request_started else ("NOT_DELIVERED", False)


def receive_update(
    update,
    *,
    replay_ledger,
    preferences,
    authorized=False,
    transport_authenticated=False,
):

    if not receiver_authorized(
        authorized=authorized,
        transport_authenticated=transport_authenticated,
    ):

        return ReceiverResult(
            status="BLOCKED",
            message="Live Telegram receiver is disabled.",
        )

    try:

        parsed = parse_update(update)

    except (
        CallbackReceiverError,
        c.TelegramControlError,
        UnicodeError,
    ):

        return ReceiverResult(
            status="INVALID_UPDATE",
            message="Telegram update validation failed.",
        )

    if not c.administrator_matches(
        user_id=parsed.user_id,
        chat_id=parsed.chat_id,
    ):

        return ReceiverResult(
            status="UNAUTHORIZED",
            message="Telegram administrator validation failed.",
        )

    if type(replay_ledger) is not CallbackReplayLedger:

        return ReceiverResult(
            status="LEDGER_ERROR",
            message="Invalid Telegram replay ledger.",
            update_id=parsed.update_id,
        )

    try:

        reserved = replay_ledger.reserve(parsed)

    except Exception:

        return ReceiverResult(
            status="LEDGER_ERROR",
            message="Telegram update reservation failed.",
            update_id=parsed.update_id,
        )

    if reserved is not True:

        return ReceiverResult(
            status="DUPLICATE_BLOCKED",
            message="Telegram update already reserved.",
            update_id=parsed.update_id,
        )

    if not receiver_authorized(
        authorized=authorized,
        transport_authenticated=transport_authenticated,
    ) or not c.administrator_matches(
        user_id=parsed.user_id,
        chat_id=parsed.chat_id,
    ):

        return ReceiverResult(
            status="BLOCKED",
            message="Telegram authorization was revoked.",
            update_id=parsed.update_id,
        )

    try:

        if parsed.action in (
            c.ControlAction.REFRESH_USAGE,
            c.ControlAction.DAILY_REPORT,
        ):

            result = mc.execute_manual_command(
                parsed.action,
                update_id=parsed.update_id,
                preferences=preferences,
                user_id=parsed.user_id,
                chat_id=parsed.chat_id,
                authorized=authorized,
            )
        else:

            result = c.execute_notification_control(
                parsed.action,
                preferences=preferences,
                user_id=parsed.user_id,
                chat_id=parsed.chat_id,
                authorized=authorized,
            )

    except Exception:

        return ReceiverResult(
            status="CONTROL_UNCERTAIN",
            message=(
                "Control outcome could not be confirmed. "
                "Automatic replay is disabled."
            ),
            update_id=parsed.update_id,
        )

    # Delivery errors are separate from the already-applied control. The update
    # stays reserved and can never be replayed just to resend a confirmation.
    reply_status, reply_attempted = _send_control_reply(
        parsed,
        result,
        authorized=authorized,
        transport_authenticated=transport_authenticated,
    )
    return ReceiverResult(
        status=result.status,
        message=result.message,
        update_id=parsed.update_id,
        control_result=result,
        reply_status=reply_status,
        reply_request_attempted=reply_attempted,
    )
