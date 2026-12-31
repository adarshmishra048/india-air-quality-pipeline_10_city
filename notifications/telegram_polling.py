"""Persistent, budget-protected Telegram polling coordinator."""

from __future__ import annotations

import fcntl
import hashlib
import json
import os
import sqlite3
import time

from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from notifications import callback_receiver as receiver
from notifications import controls as controls
from notifications import telegram_transport as transport
from notifications import telegram_budget as budget

from notifications.preferences import NotificationPreferenceStore

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = PROJECT_ROOT / "data" / "metadata" / "telegram_polling" / "state.sqlite3"

LIVE_POLLING_READY = False

AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_POLLING_ENABLED"

SCHEMA_VERSION = 1

MIN_POLL_INTERVAL_SECONDS = 45

MAX_COMMAND_AGE_SECONDS = 300

MAX_CALLBACK_MESSAGE_AGE_SECONDS = 900

MAX_CLOCK_SKEW_SECONDS = 30

MAX_UPDATE_ID = 2**63 - 2


class TelegramPollingError(RuntimeError):
    """Raised when polling cannot safely proceed."""


@dataclass(frozen=True, slots=True)
class PollResult:

    status: str

    received_updates: int = 0

    processed_updates: int = 0

    rejected_updates: int = 0

    acknowledged_callbacks: int = 0

    acknowledgement_failures: int = 0

    next_offset: int | None = None

    manual_review_required: bool = False

    automatic_retry_enabled: bool = False

    automatic_resume_enabled: bool = False


# ==================================================
# DATABASE SCHEMA
# ==================================================


STATE_SQL = """
CREATE TABLE polling_state (
    singleton INTEGER PRIMARY KEY
        CHECK (singleton = 1),

    bot_id TEXT NOT NULL,

    next_offset INTEGER
        CHECK (next_offset >= 0),

    last_poll_started INTEGER NOT NULL
        CHECK (last_poll_started >= 0),

    pending_update_id INTEGER
        CHECK (pending_update_id >= 0)
) STRICT
"""


OUTCOME_SQL = """
CREATE TABLE polling_outcomes (
    update_id INTEGER PRIMARY KEY
        CHECK (update_id >= 0),

    update_sha256 TEXT NOT NULL
        CHECK (length(update_sha256) = 64),

    status TEXT NOT NULL,

    completed_at INTEGER NOT NULL
        CHECK (completed_at > 0)
) STRICT
"""


UPDATE_TRIGGER_SQL = """
CREATE TRIGGER polling_outcomes_no_update
BEFORE UPDATE ON polling_outcomes
BEGIN
    SELECT RAISE(ABORT, 'Immutable polling outcome');
END
"""


DELETE_TRIGGER_SQL = """
CREATE TRIGGER polling_outcomes_no_delete
BEFORE DELETE ON polling_outcomes
BEGIN
    SELECT RAISE(ABORT, 'Immutable polling outcome');
END
"""


EXPECTED_SCHEMA = {
    ("table", "polling_state"): STATE_SQL,
    ("table", "polling_outcomes"): OUTCOME_SQL,
    (
        "trigger",
        "polling_outcomes_no_update",
    ): UPDATE_TRIGGER_SQL,
    (
        "trigger",
        "polling_outcomes_no_delete",
    ): DELETE_TRIGGER_SQL,
}


TERMINAL_STATUSES = frozenset(
    {
        "APPLIED",
        "UNCHANGED",
        "INVALID_UPDATE",
        "UNAUTHORIZED",
        "STALE_UPDATE",
        "NOT_IMPLEMENTED",
    }
)


# ==================================================
# VALIDATION AND AUTHORIZATION
# ==================================================


def require(condition, message):

    if not condition:

        raise TelegramPollingError(message)


def now_seconds():

    return int(time.time())


def normalize_sql(value):

    return " ".join(value.strip().rstrip(";").split())


def configured_bot_id():

    token = transport.validate_token(os.environ.get(transport.TOKEN_ENV))

    return token.split(":", 1)[0]


def polling_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_POLLING_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and transport.transport_authorized(authorized=True)
        and budget.budget_authorized(authorized=True)
        and receiver.receiver_authorized(
            authorized=True,
            transport_authenticated=True,
        )
    )


def validate_update_id(value):

    require(
        type(value) is int and 0 <= value <= MAX_UPDATE_ID,
        "Invalid polling update identifier.",
    )

    return value


def update_digest(update):

    require(
        type(update) is dict,
        "Invalid polling update object.",
    )

    try:

        payload = json.dumps(
            update,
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

        raise TelegramPollingError("Invalid polling update encoding.") from None

    require(
        0 < len(payload) <= transport.MAX_RESPONSE_BYTES,
        "Invalid polling update size.",
    )

    return hashlib.sha256(payload).hexdigest()


def update_is_fresh(update, *, observed_at=None):

    if observed_at is None:

        observed_at = now_seconds()

    if "callback_query" in update:

        callback = update["callback_query"]

        if type(callback) is not dict:

            return False

        message = callback.get("message")

        maximum_age = MAX_CALLBACK_MESSAGE_AGE_SECONDS

    else:

        message = update.get("message")

        maximum_age = MAX_COMMAND_AGE_SECONDS

    if type(message) is not dict:

        return False

    timestamp = message.get("date")

    if type(timestamp) is not int or timestamp <= 0:

        return False

    age = observed_at - timestamp

    return -MAX_CLOCK_SKEW_SECONDS <= age <= maximum_age


# ==================================================
# SCHEMA VALIDATION
# ==================================================


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported polling schema version.",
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
        "Unexpected polling database schema.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "Polling database integrity check failed.",
    )


# ==================================================
# PERSISTENT POLLING STATE
# ==================================================


class PollingStateStore:

    def __init__(self, path=DEFAULT_PATH):

        self.path = Path(path).absolute()

        self.lock_path = self.path.with_suffix(".lock")

    @contextmanager
    def exclusive_poll(self):

        validate_path(self.lock_path)

        descriptor = os.open(
            self.lock_path,
            os.O_RDWR | os.O_NOFOLLOW,
        )

        try:

            try:

                fcntl.flock(
                    descriptor,
                    fcntl.LOCK_EX | fcntl.LOCK_NB,
                )

            except BlockingIOError:

                raise TelegramPollingError(
                    "Another polling process is active."
                ) from None

            yield

        finally:

            os.close(descriptor)

    @contextmanager
    def _transaction(
        self,
        *,
        write=False,
        initialize=False,
    ):

        require(
            not initialize or write,
            "Polling initialization requires write access.",
        )

        if initialize:

            prepare_file(self.path)

        validate_path(self.path)

        mode = "rw" if write else "ro"

        connection = sqlite3.connect(
            self.path.as_uri() + "?mode=" + mode,
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            connection.execute("PRAGMA recursive_triggers=ON")

            if write:

                connection.execute("PRAGMA synchronous=FULL")

                connection.execute("BEGIN IMMEDIATE")

            else:

                connection.execute("PRAGMA query_only=ON")

                connection.execute("BEGIN")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if initialize and version == 0:

                objects = connection.execute("""
                    SELECT name
                    FROM sqlite_schema
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                require(
                    not objects,
                    "Unexpected uninitialized polling database.",
                )

                for statement in EXPECTED_SCHEMA.values():

                    connection.execute(statement)

                connection.execute(
                    """
                    INSERT INTO polling_state (
                        singleton,
                        bot_id,
                        next_offset,
                        last_poll_started,
                        pending_update_id
                    )
                    VALUES (1, ?, NULL, 0, NULL)
                    """,
                    (configured_bot_id(),),
                )

                connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

            validate_schema(connection)

            self._read_state(connection)

            yield connection

            connection.commit()

        except BaseException:

            connection.rollback()

            raise

        finally:

            connection.close()

    def initialize(self):

        prepare_file(self.lock_path)

        with self.exclusive_poll():

            with self._transaction(
                write=True,
                initialize=True,
            ):

                pass

    def _read_state(self, connection):

        rows = connection.execute("""
            SELECT
                bot_id,
                next_offset,
                last_poll_started,
                pending_update_id
            FROM polling_state
            """).fetchall()

        require(
            len(rows) == 1,
            "Invalid polling state singleton.",
        )

        bot_id, offset, last_poll, pending = rows[0]

        require(
            bot_id == configured_bot_id(),
            "Polling state belongs to another bot.",
        )

        if offset is not None:

            require(
                type(offset) is int and 0 <= offset <= MAX_UPDATE_ID + 1,
                "Invalid persistent polling offset.",
            )

        if pending is not None:

            validate_update_id(pending)

            require(
                offset is None or pending >= offset,
                "Pending update precedes polling offset.",
            )

        require(
            type(last_poll) is int and 0 <= last_poll <= now_seconds(),
            "Invalid polling timestamp or clock rollback.",
        )

        latest = connection.execute("""
            SELECT MAX(update_id)
            FROM polling_outcomes
            """).fetchone()[0]

        if latest is None:

            require(
                offset is None,
                "Polling offset has no outcome evidence.",
            )

        else:

            require(
                offset == latest + 1,
                "Polling offset does not match outcome evidence.",
            )

        return {
            "bot_id": bot_id,
            "next_offset": offset,
            "last_poll_started": last_poll,
            "pending_update_id": pending,
        }

    def snapshot(self):

        with self._transaction() as connection:

            return self._read_state(connection)

    def begin_poll(self, *, authorized=False):

        require(
            polling_authorized(authorized=authorized),
            "Polling authorization is disabled.",
        )

        with self._transaction(write=True) as connection:

            state = self._read_state(connection)

            require(
                state["pending_update_id"] is None,
                "Unresolved Telegram update requires review.",
            )

            now = now_seconds()

            last = state["last_poll_started"]

            if last != 0:

                if now - last < MIN_POLL_INTERVAL_SECONDS:

                    return False

            connection.execute(
                """
                UPDATE polling_state
                SET last_poll_started = ?
                WHERE singleton = 1
                """,
                (now,),
            )

            return True

    def begin_update(
        self,
        update_id,
        *,
        authorized=False,
    ):

        validate_update_id(update_id)

        require(
            polling_authorized(authorized=authorized),
            "Polling authorization is disabled.",
        )

        with self._transaction(write=True) as connection:

            state = self._read_state(connection)

            require(
                state["pending_update_id"] is None,
                "Another update requires review.",
            )

            offset = state["next_offset"]

            require(
                offset is None or update_id >= offset,
                "Update precedes persistent polling offset.",
            )

            connection.execute(
                """
                UPDATE polling_state
                SET pending_update_id = ?
                WHERE singleton = 1
                """,
                (update_id,),
            )

    def complete_update(
        self,
        update,
        status,
    ):

        update_id = validate_update_id(update.get("update_id"))

        require(
            status in TERMINAL_STATUSES,
            "Update outcome requires manual review.",
        )

        digest = update_digest(update)

        with self._transaction(write=True) as connection:

            state = self._read_state(connection)

            require(
                state["pending_update_id"] == update_id,
                "Polling outcome does not match pending update.",
            )

            connection.execute(
                """
                INSERT INTO polling_outcomes (
                    update_id,
                    update_sha256,
                    status,
                    completed_at
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    update_id,
                    digest,
                    status,
                    now_seconds(),
                ),
            )

            connection.execute(
                """
                UPDATE polling_state
                SET
                    next_offset = ?,
                    pending_update_id = NULL
                WHERE singleton = 1
                """,
                (update_id + 1,),
            )


# ==================================================
# CALLBACK ACKNOWLEDGEMENTS
# ==================================================


ACKNOWLEDGEMENT_TEXT = {
    "APPLIED": "Control applied.",
    "UNCHANGED": "Already in the requested state.",
    "STALE_UPDATE": ("This control has expired. " "Use a recent report or a command."),
    "NOT_IMPLEMENTED": ("This control is not available yet."),
}


def acknowledge_callback(
    parsed_update,
    status,
    *,
    authorized=False,
):

    if parsed_update.callback_id is None:

        return False

    if status not in ACKNOWLEDGEMENT_TEXT:

        return False

    if not polling_authorized(authorized=authorized):

        return False

    if not controls.administrator_matches(
        user_id=parsed_update.user_id,
        chat_id=parsed_update.chat_id,
    ):

        return False

    payload = transport.build_callback_payload(
        parsed_update.callback_id,
        text=ACKNOWLEDGEMENT_TEXT[status],
    )

    result = transport.execute_request(
        transport.TelegramMethod.ANSWER_CALLBACK,
        payload,
        authorized=True,
    )

    return result.status == "SUCCESS" and result.result is True


# ==================================================
# SINGLE POLLING CYCLE
# ==================================================


def poll_once(
    *,
    state_store,
    replay_ledger,
    preferences,
    authorized=False,
):

    if not polling_authorized(authorized=authorized):

        return PollResult(
            status="BLOCKED",
        )

    require(
        type(state_store) is PollingStateStore,
        "Invalid polling state store.",
    )

    require(
        type(replay_ledger) is receiver.CallbackReplayLedger,
        "Invalid callback replay ledger.",
    )

    require(
        type(preferences) is NotificationPreferenceStore,
        "Invalid notification preference store.",
    )

    received = 0

    processed = 0

    rejected = 0

    acknowledged = 0

    acknowledgement_failures = 0

    offset = None

    pending = False

    try:

        with state_store.exclusive_poll():

            state = state_store.snapshot()

            offset = state["next_offset"]

            if state["pending_update_id"] is not None:

                return PollResult(
                    status="MANUAL_REVIEW_REQUIRED",
                    next_offset=offset,
                    manual_review_required=True,
                )

            if not state_store.begin_poll(authorized=authorized):

                return PollResult(
                    status="RATE_LIMITED",
                    next_offset=offset,
                )

            payload = transport.build_poll_payload(
                offset=offset,
            )

            response = transport.execute_request(
                transport.TelegramMethod.GET_UPDATES,
                payload,
                authorized=True,
            )

            if response.status != "SUCCESS":

                return PollResult(
                    status=response.status,
                    next_offset=offset,
                    manual_review_required=(response.status == "REQUEST_UNCERTAIN"),
                )

            updates = response.result

            require(
                type(updates) is list
                and len(updates) <= transport.MAX_UPDATES_PER_REQUEST,
                "Invalid authenticated update batch.",
            )

            received = len(updates)

            for update in updates:

                if not polling_authorized(authorized=authorized):

                    return PollResult(
                        status="BLOCKED",
                        received_updates=received,
                        processed_updates=processed,
                        rejected_updates=rejected,
                        acknowledged_callbacks=acknowledged,
                        acknowledgement_failures=(acknowledgement_failures),
                        next_offset=offset,
                    )

                update_id = validate_update_id(update.get("update_id"))

                update_digest(update)

                state_store.begin_update(
                    update_id,
                    authorized=authorized,
                )

                pending = True

                parsed = None

                try:

                    parsed = receiver.parse_update(update)

                except (
                    receiver.CallbackReceiverError,
                    controls.TelegramControlError,
                    UnicodeError,
                ):

                    status = "INVALID_UPDATE"

                else:

                    if not controls.administrator_matches(
                        user_id=parsed.user_id,
                        chat_id=parsed.chat_id,
                    ):

                        status = "UNAUTHORIZED"

                    elif not update_is_fresh(update):

                        status = "STALE_UPDATE"

                    else:

                        outcome = receiver.receive_update(
                            update,
                            replay_ledger=replay_ledger,
                            preferences=preferences,
                            authorized=True,
                            transport_authenticated=True,
                        )

                        status = outcome.status

                if status not in TERMINAL_STATUSES:

                    return PollResult(
                        status="MANUAL_REVIEW_REQUIRED",
                        received_updates=received,
                        processed_updates=processed,
                        rejected_updates=rejected,
                        acknowledged_callbacks=acknowledged,
                        acknowledgement_failures=(acknowledgement_failures),
                        next_offset=offset,
                        manual_review_required=True,
                    )

                state_store.complete_update(
                    update,
                    status,
                )

                pending = False

                offset = update_id + 1

                if status in {
                    "APPLIED",
                    "UNCHANGED",
                }:

                    processed += 1

                else:

                    rejected += 1

                if (
                    parsed is not None
                    and parsed.callback_id is not None
                    and status in ACKNOWLEDGEMENT_TEXT
                ):

                    try:

                        confirmed = acknowledge_callback(
                            parsed,
                            status,
                            authorized=authorized,
                        )

                    except Exception:

                        confirmed = False

                    if confirmed:

                        acknowledged += 1

                    else:

                        acknowledgement_failures += 1

            return PollResult(
                status="COMPLETED",
                received_updates=received,
                processed_updates=processed,
                rejected_updates=rejected,
                acknowledged_callbacks=acknowledged,
                acknowledgement_failures=(acknowledgement_failures),
                next_offset=offset,
            )

    except Exception:

        return PollResult(
            status=("MANUAL_REVIEW_REQUIRED" if pending else "POLLING_ERROR"),
            received_updates=received,
            processed_updates=processed,
            rejected_updates=rejected,
            acknowledged_callbacks=acknowledged,
            acknowledgement_failures=(acknowledgement_failures),
            next_offset=offset,
            manual_review_required=pending,
        )
