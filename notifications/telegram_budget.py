"""Persistent request budget protection for Telegram API operations."""

from __future__ import annotations

import os
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from notifications import telegram_transport as t

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "telegram_request_ledger" / "usage.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_BUDGET_READY = False

AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_BUDGET_ENABLED"

DAILY_LIMITS = {
    t.TelegramMethod.GET_UPDATES: 2400,
    t.TelegramMethod.ANSWER_CALLBACK: 300,
    t.TelegramMethod.SEND_MESSAGE: 300,
}

MONTHLY_LIMITS = {method: limit * 31 for method, limit in DAILY_LIMITS.items()}


class TelegramBudgetError(RuntimeError):
    """Raised when Telegram budget validation fails."""


# ==================================================
# DATABASE SCHEMA
# ==================================================


TABLE_SQL = """
CREATE TABLE telegram_request_reservations (
    reservation_id INTEGER PRIMARY KEY,

    method TEXT NOT NULL
        CHECK (
            method IN (
                'getUpdates',
                'answerCallbackQuery',
                'sendMessage'
            )
        ),

    utc_day TEXT NOT NULL,

    utc_month TEXT NOT NULL,

    reserved_at_utc TEXT NOT NULL
) STRICT
"""


INDEX_SQL = """
CREATE INDEX telegram_request_period_index
ON telegram_request_reservations (
    utc_month,
    utc_day,
    method
)
"""


UPDATE_TRIGGER_SQL = """
CREATE TRIGGER telegram_reservations_no_update
BEFORE UPDATE ON telegram_request_reservations
BEGIN
    SELECT RAISE(ABORT, 'Immutable request reservation');
END
"""


DELETE_TRIGGER_SQL = """
CREATE TRIGGER telegram_reservations_no_delete
BEFORE DELETE ON telegram_request_reservations
BEGIN
    SELECT RAISE(ABORT, 'Immutable request reservation');
END
"""


EXPECTED_SCHEMA = {
    (
        "table",
        "telegram_request_reservations",
    ): TABLE_SQL,
    (
        "index",
        "telegram_request_period_index",
    ): INDEX_SQL,
    (
        "trigger",
        "telegram_reservations_no_update",
    ): UPDATE_TRIGGER_SQL,
    (
        "trigger",
        "telegram_reservations_no_delete",
    ): DELETE_TRIGGER_SQL,
}


# ==================================================
# VALIDATION HELPERS
# ==================================================


def require(condition, message):

    if not condition:

        raise TelegramBudgetError(message)


def validate_limits():

    methods = set(t.TelegramMethod)

    require(
        set(DAILY_LIMITS) == methods,
        "Invalid daily Telegram budget categories.",
    )

    require(
        set(MONTHLY_LIMITS) == methods,
        "Invalid monthly Telegram budget categories.",
    )

    for method in methods:

        daily = DAILY_LIMITS[method]

        monthly = MONTHLY_LIMITS[method]

        require(
            type(daily) is int and type(monthly) is int and 0 < daily <= monthly,
            "Invalid Telegram request limits.",
        )

    require(
        sum(DAILY_LIMITS.values()) == t.DAILY_REQUEST_LIMIT,
        "Daily Telegram budget allocation mismatch.",
    )

    require(
        sum(MONTHLY_LIMITS.values()) == t.MONTHLY_REQUEST_LIMIT,
        "Monthly Telegram budget allocation mismatch.",
    )


def normalize_sql(value):

    require(
        type(value) is str,
        "Invalid Telegram ledger schema.",
    )

    return " ".join(value.strip().rstrip(";").split())


def current_period():

    now = datetime.now(timezone.utc)

    return (
        now.date().isoformat(),
        now.strftime("%Y-%m"),
        now.isoformat(),
    )


def budget_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_BUDGET_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and t.transport_authorized(authorized=True)
    )


# ==================================================
# SCHEMA AND STORED DATA VALIDATION
# ==================================================


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported Telegram ledger schema version.",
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
        "Unexpected Telegram ledger schema.",
    )

    integrity = connection.execute("PRAGMA quick_check").fetchall()

    require(
        integrity == [("ok",)],
        "Telegram ledger integrity check failed.",
    )


def validate_stored_periods(connection, observed_at):

    invalid = connection.execute(
        """
        SELECT reservation_id
        FROM telegram_request_reservations
        WHERE
            length(utc_day) != 10
            OR length(utc_month) != 7
            OR utc_month != substr(utc_day, 1, 7)
            OR utc_day != substr(reserved_at_utc, 1, 10)
            OR length(reserved_at_utc) < 25
            OR substr(reserved_at_utc, -6) != '+00:00'
            OR julianday(reserved_at_utc) IS NULL
            OR julianday(reserved_at_utc) > julianday(?)
        LIMIT 1
        """,
        (observed_at,),
    ).fetchone()

    require(
        invalid is None,
        "Invalid stored Telegram reservation period.",
    )


# ==================================================
# PERSISTENT BUDGET LEDGER
# ==================================================


class TelegramRequestLedger:

    def __init__(self, path=DEFAULT_PATH):

        self.path = Path(path).absolute()

    @contextmanager
    def _transaction(
        self,
        *,
        write=False,
        initialize=False,
    ):

        validate_limits()

        require(
            not initialize or write,
            "Ledger initialization requires write access.",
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
                    "Unexpected uninitialized ledger contents.",
                )

                for statement in EXPECTED_SCHEMA.values():

                    connection.execute(statement)

                connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

            validate_schema(connection)

            yield connection

            connection.commit()

        except BaseException:

            connection.rollback()

            raise

        finally:

            connection.close()

    def initialize(self):

        with self._transaction(
            write=True,
            initialize=True,
        ):

            pass

    def _usage(
        self,
        connection,
        *,
        utc_day,
        utc_month,
    ):

        daily = {method.value: 0 for method in t.TelegramMethod}

        monthly = daily.copy()

        daily_rows = connection.execute(
            """
            SELECT method, COUNT(*)
            FROM telegram_request_reservations
            WHERE utc_month = ?
              AND utc_day = ?
            GROUP BY method
            """,
            (utc_month, utc_day),
        ).fetchall()

        monthly_rows = connection.execute(
            """
            SELECT method, COUNT(*)
            FROM telegram_request_reservations
            WHERE utc_month = ?
            GROUP BY method
            """,
            (utc_month,),
        ).fetchall()

        for method, count in daily_rows:

            require(
                method in daily and type(count) is int and count >= 0,
                "Invalid daily Telegram usage.",
            )

            daily[method] = count

        for method, count in monthly_rows:

            require(
                method in monthly and type(count) is int and count >= 0,
                "Invalid monthly Telegram usage.",
            )

            monthly[method] = count

        for method in t.TelegramMethod:

            name = method.value

            require(
                daily[name] <= DAILY_LIMITS[method],
                "Stored daily Telegram budget exceeded.",
            )

            require(
                monthly[name] <= MONTHLY_LIMITS[method],
                "Stored monthly Telegram budget exceeded.",
            )

            require(
                daily[name] <= monthly[name],
                "Inconsistent Telegram budget usage.",
            )

        require(
            sum(daily.values()) <= t.DAILY_REQUEST_LIMIT,
            "Stored total daily Telegram budget exceeded.",
        )

        require(
            sum(monthly.values()) <= t.MONTHLY_REQUEST_LIMIT,
            "Stored total monthly Telegram budget exceeded.",
        )

        return daily, monthly

    def reserve(
        self,
        method,
        *,
        authorized=False,
    ):

        t.validate_method(method)

        require(
            budget_authorized(authorized=authorized),
            "Telegram budget reservation is disabled.",
        )

        with self._transaction(write=True) as connection:

            utc_day, utc_month, observed_at = current_period()

            validate_stored_periods(
                connection,
                observed_at,
            )

            daily, monthly = self._usage(
                connection,
                utc_day=utc_day,
                utc_month=utc_month,
            )

            name = method.value

            require(
                daily[name] < DAILY_LIMITS[method],
                "Daily Telegram category budget exhausted.",
            )

            require(
                monthly[name] < MONTHLY_LIMITS[method],
                "Monthly Telegram category budget exhausted.",
            )

            require(
                sum(daily.values()) < t.DAILY_REQUEST_LIMIT,
                "Total daily Telegram budget exhausted.",
            )

            require(
                sum(monthly.values()) < t.MONTHLY_REQUEST_LIMIT,
                "Total monthly Telegram budget exhausted.",
            )

            require(
                budget_authorized(authorized=authorized),
                "Telegram budget authorization was revoked.",
            )

            connection.execute(
                """
                INSERT INTO telegram_request_reservations (
                    method,
                    utc_day,
                    utc_month,
                    reserved_at_utc
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    name,
                    utc_day,
                    utc_month,
                    observed_at,
                ),
            )

        return True

    def snapshot(self):

        with self._transaction() as connection:

            utc_day, utc_month, observed_at = current_period()

            validate_stored_periods(
                connection,
                observed_at,
            )

            daily, monthly = self._usage(
                connection,
                utc_day=utc_day,
                utc_month=utc_month,
            )

            categories = {}

            for method in t.TelegramMethod:

                name = method.value

                daily_limit = DAILY_LIMITS[method]

                monthly_limit = MONTHLY_LIMITS[method]

                daily_remaining = daily_limit - daily[name]

                monthly_remaining = monthly_limit - monthly[name]

                categories[name] = {
                    "daily_reserved": daily[name],
                    "daily_limit": daily_limit,
                    "daily_remaining": daily_remaining,
                    "monthly_reserved": monthly[name],
                    "monthly_limit": monthly_limit,
                    "monthly_remaining": monthly_remaining,
                    "effective_remaining": min(
                        daily_remaining,
                        monthly_remaining,
                    ),
                }

            daily_total = sum(daily.values())

            monthly_total = sum(monthly.values())

            return {
                "schema_version": SCHEMA_VERSION,
                "utc_day": utc_day,
                "utc_month": utc_month,
                "observed_at_utc": observed_at,
                "daily_reserved": daily_total,
                "daily_limit": t.DAILY_REQUEST_LIMIT,
                "daily_remaining": (t.DAILY_REQUEST_LIMIT - daily_total),
                "monthly_reserved": monthly_total,
                "monthly_limit": t.MONTHLY_REQUEST_LIMIT,
                "monthly_remaining": (t.MONTHLY_REQUEST_LIMIT - monthly_total),
                "categories": categories,
                "automatic_retry_enabled": False,
                "automatic_refund_enabled": False,
                "provider_billing_verified": False,
            }
