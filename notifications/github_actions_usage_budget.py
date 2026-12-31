"""Persistent request budget for GitHub Actions billing collection."""

from __future__ import annotations

import os
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "github_actions_usage_ledger" / "usage.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_BUDGET_READY = False

AUTHORIZATION_ENV = "PIPELINE_GITHUB_USAGE_BUDGET_ENABLED"

DAILY_REQUEST_LIMIT = 25

MONTHLY_REQUEST_LIMIT = 775

MIN_REQUEST_INTERVAL_SECONDS = 60


# ==================================================
# DATABASE SCHEMA
# ==================================================

SCHEMA_STATEMENTS = (
    """
    CREATE TABLE request_reservations (
        reservation_id INTEGER PRIMARY KEY,
        utc_day TEXT NOT NULL,
        utc_month TEXT NOT NULL,
        reserved_at_utc TEXT NOT NULL,
        request_type TEXT NOT NULL
            CHECK (request_type = 'billing_usage')
    ) STRICT
    """,
    """
    CREATE INDEX request_reservations_period_idx
    ON request_reservations (
        utc_month,
        utc_day
    )
    """,
    """
    CREATE TRIGGER request_reservations_no_update
    BEFORE UPDATE ON request_reservations
    BEGIN
        SELECT RAISE(
            ABORT,
            'Request reservations are immutable'
        );
    END
    """,
    """
    CREATE TRIGGER request_reservations_no_delete
    BEFORE DELETE ON request_reservations
    BEGIN
        SELECT RAISE(
            ABORT,
            'Request reservations are immutable'
        );
    END
    """,
)


# ==================================================
# ERRORS AND AUTHORIZATION
# ==================================================


class GitHubUsageBudgetError(RuntimeError):
    pass


def require(condition, message):

    if not condition:
        raise GitHubUsageBudgetError(message)


def budget_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_BUDGET_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


def validate_limits():

    require(
        type(DAILY_REQUEST_LIMIT) is int and 1 <= DAILY_REQUEST_LIMIT <= 25,
        "Invalid daily GitHub request limit.",
    )

    require(
        type(MONTHLY_REQUEST_LIMIT) is int
        and DAILY_REQUEST_LIMIT <= MONTHLY_REQUEST_LIMIT <= DAILY_REQUEST_LIMIT * 31,
        "Invalid monthly GitHub request limit.",
    )

    require(
        type(MIN_REQUEST_INTERVAL_SECONDS) is int
        and 60 <= MIN_REQUEST_INTERVAL_SECONDS <= 3600,
        "Invalid GitHub request pacing.",
    )


# ==================================================
# TIMESTAMP VALIDATION
# ==================================================


def utc_now():

    return datetime.now(timezone.utc)


def parse_timestamp(value):

    require(
        type(value) is str and 0 < len(value) <= 64,
        "Invalid reservation timestamp.",
    )

    try:

        parsed = datetime.fromisoformat(value)

    except ValueError:

        raise GitHubUsageBudgetError("Invalid reservation timestamp.") from None

    require(
        parsed.tzinfo is not None
        and parsed.utcoffset() == timezone.utc.utcoffset(None),
        "Reservation timestamp must be UTC.",
    )

    require(
        parsed.isoformat() == value,
        "Noncanonical reservation timestamp.",
    )

    return parsed


def current_period():

    now = utc_now()

    return {
        "utc_day": now.date().isoformat(),
        "utc_month": now.strftime("%Y-%m"),
        "observed_at_utc": now.isoformat(),
    }


# ==================================================
# DATABASE VALIDATION
# ==================================================


def normalize_sql(value):

    return " ".join(value.strip().rstrip(";").split()).lower()


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unexpected GitHub budget schema version.",
    )

    actual = {normalize_sql(sql) for (sql,) in connection.execute("""
            SELECT sql
            FROM sqlite_master
            WHERE name NOT LIKE 'sqlite_%'
            """) if sql is not None}

    expected = {normalize_sql(statement) for statement in SCHEMA_STATEMENTS}

    require(
        actual == expected,
        "GitHub budget schema mismatch.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "GitHub budget database integrity failure.",
    )


def validate_stored_reservations(
    connection,
    *,
    observed_at,
):

    now = parse_timestamp(observed_at)

    previous = None

    daily_counts = {}

    monthly_counts = {}

    rows = connection.execute("""
        SELECT utc_day,
               utc_month,
               reserved_at_utc,
               request_type
        FROM request_reservations
        ORDER BY reservation_id
        """)

    for day, month, timestamp, request_type in rows:

        reserved = parse_timestamp(timestamp)

        require(
            day == reserved.date().isoformat()
            and month == reserved.strftime("%Y-%m")
            and reserved <= now
            and request_type == "billing_usage",
            "Invalid stored GitHub reservation.",
        )

        if previous is not None:

            elapsed = (reserved - previous).total_seconds()

            require(
                elapsed >= MIN_REQUEST_INTERVAL_SECONDS,
                "Invalid stored reservation pacing.",
            )

        previous = reserved

        daily_counts[day] = daily_counts.get(day, 0) + 1

        monthly_counts[month] = monthly_counts.get(month, 0) + 1

        require(
            daily_counts[day] <= DAILY_REQUEST_LIMIT
            and monthly_counts[month] <= MONTHLY_REQUEST_LIMIT,
            "Stored request budget exceeded.",
        )

    return previous


# ==================================================
# PERSISTENT REQUEST LEDGER
# ==================================================


class GitHubUsageRequestLedger:

    def __init__(self, path=DEFAULT_PATH):

        self.path = Path(path)

    @contextmanager
    def _transaction(
        self,
        *,
        write=False,
        initialize=False,
    ):

        validate_limits()

        if initialize:
            prepare_file(self.path)

        validate_path(self.path)

        mode = "rw" if write else "ro"

        connection = sqlite3.connect(
            f"{self.path.absolute().as_uri()}?mode={mode}",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            connection.execute("PRAGMA recursive_triggers = ON")

            if write:

                connection.execute("PRAGMA synchronous = FULL")

                connection.execute("BEGIN IMMEDIATE")

            else:

                connection.execute("PRAGMA query_only = ON")

                connection.execute("BEGIN")

            if initialize:

                version = connection.execute("PRAGMA user_version").fetchone()[0]

                objects = connection.execute("""
                    SELECT name
                    FROM sqlite_master
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                if version == 0 and not objects:

                    for statement in SCHEMA_STATEMENTS:

                        connection.execute(statement)

                    connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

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

        return True

    def _usage(
        self,
        connection,
        *,
        day,
        month,
    ):

        daily = connection.execute(
            """
            SELECT COUNT(*)
            FROM request_reservations
            WHERE utc_day = ?
            """,
            (day,),
        ).fetchone()[0]

        monthly = connection.execute(
            """
            SELECT COUNT(*)
            FROM request_reservations
            WHERE utc_month = ?
            """,
            (month,),
        ).fetchone()[0]

        require(
            0 <= daily <= DAILY_REQUEST_LIMIT
            and daily <= monthly <= MONTHLY_REQUEST_LIMIT,
            "Invalid GitHub budget counters.",
        )

        return {
            "daily_used": daily,
            "daily_limit": DAILY_REQUEST_LIMIT,
            "daily_remaining": (DAILY_REQUEST_LIMIT - daily),
            "monthly_used": monthly,
            "monthly_limit": MONTHLY_REQUEST_LIMIT,
            "monthly_remaining": (MONTHLY_REQUEST_LIMIT - monthly),
        }

    def reserve(
        self,
        *,
        authorized=False,
    ):

        require(
            budget_authorized(
                authorized=authorized,
            ),
            "GitHub request reservation is disabled.",
        )

        with self._transaction(
            write=True,
        ) as connection:

            period = current_period()

            previous = validate_stored_reservations(
                connection,
                observed_at=(period["observed_at_utc"]),
            )

            now = parse_timestamp(period["observed_at_utc"])

            if previous is not None:

                elapsed = (now - previous).total_seconds()

                require(
                    elapsed >= MIN_REQUEST_INTERVAL_SECONDS,
                    "GitHub request pacing limit reached.",
                )

            usage = self._usage(
                connection,
                day=period["utc_day"],
                month=period["utc_month"],
            )

            require(
                usage["daily_remaining"] > 0,
                "Daily GitHub request budget exhausted.",
            )

            require(
                usage["monthly_remaining"] > 0,
                "Monthly GitHub request budget exhausted.",
            )

            require(
                budget_authorized(
                    authorized=authorized,
                ),
                "GitHub request authorization revoked.",
            )

            cursor = connection.execute(
                """
                INSERT INTO request_reservations (
                    utc_day,
                    utc_month,
                    reserved_at_utc,
                    request_type
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    period["utc_day"],
                    period["utc_month"],
                    period["observed_at_utc"],
                    "billing_usage",
                ),
            )

            updated = self._usage(
                connection,
                day=period["utc_day"],
                month=period["utc_month"],
            )

            return {
                "schema_version": SCHEMA_VERSION,
                "provider": "github_actions",
                "status": "RESERVED",
                "reservation_id": cursor.lastrowid,
                "reserved_at_utc": (period["observed_at_utc"]),
                "utc_day": period["utc_day"],
                "utc_month": period["utc_month"],
                **updated,
                "request_performed": False,
                "provider_quota_verified": False,
                "provider_billing_verified": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
                "automatic_refund_enabled": False,
            }

    def snapshot(self):

        with self._transaction() as connection:

            period = current_period()

            validate_stored_reservations(
                connection,
                observed_at=(period["observed_at_utc"]),
            )

            usage = self._usage(
                connection,
                day=period["utc_day"],
                month=period["utc_month"],
            )

            return {
                "schema_version": SCHEMA_VERSION,
                "provider": "github_actions",
                "utc_day": period["utc_day"],
                "utc_month": period["utc_month"],
                "observed_at_utc": (period["observed_at_utc"]),
                **usage,
                "minimum_request_interval_seconds": (MIN_REQUEST_INTERVAL_SECONDS),
                "provider_quota_verified": False,
                "provider_billing_verified": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
                "automatic_refund_enabled": False,
            }
