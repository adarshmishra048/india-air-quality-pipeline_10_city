"""Persistent request budget for Supabase Management API usage collection."""

from __future__ import annotations

import os
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from types import MappingProxyType

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "supabase_usage_ledger" / "usage.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_BUDGET_READY = False

AUTHORIZATION_ENV = "PIPELINE_SUPABASE_USAGE_BUDGET_ENABLED"


class UsageRequestCategory(str, Enum):

    CATALOG = "catalog"
    USAGE = "usage"


DAILY_LIMITS = MappingProxyType(
    {
        UsageRequestCategory.CATALOG: 1,
        UsageRequestCategory.USAGE: 240,
    }
)

MONTHLY_LIMITS = MappingProxyType(
    {category: limit * 31 for category, limit in DAILY_LIMITS.items()}
)

DAILY_REQUEST_LIMIT = 241
MONTHLY_REQUEST_LIMIT = 7471
MIN_REQUEST_INTERVAL_SECONDS = 2


class SupabaseUsageBudgetError(RuntimeError):
    """Raised when usage budget validation fails."""


# ==================================================
# DATABASE SCHEMA
# ==================================================


TABLE_SQL = """
CREATE TABLE supabase_usage_reservations (
    reservation_id INTEGER PRIMARY KEY,

    category TEXT NOT NULL
        CHECK (category IN ('catalog', 'usage')),

    utc_day TEXT NOT NULL,

    utc_month TEXT NOT NULL,

    reserved_at_utc TEXT NOT NULL
) STRICT
"""


INDEX_SQL = """
CREATE INDEX supabase_usage_period_index
ON supabase_usage_reservations (
    utc_month,
    utc_day,
    category
)
"""


UPDATE_TRIGGER_SQL = """
CREATE TRIGGER supabase_usage_no_update
BEFORE UPDATE ON supabase_usage_reservations
BEGIN
    SELECT RAISE(ABORT, 'Immutable usage reservation');
END
"""


DELETE_TRIGGER_SQL = """
CREATE TRIGGER supabase_usage_no_delete
BEFORE DELETE ON supabase_usage_reservations
BEGIN
    SELECT RAISE(ABORT, 'Immutable usage reservation');
END
"""


EXPECTED_SCHEMA = {
    (
        "table",
        "supabase_usage_reservations",
    ): TABLE_SQL,
    (
        "index",
        "supabase_usage_period_index",
    ): INDEX_SQL,
    (
        "trigger",
        "supabase_usage_no_update",
    ): UPDATE_TRIGGER_SQL,
    (
        "trigger",
        "supabase_usage_no_delete",
    ): DELETE_TRIGGER_SQL,
}


# ==================================================
# VALIDATION HELPERS
# ==================================================


def require(condition, message):

    if not condition:
        raise SupabaseUsageBudgetError(message)


def validate_category(category):

    require(
        type(category) is UsageRequestCategory,
        "Invalid usage request category.",
    )

    return category


def validate_limits():

    categories = set(UsageRequestCategory)

    require(
        set(DAILY_LIMITS) == categories,
        "Invalid daily budget categories.",
    )

    require(
        set(MONTHLY_LIMITS) == categories,
        "Invalid monthly budget categories.",
    )

    for category in categories:

        daily = DAILY_LIMITS[category]
        monthly = MONTHLY_LIMITS[category]

        require(
            type(daily) is int and type(monthly) is int and 0 < daily <= monthly,
            "Invalid usage request limits.",
        )

        require(
            monthly == daily * 31,
            "Invalid monthly budget allocation.",
        )

    require(
        sum(DAILY_LIMITS.values()) == DAILY_REQUEST_LIMIT,
        "Daily budget allocation mismatch.",
    )

    require(
        sum(MONTHLY_LIMITS.values()) == MONTHLY_REQUEST_LIMIT,
        "Monthly budget allocation mismatch.",
    )


def normalize_sql(value):

    require(
        type(value) is str,
        "Invalid ledger schema.",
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
    )


# ==================================================
# SCHEMA AND STORED DATA VALIDATION
# ==================================================


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported usage ledger schema version.",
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
        "Unexpected usage ledger schema.",
    )

    integrity = connection.execute("PRAGMA quick_check").fetchall()

    require(
        integrity == [("ok",)],
        "Usage ledger integrity check failed.",
    )


def validate_stored_periods(connection, observed_at):

    invalid = connection.execute(
        """
        SELECT reservation_id
        FROM supabase_usage_reservations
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
        "Invalid stored usage reservation period.",
    )


def validate_request_pacing(
    connection,
    *,
    observed_at,
):

    require(
        type(MIN_REQUEST_INTERVAL_SECONDS) is int
        and 1 <= MIN_REQUEST_INTERVAL_SECONDS <= 60,
        "Invalid Management API pacing configuration.",
    )

    latest = connection.execute("""
        SELECT reserved_at_utc
        FROM supabase_usage_reservations
        ORDER BY reservation_id DESC
        LIMIT 1
        """).fetchone()

    if latest is None:

        return

    try:

        previous = datetime.fromisoformat(latest[0])

        current = datetime.fromisoformat(observed_at)

    except (TypeError, ValueError):

        raise SupabaseUsageBudgetError("Invalid request pacing timestamp.") from None

    require(
        previous.utcoffset() == timezone.utc.utcoffset(None)
        and current.utcoffset() == timezone.utc.utcoffset(None),
        "Request pacing timestamps must use UTC.",
    )

    elapsed = (current - previous).total_seconds()

    require(
        elapsed >= 0,
        "Request pacing clock regression.",
    )

    require(
        elapsed >= MIN_REQUEST_INTERVAL_SECONDS,
        "Management API request pacing limit reached.",
    )


# ==================================================
# PERSISTENT REQUEST LEDGER
# ==================================================


class SupabaseUsageRequestLedger:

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

        daily = {category.value: 0 for category in UsageRequestCategory}

        monthly = daily.copy()

        daily_rows = connection.execute(
            """
            SELECT category, COUNT(*)
            FROM supabase_usage_reservations
            WHERE utc_month = ?
              AND utc_day = ?
            GROUP BY category
            """,
            (utc_month, utc_day),
        ).fetchall()

        monthly_rows = connection.execute(
            """
            SELECT category, COUNT(*)
            FROM supabase_usage_reservations
            WHERE utc_month = ?
            GROUP BY category
            """,
            (utc_month,),
        ).fetchall()

        for category, count in daily_rows:

            require(
                category in daily and type(count) is int and count >= 0,
                "Invalid daily usage.",
            )

            daily[category] = count

        for category, count in monthly_rows:

            require(
                category in monthly and type(count) is int and count >= 0,
                "Invalid monthly usage.",
            )

            monthly[category] = count

        for category in UsageRequestCategory:

            name = category.value

            require(
                daily[name] <= DAILY_LIMITS[category],
                "Stored daily category budget exceeded.",
            )

            require(
                monthly[name] <= MONTHLY_LIMITS[category],
                "Stored monthly category budget exceeded.",
            )

            require(
                daily[name] <= monthly[name],
                "Inconsistent usage budget.",
            )

        require(
            sum(daily.values()) <= DAILY_REQUEST_LIMIT,
            "Stored total daily budget exceeded.",
        )

        require(
            sum(monthly.values()) <= MONTHLY_REQUEST_LIMIT,
            "Stored total monthly budget exceeded.",
        )

        return daily, monthly

    def reserve(
        self,
        category,
        *,
        authorized=False,
    ):

        validate_category(category)

        require(
            budget_authorized(authorized=authorized),
            "Usage budget reservation is disabled.",
        )

        with self._transaction(write=True) as connection:

            utc_day, utc_month, observed_at = current_period()

            validate_stored_periods(
                connection,
                observed_at,
            )

            validate_request_pacing(
                connection,
                observed_at=observed_at,
            )

            daily, monthly = self._usage(
                connection,
                utc_day=utc_day,
                utc_month=utc_month,
            )

            name = category.value

            require(
                daily[name] < DAILY_LIMITS[category],
                "Daily category budget exhausted.",
            )

            require(
                monthly[name] < MONTHLY_LIMITS[category],
                "Monthly category budget exhausted.",
            )

            require(
                sum(daily.values()) < DAILY_REQUEST_LIMIT,
                "Total daily usage budget exhausted.",
            )

            require(
                sum(monthly.values()) < MONTHLY_REQUEST_LIMIT,
                "Total monthly usage budget exhausted.",
            )

            require(
                budget_authorized(authorized=authorized),
                "Usage budget authorization was revoked.",
            )

            connection.execute(
                """
                INSERT INTO supabase_usage_reservations (
                    category,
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

            for category in UsageRequestCategory:

                name = category.value

                daily_limit = DAILY_LIMITS[category]
                monthly_limit = MONTHLY_LIMITS[category]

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
                "provider": "supabase",
                "budget_scope": "management_usage_api",
                "utc_day": utc_day,
                "utc_month": utc_month,
                "observed_at_utc": observed_at,
                "daily_reserved": daily_total,
                "daily_limit": DAILY_REQUEST_LIMIT,
                "daily_remaining": (DAILY_REQUEST_LIMIT - daily_total),
                "monthly_reserved": monthly_total,
                "monthly_limit": MONTHLY_REQUEST_LIMIT,
                "monthly_remaining": (MONTHLY_REQUEST_LIMIT - monthly_total),
                "categories": categories,
                "automatic_retry_enabled": False,
                "automatic_refund_enabled": False,
                "provider_billing_verified": False,
                "execution_authorized": False,
            }
