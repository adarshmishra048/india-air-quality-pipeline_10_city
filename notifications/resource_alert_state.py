"""Persistent resource threshold transition tracking."""

from __future__ import annotations

import sqlite3

from contextlib import contextmanager
from pathlib import Path

from notifications import resource_monitor as rm
from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "resource_alert_state" / "history.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_RESOURCE_ALERTS_READY = False


class ResourceAlertError(RuntimeError):
    """Invalid resource alert state."""


TABLE_SQL = """
CREATE TABLE resource_transitions (
    transition_id INTEGER PRIMARY KEY,
    provider TEXT NOT NULL,
    metric TEXT NOT NULL,
    previous_status TEXT,
    current_status TEXT NOT NULL,
    percentage REAL,
    evaluated_at_utc TEXT NOT NULL,
    alert_required INTEGER NOT NULL
        CHECK(alert_required IN (0, 1))
) STRICT
"""

INDEX_SQL = """
CREATE INDEX resource_transition_lookup
ON resource_transitions (
    provider,
    metric,
    transition_id
)
"""

UPDATE_TRIGGER_SQL = """
CREATE TRIGGER resource_transitions_no_update
BEFORE UPDATE ON resource_transitions
BEGIN
    SELECT RAISE(ABORT, 'Transition history is immutable');
END
"""

DELETE_TRIGGER_SQL = """
CREATE TRIGGER resource_transitions_no_delete
BEFORE DELETE ON resource_transitions
BEGIN
    SELECT RAISE(ABORT, 'Transition history is immutable');
END
"""

SCHEMA = {
    "resource_transitions": TABLE_SQL,
    "resource_transition_lookup": INDEX_SQL,
    "resource_transitions_no_update": UPDATE_TRIGGER_SQL,
    "resource_transitions_no_delete": DELETE_TRIGGER_SQL,
}

THRESHOLD_RANKS = {
    "NORMAL": 0,
    "INFORMATION": 1,
    "WARNING": 2,
    "HIGH": 3,
    "BLOCKED": 4,
    "CRITICAL": 5,
    "EXHAUSTED": 6,
}

UNKNOWN_STATUSES = frozenset(
    {
        "UNKNOWN",
        "UNAVAILABLE",
        "STALE",
    }
)

ALLOWED_STATUSES = frozenset(THRESHOLD_RANKS) | UNKNOWN_STATUSES


def require(condition, message):
    if not condition:
        raise ResourceAlertError(message)


def normalize_sql(sql):
    return " ".join(sql.strip().rstrip(";").split())


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported resource alert schema.",
    )

    rows = connection.execute("""
        SELECT name, sql
        FROM sqlite_master
        WHERE name NOT LIKE 'sqlite_%'
        """).fetchall()

    actual = {name: normalize_sql(sql) for name, sql in rows}

    expected = {name: normalize_sql(sql) for name, sql in SCHEMA.items()}

    require(
        actual == expected,
        "Resource alert schema mismatch.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "Resource alert database integrity failure.",
    )


def normalize_status(status):

    require(
        type(status) is rm.UsageStatus,
        "Invalid resource status.",
    )

    normalized = status.value.upper()

    require(
        normalized in ALLOWED_STATUSES,
        "Unsupported resource status.",
    )

    return normalized


def classify_transition(previous, current):

    require(
        previous is None or previous in ALLOWED_STATUSES,
        "Invalid previous resource status.",
    )

    require(
        current in ALLOWED_STATUSES,
        "Invalid current resource status.",
    )

    if previous == current:
        return "UNCHANGED", False

    if previous is None:

        if current == "NORMAL":
            return "INITIAL_NORMAL", False

        if current in UNKNOWN_STATUSES:
            return "INITIAL_UNAVAILABLE", True

        return "INITIAL_THRESHOLD", True

    if current in UNKNOWN_STATUSES:
        return "EVIDENCE_UNAVAILABLE", True

    if previous in UNKNOWN_STATUSES:
        return "EVIDENCE_RECOVERED", True

    if THRESHOLD_RANKS[current] > THRESHOLD_RANKS[previous]:
        return "THRESHOLD_ESCALATED", True

    return "THRESHOLD_DECREASED", True


class ResourceAlertStateStore:

    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path).absolute()

    @contextmanager
    def _transaction(
        self,
        *,
        write=False,
        initialize=False,
    ):

        require(
            not initialize or write,
            "Initialization requires write access.",
        )

        if initialize:
            prepare_file(self.path)

        validate_path(self.path)

        mode = "rw" if write else "ro"

        connection = sqlite3.connect(
            f"{self.path.as_uri()}?mode={mode}",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            if write:
                connection.execute("PRAGMA synchronous = FULL")
                connection.execute("PRAGMA recursive_triggers = ON")
                connection.execute("BEGIN IMMEDIATE")

            else:
                connection.execute("PRAGMA query_only = ON")
                connection.execute("BEGIN")

            if initialize:

                version = connection.execute("PRAGMA user_version").fetchone()[0]

                if version == 0:

                    existing = connection.execute("""
                        SELECT name
                        FROM sqlite_master
                        WHERE name NOT LIKE 'sqlite_%'
                        """).fetchall()

                    require(
                        not existing,
                        "Unexpected database objects.",
                    )

                    for sql in SCHEMA.values():
                        connection.execute(sql)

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

        return self.snapshot()

    def record_evaluation(
        self,
        metric,
        *,
        authorized=False,
    ):
        """Evaluate evidence and reserve a status transition."""

        require(
            authorized is True,
            "Explicit resource evaluation approval required.",
        )

        rm.validate_metric(metric)

        with self._transaction(
            write=True,
        ) as connection:

            now = rm.utc_now()

            decision = rm.evaluate_metric(
                metric,
                now=now,
            )

            current = normalize_status(decision.status)

            percentage = decision.percentage

            if percentage is not None:
                rm.validate_number(percentage)

            previous_row = connection.execute(
                """
                SELECT current_status,
                       evaluated_at_utc
                FROM resource_transitions
                WHERE provider = ?
                  AND metric = ?
                ORDER BY transition_id DESC
                LIMIT 1
                """,
                (
                    metric.provider.value,
                    metric.metric,
                ),
            ).fetchone()

            previous = None

            if previous_row is not None:

                previous = previous_row[0]

                previous_time = rm.parse_utc_timestamp(previous_row[1])

                require(
                    now >= previous_time,
                    "Resource evaluation clock regression.",
                )

            transition, alert_required = classify_transition(
                previous,
                current,
            )

            transition_id = None

            if previous != current:

                cursor = connection.execute(
                    """
                    INSERT INTO resource_transitions (
                        provider,
                        metric,
                        previous_status,
                        current_status,
                        percentage,
                        evaluated_at_utc,
                        alert_required
                    )
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        metric.provider.value,
                        metric.metric,
                        previous,
                        current,
                        percentage,
                        now.isoformat(),
                        int(alert_required),
                    ),
                )

                transition_id = cursor.lastrowid

            return {
                "provider": metric.provider.value,
                "metric": metric.metric,
                "previous_status": previous,
                "current_status": current,
                "percentage": percentage,
                "transition": transition,
                "transition_id": transition_id,
                "alert_required": alert_required,
                "evaluated_at_utc": now.isoformat(),
                "resource_threshold_allows_operation": (
                    decision.new_operations_allowed
                ),
                "notification_sent": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resend_enabled": False,
                "automatic_resume_enabled": False,
            }

    def snapshot(self):

        with self._transaction() as connection:

            total = connection.execute("""
                SELECT COUNT(*)
                FROM resource_transitions
                """).fetchone()[0]

            alerts = connection.execute("""
                SELECT COUNT(*)
                FROM resource_transitions
                WHERE alert_required = 1
                """).fetchone()[0]

            rows = connection.execute("""
                SELECT transition_id,
                       provider,
                       metric,
                       current_status,
                       percentage,
                       evaluated_at_utc
                FROM resource_transitions
                WHERE transition_id IN (
                    SELECT MAX(transition_id)
                    FROM resource_transitions
                    GROUP BY provider, metric
                )
                ORDER BY provider, metric
                """).fetchall()

            latest = {}

            for row in rows:

                (
                    transition_id,
                    provider,
                    metric,
                    status,
                    percentage,
                    evaluated_at,
                ) = row

                provider_enum = rm.Provider(provider)

                require(
                    metric in rm.PROVIDER_METRICS[provider_enum],
                    "Invalid stored resource metric.",
                )

                require(
                    status in ALLOWED_STATUSES,
                    "Invalid stored resource status.",
                )

                require(
                    rm.parse_utc_timestamp(evaluated_at) <= rm.utc_now(),
                    "Future resource evaluation.",
                )

                if percentage is not None:
                    rm.validate_number(percentage)

                latest[f"{provider}:{metric}"] = {
                    "transition_id": transition_id,
                    "status": status,
                    "percentage": percentage,
                    "evaluated_at_utc": evaluated_at,
                }

            return {
                "schema_version": SCHEMA_VERSION,
                "historical_transitions": total,
                "alert_transitions": alerts,
                "tracked_metrics": len(latest),
                "latest": latest,
                "live_alerts_ready": (LIVE_RESOURCE_ALERTS_READY),
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resend_enabled": False,
                "automatic_resume_enabled": False,
            }
