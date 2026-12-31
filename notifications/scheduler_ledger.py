"""Persistent reservations and outcomes for scheduled operations."""

from __future__ import annotations

import os
import sqlite3

from contextlib import contextmanager
from pathlib import Path

from notifications import scheduler as s
from notifications import resource_monitor as rm

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "scheduler_ledger" / "history.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_SCHEDULER_LEDGER_READY = False

AUTHORIZATION_ENV = "PIPELINE_SCHEDULER_LEDGER_ENABLED"

ALLOWED_OUTCOMES = frozenset(
    {
        "COMPLETED",
        "BLOCKED",
        "FAILED",
        "UNCERTAIN",
    }
)


class SchedulerLedgerError(RuntimeError):
    """Invalid scheduler ledger operation."""


RESERVATION_SQL = """
CREATE TABLE reservations (
    slot_id TEXT PRIMARY KEY,
    operation TEXT NOT NULL
        CHECK(operation IN (
            'daily_pipeline',
            'daily_report',
            'resource_monitoring',
            'scheduler_heartbeat',
            'telegram_polling'
        )),
    scheduled_at_utc TEXT NOT NULL,
    expires_at_utc TEXT NOT NULL,
    measurement_date TEXT,
    reserved_at_utc TEXT NOT NULL
) STRICT
"""

OUTCOME_SQL = """
CREATE TABLE outcomes (
    slot_id TEXT PRIMARY KEY,
    status TEXT NOT NULL
        CHECK(status IN (
            'COMPLETED',
            'BLOCKED',
            'FAILED',
            'UNCERTAIN'
        )),
    completed_at_utc TEXT NOT NULL,
    FOREIGN KEY(slot_id)
        REFERENCES reservations(slot_id)
) STRICT
"""

INDEX_SQL = """
CREATE INDEX reservation_operation_index
ON reservations(operation, reserved_at_utc)
"""

SCHEMA = {
    "reservations": RESERVATION_SQL,
    "outcomes": OUTCOME_SQL,
    "reservation_operation_index": INDEX_SQL,
}

for table in ("reservations", "outcomes"):

    for operation in ("UPDATE", "DELETE"):

        name = f"{table}_no_{operation.lower()}"

        SCHEMA[name] = f"""
        CREATE TRIGGER {name}
        BEFORE {operation} ON {table}
        BEGIN
            SELECT RAISE(
                ABORT,
                'Scheduler history is immutable'
            );
        END
        """


def require(condition, message):

    if not condition:
        raise SchedulerLedgerError(message)


def normalize_sql(sql):

    return " ".join(sql.strip().rstrip(";").split())


def ledger_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_SCHEDULER_LEDGER_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


def validate_task(task, *, now):

    require(
        type(task) is s.ScheduledTask,
        "Invalid scheduled task.",
    )

    require(
        type(task.operation) is s.ScheduledOperation,
        "Invalid scheduled operation.",
    )

    s.validate_now(now)

    require(
        task.due is True and task.status == "DUE",
        "Scheduled task is not due.",
    )

    scheduled_at = rm.parse_utc_timestamp(task.scheduled_at_utc)

    expires_at = rm.parse_utc_timestamp(task.expires_at_utc)

    require(
        scheduled_at <= now < expires_at,
        "Scheduled execution window is closed.",
    )

    expected = s.build_schedule(
        now=now,
        pipeline_paused=False,
    )

    matches = tuple(
        candidate
        for candidate in expected["due_tasks"]
        if candidate.operation is task.operation
    )

    require(
        len(matches) == 1 and matches[0] == task,
        "Scheduled task does not match current schedule.",
    )

    return task


class SchedulerLedger:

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

            connection.execute("PRAGMA foreign_keys = ON")

            if write:

                connection.execute("PRAGMA synchronous = FULL")

                connection.execute("PRAGMA recursive_triggers = ON")

                connection.execute("BEGIN IMMEDIATE")

            else:

                connection.execute("PRAGMA query_only = ON")

                connection.execute("BEGIN")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if initialize and version == 0:

                existing = connection.execute("""
                    SELECT name
                    FROM sqlite_master
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                require(
                    not existing,
                    "Unexpected scheduler database objects.",
                )

                for sql in SCHEMA.values():
                    connection.execute(sql)

                connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

            require(
                connection.execute("PRAGMA user_version").fetchone()[0]
                == SCHEMA_VERSION,
                "Unsupported scheduler ledger schema.",
            )

            rows = connection.execute("""
                SELECT name, sql
                FROM sqlite_master
                WHERE name NOT LIKE 'sqlite_%'
                """).fetchall()

            require(
                {name: normalize_sql(sql) for name, sql in rows}
                == {name: normalize_sql(sql) for name, sql in SCHEMA.items()},
                "Scheduler ledger schema mismatch.",
            )

            require(
                connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
                "Scheduler ledger integrity failure.",
            )

            require(
                not connection.execute("PRAGMA foreign_key_check").fetchall(),
                "Scheduler ledger reference failure.",
            )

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

    def reserve(
        self,
        task,
        *,
        authorized=False,
    ):

        require(
            ledger_authorized(
                authorized=authorized,
            ),
            "Scheduler reservation is not authorized.",
        )

        with self._transaction(
            write=True,
        ) as connection:

            now = s.utc_now()

            validate_task(
                task,
                now=now,
            )

            require(
                ledger_authorized(
                    authorized=authorized,
                ),
                "Scheduler authorization revoked.",
            )

            existing = connection.execute(
                """
                SELECT slot_id
                FROM reservations
                WHERE slot_id = ?
                """,
                (task.slot_id,),
            ).fetchone()

            if existing is not None:

                return {
                    "status": "DUPLICATE_BLOCKED",
                    "slot_id": task.slot_id,
                    "reserved": False,
                }

            unresolved = connection.execute(
                """
                SELECT r.slot_id
                FROM reservations AS r

                LEFT JOIN outcomes AS o
                    ON r.slot_id = o.slot_id

                WHERE r.operation = ?
                  AND (
                      o.slot_id IS NULL
                      OR o.status = 'UNCERTAIN'
                  )

                LIMIT 1
                """,
                (task.operation.value,),
            ).fetchone()

            if unresolved is not None:

                return {
                    "status": "UNRESOLVED_BLOCKED",
                    "slot_id": task.slot_id,
                    "blocking_slot_id": unresolved[0],
                    "reserved": False,
                }

            connection.execute(
                """
                INSERT INTO reservations (
                    slot_id,
                    operation,
                    scheduled_at_utc,
                    expires_at_utc,
                    measurement_date,
                    reserved_at_utc
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    task.slot_id,
                    task.operation.value,
                    task.scheduled_at_utc,
                    task.expires_at_utc,
                    task.measurement_date,
                    now.isoformat(),
                ),
            )

        return {
            "status": "RESERVED",
            "slot_id": task.slot_id,
            "reserved": True,
            "execution_authorized": False,
            "automatic_retry_enabled": False,
            "automatic_catchup_enabled": False,
        }

    def record_outcome(
        self,
        *,
        slot_id,
        status,
        authorized=False,
    ):

        require(
            authorized is True,
            "Explicit outcome recording approval required.",
        )

        require(
            type(slot_id) is str and 0 < len(slot_id) <= 128,
            "Invalid scheduled slot identity.",
        )

        require(
            type(status) is str and status in ALLOWED_OUTCOMES,
            "Invalid scheduled operation outcome.",
        )

        with self._transaction(
            write=True,
        ) as connection:

            reservation = connection.execute(
                """
                SELECT reserved_at_utc
                FROM reservations
                WHERE slot_id = ?
                """,
                (slot_id,),
            ).fetchone()

            require(
                reservation is not None,
                "Scheduled reservation not found.",
            )

            now = s.utc_now()

            reserved_at = rm.parse_utc_timestamp(reservation[0])

            require(
                now >= reserved_at,
                "Scheduler clock regression.",
            )

            existing = connection.execute(
                """
                SELECT status
                FROM outcomes
                WHERE slot_id = ?
                """,
                (slot_id,),
            ).fetchone()

            require(
                existing is None,
                "Scheduled outcome already recorded.",
            )

            connection.execute(
                """
                INSERT INTO outcomes (
                    slot_id,
                    status,
                    completed_at_utc
                )
                VALUES (?, ?, ?)
                """,
                (
                    slot_id,
                    status,
                    now.isoformat(),
                ),
            )

        return {
            "slot_id": slot_id,
            "status": status,
            "outcome_recorded": True,
            "execution_authorized": False,
            "automatic_retry_enabled": False,
        }

    def snapshot(self):

        with self._transaction() as connection:

            reservation_count = connection.execute(
                "SELECT COUNT(*) FROM reservations"
            ).fetchone()[0]

            outcomes = dict(connection.execute("""
                    SELECT status, COUNT(*)
                    FROM outcomes
                    GROUP BY status
                    """).fetchall())

            unresolved = connection.execute("""
                SELECT r.slot_id, r.operation

                FROM reservations AS r

                LEFT JOIN outcomes AS o
                    ON r.slot_id = o.slot_id

                WHERE o.slot_id IS NULL
                   OR o.status = 'UNCERTAIN'

                ORDER BY r.reserved_at_utc, r.slot_id
                """).fetchall()

            blocking_operations = sorted({operation for _, operation in unresolved})

            operation_counts = {
                operation.value: 0 for operation in s.ScheduledOperation
            }

            operation_counts.update(dict(connection.execute("""
                        SELECT operation, COUNT(*)
                        FROM reservations
                        GROUP BY operation
                        """).fetchall()))

            return {
                "schema_version": SCHEMA_VERSION,
                "reservation_count": reservation_count,
                "outcomes": outcomes,
                "pending_reservations": (reservation_count - sum(outcomes.values())),
                "unresolved_count": len(unresolved),
                "unresolved_slots": [
                    {
                        "slot_id": slot_id,
                        "operation": operation,
                    }
                    for slot_id, operation in unresolved
                ],
                "blocking_operations": blocking_operations,
                "operation_counts": operation_counts,
                "live_ledger_ready": (LIVE_SCHEDULER_LEDGER_READY),
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resend_enabled": False,
                "automatic_resume_enabled": False,
                "automatic_catchup_enabled": False,
            }
