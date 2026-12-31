"""Persistent, duplicate-protected notification history."""

import hashlib
import json
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from notifications.ledger_security import (
    prepare_file,
    validate_path,
    validate_schema,
)

from notifications.events import (
    EventType,
    NotificationEvent,
    NotificationEventError,
    format_event,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "notification_ledger" / "history.sqlite3"
)

SCHEMA_VERSION = 1

ALLOWED_OUTCOMES = frozenset(
    {
        "SENT",
        "FAILED",
        "UNCERTAIN",
    }
)


class NotificationLedgerError(RuntimeError):
    """Raised when notification history validation fails."""


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def event_payload(event):
    if type(event) is not NotificationEvent:
        raise NotificationLedgerError("Invalid notification event.")

    return {
        "event_id": event.event_id,
        "event_type": event.event_type.value,
        "occurred_at_utc": event.occurred_at_utc,
        "stage": event.stage,
        "reason_code": event.reason_code,
    }


def event_checksum(event):
    encoded = json.dumps(
        event_payload(event),
        sort_keys=True,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")

    return hashlib.sha256(encoded).hexdigest()


def validate_stored_events(connection):
    """Reconstruct and validate persisted notification events."""

    rows = connection.execute(
        """
        SELECT
            event_id,
            event_sha256,
            event_type,
            occurred_at_utc,
            stage,
            reason_code,
            reserved_at_utc
        FROM notifications
        """
    ).fetchall()

    for row in rows:
        (
            event_id,
            checksum,
            event_type,
            occurred_at_utc,
            stage,
            reason_code,
            reserved_at_utc,
        ) = row

        try:
            event = NotificationEvent(
                event_id=event_id,
                event_type=EventType(event_type),
                occurred_at_utc=occurred_at_utc,
                stage=stage,
                reason_code=reason_code,
            )

            reserved = datetime.fromisoformat(
                reserved_at_utc
            )

            occurred = datetime.fromisoformat(
                occurred_at_utc
            )

            if (
                reserved.tzinfo is None
                or reserved.utcoffset()
                != timezone.utc.utcoffset(None)
                or reserved < occurred
                or reserved > datetime.now(timezone.utc)
            ):
                raise ValueError(
                    "Invalid reservation timestamp."
                )

        except (
            ValueError,
            TypeError,
            NotificationEventError,
        ):
            raise NotificationLedgerError(
                "Invalid stored notification event."
            ) from None

        if event_checksum(event) != checksum:
            raise NotificationLedgerError(
                "Stored notification checksum mismatch."
            )


class NotificationLedger:
    """Persistent notification reservations and outcomes."""

    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)

    @contextmanager
    def transaction(self):
        if not self.path.is_file():
            raise NotificationLedgerError("Notification ledger is not initialized.")

        safe_path = validate_path(self.path)

        connection = sqlite3.connect(
            safe_path.as_uri() + "?mode=rw",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        connection.row_factory = sqlite3.Row

        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA recursive_triggers = ON")
            connection.execute("PRAGMA synchronous = FULL")
            connection.execute("BEGIN IMMEDIATE")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if version != SCHEMA_VERSION:
                raise NotificationLedgerError("Unsupported notification ledger schema.")

            validate_schema(connection)
            validate_stored_events(connection)

            yield connection

            connection.commit()

        except BaseException:
            connection.rollback()
            raise

        finally:
            connection.close()

    def initialize(self):
        """Initialize local notification history."""

        safe_path = prepare_file(self.path)

        connection = sqlite3.connect(
            safe_path.as_uri() + "?mode=rw",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:
            connection.execute("PRAGMA foreign_keys = ON")
            connection.execute("PRAGMA recursive_triggers = ON")
            connection.execute("PRAGMA synchronous = FULL")
            connection.execute("BEGIN IMMEDIATE")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if version == SCHEMA_VERSION:
                validate_schema(connection)
                validate_stored_events(connection)
                connection.commit()
                return

            if version != 0:
                raise NotificationLedgerError("Unsupported notification ledger schema.")

            existing = connection.execute("""
                SELECT name
                FROM sqlite_master
                WHERE name NOT LIKE 'sqlite_%'
                """).fetchall()

            if existing:
                raise NotificationLedgerError("Unexpected existing database objects.")

            connection.execute("""
                CREATE TABLE notifications (
                    event_id TEXT PRIMARY KEY,
                    event_sha256 TEXT NOT NULL,
                    event_type TEXT NOT NULL,
                    occurred_at_utc TEXT NOT NULL,
                    stage TEXT NOT NULL,
                    reason_code TEXT,
                    reserved_at_utc TEXT NOT NULL
                )
            """)

            connection.execute("""
                CREATE TABLE outcomes (
                    event_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL
                        CHECK (
                            status IN (
                                'SENT',
                                'FAILED',
                                'UNCERTAIN'
                            )
                        ),
                    message_id INTEGER,
                    completed_at_utc TEXT NOT NULL,

                    FOREIGN KEY (event_id)
                        REFERENCES notifications(event_id),

                    CHECK (
                        (
                            status = 'SENT'
                            AND message_id IS NOT NULL
                            AND message_id > 0
                        )
                        OR
                        (
                            status != 'SENT'
                            AND message_id IS NULL
                        )
                    )
                )
            """)

            for table in ("notifications", "outcomes"):
                for operation in ("UPDATE", "DELETE"):
                    trigger = f"prevent_{table}_{operation.lower()}"

                    connection.execute(f"""
                        CREATE TRIGGER {trigger}
                        BEFORE {operation} ON {table}
                        BEGIN
                            SELECT RAISE(
                                ABORT,
                                'Immutable notification history'
                            );
                        END
                    """)

            validate_schema(connection)

            connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

            connection.commit()

        except BaseException:
            connection.rollback()
            raise

        finally:
            connection.close()

    def reserve(self, event):
        """Reserve exactly one delivery attempt per event ID."""

        payload = event_payload(event)
        checksum = event_checksum(event)

        # Validate formatting before persisting.
        format_event(event)

        with self.transaction() as connection:
            existing = connection.execute(
                """
                SELECT event_sha256
                FROM notifications
                WHERE event_id = ?
                """,
                (event.event_id,),
            ).fetchone()

            if existing is not None:
                if existing["event_sha256"] != checksum:
                    raise NotificationLedgerError(
                        "Notification event checksum mismatch."
                    )

                return False

            connection.execute(
                """
                INSERT INTO notifications (
                    event_id,
                    event_sha256,
                    event_type,
                    occurred_at_utc,
                    stage,
                    reason_code,
                    reserved_at_utc
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    payload["event_id"],
                    checksum,
                    payload["event_type"],
                    payload["occurred_at_utc"],
                    payload["stage"],
                    payload["reason_code"],
                    utc_now(),
                ),
            )

            return True

    def record_outcome(
        self,
        event,
        *,
        status,
        message_id=None,
    ):
        """Record an immutable delivery outcome."""

        if type(status) is not str or status not in ALLOWED_OUTCOMES:
            raise NotificationLedgerError("Invalid notification outcome.")

        if status == "SENT":
            if type(message_id) is not int or not 0 < message_id <= 2**63 - 1:
                raise NotificationLedgerError("Invalid Telegram message ID.")

        elif message_id is not None:
            raise NotificationLedgerError("Unexpected Telegram message ID.")

        checksum = event_checksum(event)

        with self.transaction() as connection:
            reservation = connection.execute(
                """
                SELECT event_sha256
                FROM notifications
                WHERE event_id = ?
                """,
                (event.event_id,),
            ).fetchone()

            if reservation is None:
                raise NotificationLedgerError("Notification reservation not found.")

            if reservation["event_sha256"] != checksum:
                raise NotificationLedgerError("Notification event checksum mismatch.")

            existing = connection.execute(
                """
                SELECT status
                FROM outcomes
                WHERE event_id = ?
                """,
                (event.event_id,),
            ).fetchone()

            if existing is not None:
                raise NotificationLedgerError("Notification outcome already recorded.")

            connection.execute(
                """
                INSERT INTO outcomes (
                    event_id,
                    status,
                    message_id,
                    completed_at_utc
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    status,
                    message_id,
                    utc_now(),
                ),
            )

    def snapshot(self):
        """Return notification history without credentials."""

        with self.transaction() as connection:
            rows = connection.execute("""
                SELECT
                    n.event_id,
                    n.event_sha256,
                    n.event_type,
                    n.occurred_at_utc,
                    n.stage,
                    n.reason_code,
                    n.reserved_at_utc,
                    COALESCE(
                        o.status,
                        'RESERVED'
                    ) AS status,
                    o.message_id,
                    o.completed_at_utc

                FROM notifications AS n

                LEFT JOIN outcomes AS o
                    ON n.event_id = o.event_id

                ORDER BY
                    n.reserved_at_utc,
                    n.event_id
            """).fetchall()

        events = [dict(row) for row in rows]

        counts = {
            "RESERVED": 0,
            "SENT": 0,
            "FAILED": 0,
            "UNCERTAIN": 0,
        }

        for event in events:
            counts[event["status"]] += 1

        return {
            "schema_version": SCHEMA_VERSION,
            "event_count": len(events),
            "counts": counts,
            "events": events,
            "automatic_retry_enabled": False,
            "automatic_resend_enabled": False,
        }
