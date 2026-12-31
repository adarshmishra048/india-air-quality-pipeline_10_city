"""Persistent local notification delivery preferences."""

import sqlite3

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT
    / "data"
    / "metadata"
    / "notification_preferences"
    / "preferences.sqlite3"
)

SCHEMA_VERSION = 1


class NotificationPreferenceError(RuntimeError):
    """Raised when notification preferences are invalid."""


@dataclass(frozen=True, slots=True)
class NotificationPreferences:

    notifications_enabled: bool
    revision: int
    updated_at_utc: str

    @property
    def resource_monitoring_enabled(self):
        return True

    @property
    def budget_protection_enabled(self):
        return True

    @property
    def automatic_resend_enabled(self):
        return False


def utc_now():
    return datetime.now(timezone.utc).isoformat()


class NotificationPreferenceStore:

    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)

    @contextmanager
    def _transaction(self, *, initialize=False):

        if initialize is True:
            path = prepare_file(self.path)

        else:
            path = validate_path(self.path)

        connection = sqlite3.connect(
            path.as_uri() + "?mode=rw",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:
            connection.execute("PRAGMA synchronous = FULL")

            connection.execute("BEGIN IMMEDIATE")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if initialize is True and version == 0:

                existing = connection.execute("""
                    SELECT name
                    FROM sqlite_master
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                if existing:
                    raise NotificationPreferenceError(
                        "Unexpected preference database objects."
                    )

                connection.execute("""
                    CREATE TABLE preferences (
                        singleton_id INTEGER PRIMARY KEY
                            CHECK (singleton_id = 1),

                        notifications_enabled INTEGER NOT NULL
                            CHECK (
                                notifications_enabled IN (0, 1)
                            ),

                        revision INTEGER NOT NULL
                            CHECK (revision >= 0),

                        updated_at_utc TEXT NOT NULL
                    ) STRICT
                """)

                connection.execute(
                    """
                    INSERT INTO preferences
                    VALUES (1, 1, 0, ?)
                    """,
                    (utc_now(),),
                )

                connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

            elif version != SCHEMA_VERSION:
                raise NotificationPreferenceError("Unsupported preference schema.")

            self._read(connection)

            yield connection

            connection.commit()

        except BaseException:
            connection.rollback()
            raise

        finally:
            connection.close()

    def _read(self, connection):

        objects = connection.execute("""
            SELECT type, name
            FROM sqlite_master
            WHERE name NOT LIKE 'sqlite_%'
        """).fetchall()

        if objects != [("table", "preferences")]:
            raise NotificationPreferenceError("Unexpected preference schema objects.")

        rows = connection.execute("""
            SELECT
                singleton_id,
                notifications_enabled,
                revision,
                updated_at_utc
            FROM preferences
        """).fetchall()

        if len(rows) != 1:
            raise NotificationPreferenceError("Invalid preference record count.")

        singleton, enabled, revision, updated = rows[0]

        if (
            type(singleton) is not int
            or singleton != 1
            or type(enabled) is not int
            or enabled not in (0, 1)
            or type(revision) is not int
            or revision < 0
            or type(updated) is not str
        ):
            raise NotificationPreferenceError("Invalid preference record.")

        try:
            timestamp = datetime.fromisoformat(updated)

            if (
                timestamp.tzinfo is None
                or timestamp.utcoffset() != timezone.utc.utcoffset(None)
                or timestamp > datetime.now(timezone.utc)
                or timestamp.isoformat() != updated
            ):
                raise ValueError("Invalid preference timestamp.")

        except (ValueError, TypeError):
            raise NotificationPreferenceError("Invalid preference timestamp.") from None

        return NotificationPreferences(
            notifications_enabled=bool(enabled),
            revision=revision,
            updated_at_utc=updated,
        )

    def initialize(self):

        with self._transaction(initialize=True) as connection:

            return self._read(connection)

    def snapshot(self):

        with self._transaction() as connection:

            return self._read(connection)

    def set_notifications(
        self,
        enabled,
        *,
        authorized=False,
    ):

        if authorized is not True:
            raise NotificationPreferenceError("Preference change not authorized.")

        if type(enabled) is not bool:
            raise NotificationPreferenceError("Invalid notification preference.")

        with self._transaction() as connection:

            current = self._read(connection)

            # Repeated commands must be idempotent.
            if current.notifications_enabled is enabled:
                return current

            if current.revision >= 2**63 - 1:
                raise NotificationPreferenceError("Preference revision exhausted.")

            connection.execute(
                """
                UPDATE preferences
                SET
                    notifications_enabled = ?,
                    revision = revision + 1,
                    updated_at_utc = ?
                WHERE singleton_id = 1
                """,
                (
                    int(enabled),
                    utc_now(),
                ),
            )

            return self._read(connection)
