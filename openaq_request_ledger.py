"""Persistent cumulative request accounting for OpenAQ ingestion."""

import os
import sqlite3
from contextlib import closing, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4
from openaq_request_budget import (
    METADATA_STAGE,
    MEASUREMENT_STAGE,
    RequestBudgetError,
    RequestBudgetExceeded,
    RequestAuthorizationError,
)

DAILY_REQUEST_LIMIT = 50
MONTHLY_REQUEST_LIMIT = 1550
DEFAULT_LEDGER_PATH = Path("data/metadata/openaq_request_ledger/usage.sqlite3")
SCHEMA_VERSION = 1
SQLITE_TIMEOUT_SECONDS = 10


class RequestLedgerError(RequestBudgetError):
    """Raised when persistent accounting cannot be trusted."""


class OpenAQRequestLedger:
    """Persistent transactional accounting; no automatic creation or refunds."""

    def __init__(self, path=DEFAULT_LEDGER_PATH, *, authorized=False):
        if type(authorized) is not bool:
            raise ValueError("Authorization must be a boolean.")
        self._path = Path(path).absolute()
        self._authorized = authorized
        with self._transaction(write=False):
            pass

    @classmethod
    def initialize(cls, path=DEFAULT_LEDGER_PATH):
        path = Path(path).absolute()
        try:
            path.parent.mkdir(parents=True, exist_ok=True)
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
            os.close(descriptor)
        except FileExistsError as error:
            raise RequestLedgerError(
                "Ledger already exists. Initialization refused."
            ) from error
        except OSError as error:
            raise RequestLedgerError("Unable to create ledger file.") from error
        try:
            with closing(
                sqlite3.connect(
                    path, timeout=SQLITE_TIMEOUT_SECONDS, isolation_level=None
                )
            ) as connection:
                connection.execute("PRAGMA synchronous = FULL")
                connection.execute("BEGIN IMMEDIATE")
                connection.execute("""CREATE TABLE ledger_config (
                    id INTEGER PRIMARY KEY CHECK (id = 1), schema_version INTEGER NOT NULL,
                    daily_limit INTEGER NOT NULL, monthly_limit INTEGER NOT NULL)""")
                connection.execute(
                    "INSERT INTO ledger_config VALUES (1, ?, ?, ?)",
                    (SCHEMA_VERSION, DAILY_REQUEST_LIMIT, MONTHLY_REQUEST_LIMIT),
                )
                connection.execute("""CREATE TABLE request_reservations (
                    reservation_id TEXT PRIMARY KEY NOT NULL,
                    reserved_at_utc TEXT NOT NULL, utc_day TEXT NOT NULL,
                    utc_month TEXT NOT NULL, stage TEXT NOT NULL CHECK (stage IN ('metadata', 'measurements')),
                    CHECK (utc_day = substr(reserved_at_utc, 1, 10)),
                    CHECK (utc_month = substr(reserved_at_utc, 1, 7)))""")
                connection.execute(
                    "CREATE INDEX idx_reservations_day ON request_reservations (utc_day)"
                )
                connection.execute(
                    "CREATE INDEX idx_reservations_month ON request_reservations (utc_month)"
                )
                connection.execute("""CREATE TRIGGER prevent_reservation_update
                    BEFORE UPDATE ON request_reservations BEGIN
                    SELECT RAISE(ABORT, 'Request reservations are immutable'); END""")
                connection.execute(
                    """CREATE TRIGGER prevent_reservation_delete
                    BEFORE DELETE ON request_reservations BEGIN
                    SELECT RAISE(ABORT, 'Request reservations cannot be deleted'); END"""
                )
                connection.commit()
        except sqlite3.Error as error:
            raise RequestLedgerError("Ledger initialization failed.") from error
        return cls(path, authorized=False)

    def _connect(self, *, write=True):
        if self._path.is_symlink() or not self._path.is_file():
            raise RequestLedgerError("Persistent request ledger is missing or invalid.")
        connection = None
        try:
            connection = sqlite3.connect(
                f"{self._path.as_uri()}?mode={'rw' if write else 'ro'}",
                uri=True,
                timeout=SQLITE_TIMEOUT_SECONDS,
                isolation_level=None,
            )
            if write:
                connection.execute("PRAGMA synchronous = FULL")
            else:
                connection.execute("PRAGMA query_only = ON")
            return connection
        except sqlite3.Error as error:
            if connection is not None:
                connection.close()
            raise RequestLedgerError(
                "Unable to open persistent request ledger."
            ) from error

    @staticmethod
    def _validate_configuration(connection):
        rows = connection.execute(
            "SELECT id, schema_version, daily_limit, monthly_limit FROM ledger_config"
        ).fetchall()
        if rows != [(1, SCHEMA_VERSION, DAILY_REQUEST_LIMIT, MONTHLY_REQUEST_LIMIT)]:
            raise RequestLedgerError(
                "Ledger configuration does not match approved limits."
            )
        required = {
            ("table", "request_reservations"),
            ("index", "idx_reservations_day"),
            ("index", "idx_reservations_month"),
            ("trigger", "prevent_reservation_update"),
            ("trigger", "prevent_reservation_delete"),
        }
        actual = set(
            connection.execute("SELECT type, name FROM sqlite_master").fetchall()
        )
        if not required.issubset(actual):
            raise RequestLedgerError("Required ledger schema objects are missing.")

    @contextmanager
    def _transaction(self, *, write):
        with closing(self._connect(write=write)) as connection:
            try:
                connection.execute("BEGIN IMMEDIATE" if write else "BEGIN")
                self._validate_configuration(connection)
                yield connection
                connection.commit()
            except sqlite3.Error as error:
                if connection.in_transaction:
                    connection.rollback()
                raise RequestLedgerError(
                    "Persistent request accounting failed."
                ) from error
            except BaseException:
                if connection.in_transaction:
                    connection.rollback()
                raise

    @staticmethod
    def _utc_now():
        return datetime.now(timezone.utc)

    @classmethod
    def _current_period(cls):
        now = cls._utc_now()
        return (
            now.isoformat(timespec="microseconds"),
            now.date().isoformat(),
            now.strftime("%Y-%m"),
        )

    @staticmethod
    def _get_usage(connection, utc_day, utc_month):
        daily_reserved = connection.execute(
            "SELECT COUNT(*) FROM request_reservations WHERE utc_day = ?", (utc_day,)
        ).fetchone()[0]
        monthly_reserved = connection.execute(
            "SELECT COUNT(*) FROM request_reservations WHERE utc_month = ?",
            (utc_month,),
        ).fetchone()[0]
        if (
            daily_reserved > DAILY_REQUEST_LIMIT
            or monthly_reserved > MONTHLY_REQUEST_LIMIT
            or daily_reserved > monthly_reserved
        ):
            raise RequestLedgerError("Invalid cumulative reservation counts.")
        daily_remaining = DAILY_REQUEST_LIMIT - daily_reserved
        monthly_remaining = MONTHLY_REQUEST_LIMIT - monthly_reserved
        return dict(
            utc_day=utc_day,
            utc_month=utc_month,
            daily_limit=DAILY_REQUEST_LIMIT,
            daily_reserved=daily_reserved,
            daily_remaining=daily_remaining,
            monthly_limit=MONTHLY_REQUEST_LIMIT,
            monthly_reserved=monthly_reserved,
            monthly_remaining=monthly_remaining,
            effective_remaining=min(daily_remaining, monthly_remaining),
        )

    def reserve(self, stage):
        if type(stage) is not str or stage not in (METADATA_STAGE, MEASUREMENT_STAGE):
            raise ValueError("Invalid OpenAQ request stage.")
        if not self._authorized:
            raise RequestAuthorizationError(
                "Persistent request reservations are not authorized."
            )
        with self._transaction(write=True) as connection:
            timestamp, utc_day, utc_month = self._current_period()
            usage = self._get_usage(connection, utc_day, utc_month)
            if usage["daily_remaining"] == 0:
                raise RequestBudgetExceeded(
                    "Cumulative daily OpenAQ request budget exhausted."
                )
            if usage["monthly_remaining"] == 0:
                raise RequestBudgetExceeded(
                    "Cumulative monthly OpenAQ request budget exhausted."
                )
            reservation_id = uuid4().hex
            connection.execute(
                """INSERT INTO request_reservations
                (reservation_id, reserved_at_utc, utc_day, utc_month, stage) VALUES (?, ?, ?, ?, ?)""",
                (reservation_id, timestamp, utc_day, utc_month, stage),
            )
            result = self._get_usage(connection, utc_day, utc_month)
            result.update(
                reservation_id=reservation_id, reserved_at_utc=timestamp, stage=stage
            )
        return result

    def snapshot(self):
        with self._transaction(write=False) as connection:
            _, utc_day, utc_month = self._current_period()
            result = self._get_usage(connection, utc_day, utc_month)
            result["authorized"] = self._authorized
        return result
