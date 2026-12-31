"""Persistent, budget-protected multipart daily report delivery."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3

from contextlib import contextmanager
from datetime import date
from pathlib import Path

from notifications import resource_monitor as rm
from notifications import telegram_transport as t
from notifications import telegram_budget as b
from notifications import dispatcher as d
from notifications import controls as c

from notifications.daily_report_collector import (
    collect_daily_report,
)

from notifications.preferences import (
    NotificationPreferenceStore,
)

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "daily_report_delivery" / "history.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_REPORT_DELIVERY_READY = False

AUTHORIZATION_ENV = "PIPELINE_DAILY_REPORT_DELIVERY_ENABLED"

MAX_REPORT_PARTS = 20
MAX_MESSAGE_UNITS = 4096

ALLOWED_OUTCOMES = frozenset(
    {
        "SENT",
        "FAILED",
        "UNCERTAIN",
        "BLOCKED",
        "SUPPRESSED",
        "NOT_ATTEMPTED",
    }
)


class DailyReportDeliveryError(RuntimeError):
    """Invalid daily report delivery operation."""


REPORT_SQL = """
CREATE TABLE reports (
    report_id TEXT PRIMARY KEY,
    measurement_date TEXT NOT NULL,
    delivery_mode TEXT NOT NULL
        CHECK(delivery_mode IN ('scheduled', 'manual')),
    report_sha256 TEXT NOT NULL
        CHECK(length(report_sha256) = 64),
    part_count INTEGER NOT NULL
        CHECK(part_count BETWEEN 1 AND 20),
    reserved_at_utc TEXT NOT NULL
) STRICT
"""

PART_SQL = """
CREATE TABLE report_parts (
    report_id TEXT NOT NULL,
    part_number INTEGER NOT NULL
        CHECK(part_number BETWEEN 1 AND 20),
    message_sha256 TEXT NOT NULL
        CHECK(length(message_sha256) = 64),
    PRIMARY KEY (report_id, part_number),
    FOREIGN KEY (report_id)
        REFERENCES reports(report_id)
) STRICT
"""

OUTCOME_SQL = """
CREATE TABLE report_outcomes (
    report_id TEXT NOT NULL,
    part_number INTEGER NOT NULL,
    status TEXT NOT NULL
        CHECK(status IN (
            'SENT',
            'FAILED',
            'UNCERTAIN',
            'BLOCKED',
            'SUPPRESSED',
            'NOT_ATTEMPTED'
        )),
    message_id INTEGER,
    recorded_at_utc TEXT NOT NULL,
    PRIMARY KEY (report_id, part_number),
    FOREIGN KEY (report_id, part_number)
        REFERENCES report_parts(report_id, part_number),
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
) STRICT
"""

SCHEMA = {
    "reports": REPORT_SQL,
    "report_parts": PART_SQL,
    "report_outcomes": OUTCOME_SQL,
}

for table in (
    "reports",
    "report_parts",
    "report_outcomes",
):
    for operation in ("UPDATE", "DELETE"):

        name = f"{table}_no_{operation.lower()}"

        SCHEMA[name] = f"""
        CREATE TRIGGER {name}
        BEFORE {operation} ON {table}
        BEGIN
            SELECT RAISE(
                ABORT,
                'Daily report history is immutable'
            );
        END
        """


def require(condition, message):
    if not condition:
        raise DailyReportDeliveryError(message)


def normalize_sql(sql):
    return " ".join(sql.strip().rstrip(";").split())


def sha256_text(value):
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def delivery_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_REPORT_DELIVERY_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and d.notifications_authorized(
            authorized=True,
        )
        and t.transport_authorized(
            authorized=True,
        )
        and b.budget_authorized(
            authorized=True,
        )
    )


def validate_measurement_date(value):

    require(
        type(value) is str
        and re.fullmatch(
            r"\d{4}-\d{2}-\d{2}",
            value,
        )
        is not None,
        "Invalid measurement date.",
    )

    parsed = date.fromisoformat(value)

    require(
        parsed.isoformat() == value and parsed < rm.utc_now().date(),
        "Measurement date must be a completed UTC day.",
    )

    return value


def build_report_id(
    measurement_date,
    *,
    delivery_mode,
    manual_request_id=None,
):

    validate_measurement_date(measurement_date)

    require(
        delivery_mode in ("scheduled", "manual"),
        "Invalid report delivery mode.",
    )

    if delivery_mode == "scheduled":

        require(
            manual_request_id is None,
            "Unexpected manual request identity.",
        )

        return f"scheduled:{measurement_date}"

    require(
        type(manual_request_id) is str
        and re.fullmatch(
            r"[0-9a-f]{32}",
            manual_request_id,
        )
        is not None,
        "Invalid manual report request identity.",
    )

    return f"manual:{measurement_date}:" f"{manual_request_id}"


def validate_messages(messages):

    require(
        type(messages) in (tuple, list),
        "Invalid report message collection.",
    )

    require(
        1 <= len(messages) <= MAX_REPORT_PARTS,
        "Invalid report part count.",
    )

    normalized = tuple(messages)

    for message in normalized:

        require(
            type(message) is str and bool(message.strip()),
            "Invalid report message.",
        )

        require(
            len(message.encode("utf-16-le")) // 2 <= MAX_MESSAGE_UNITS,
            "Report message exceeds Telegram limit.",
        )

    return normalized


def report_checksum(messages):

    messages = validate_messages(messages)

    payload = json.dumps(
        messages,
        ensure_ascii=True,
        separators=(",", ":"),
        allow_nan=False,
    )

    return sha256_text(payload)


class DailyReportDeliveryStore:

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
                    "Unexpected database objects.",
                )

                for sql in SCHEMA.values():
                    connection.execute(sql)

                connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

            require(
                connection.execute("PRAGMA user_version").fetchone()[0]
                == SCHEMA_VERSION,
                "Unsupported report delivery schema.",
            )

            rows = connection.execute("""
                SELECT name, sql
                FROM sqlite_master
                WHERE name NOT LIKE 'sqlite_%'
                """).fetchall()

            require(
                {name: normalize_sql(sql) for name, sql in rows}
                == {name: normalize_sql(sql) for name, sql in SCHEMA.items()},
                "Report delivery schema mismatch.",
            )

            require(
                connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
                "Report delivery integrity failure.",
            )

            require(
                not connection.execute("PRAGMA foreign_key_check").fetchall(),
                "Report delivery reference failure.",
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
        *,
        measurement_date,
        delivery_mode,
        messages,
        manual_request_id=None,
        authorized=False,
    ):

        require(
            delivery_authorized(
                authorized=authorized,
            ),
            "Daily report delivery is not authorized.",
        )

        report_id = build_report_id(
            measurement_date,
            delivery_mode=delivery_mode,
            manual_request_id=manual_request_id,
        )

        messages = validate_messages(messages)

        checksum = report_checksum(messages)

        with self._transaction(
            write=True,
        ) as connection:

            require(
                delivery_authorized(
                    authorized=authorized,
                ),
                "Report delivery authorization revoked.",
            )

            existing = connection.execute(
                """
                SELECT report_id
                FROM reports
                WHERE report_id = ?
                """,
                (report_id,),
            ).fetchone()

            if existing is not None:

                return {
                    "reserved": False,
                    "report_id": report_id,
                }

            connection.execute(
                """
                INSERT INTO reports (
                    report_id,
                    measurement_date,
                    delivery_mode,
                    report_sha256,
                    part_count,
                    reserved_at_utc
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    measurement_date,
                    delivery_mode,
                    checksum,
                    len(messages),
                    rm.utc_now().isoformat(),
                ),
            )

            for number, message in enumerate(
                messages,
                start=1,
            ):

                connection.execute(
                    """
                    INSERT INTO report_parts (
                        report_id,
                        part_number,
                        message_sha256
                    )
                    VALUES (?, ?, ?)
                    """,
                    (
                        report_id,
                        number,
                        sha256_text(message),
                    ),
                )

        return {
            "reserved": True,
            "report_id": report_id,
            "report_sha256": checksum,
            "part_count": len(messages),
        }

    def record_outcome(
        self,
        *,
        report_id,
        part_number,
        message,
        status,
        message_id=None,
    ):

        require(
            status in ALLOWED_OUTCOMES,
            "Invalid report delivery outcome.",
        )

        require(
            type(part_number) is int and 1 <= part_number <= MAX_REPORT_PARTS,
            "Invalid report part number.",
        )

        if status == "SENT":

            require(
                type(message_id) is int and 0 < message_id <= 2**63 - 1,
                "Invalid Telegram message ID.",
            )

        else:

            require(
                message_id is None,
                "Unexpected Telegram message ID.",
            )

        with self._transaction(
            write=True,
        ) as connection:

            part = connection.execute(
                """
                SELECT message_sha256
                FROM report_parts
                WHERE report_id = ?
                  AND part_number = ?
                """,
                (report_id, part_number),
            ).fetchone()

            require(
                part is not None and part[0] == sha256_text(message),
                "Report part checksum mismatch.",
            )

            connection.execute(
                """
                INSERT INTO report_outcomes (
                    report_id,
                    part_number,
                    status,
                    message_id,
                    recorded_at_utc
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    report_id,
                    part_number,
                    status,
                    message_id,
                    rm.utc_now().isoformat(),
                ),
            )

    def snapshot(self):

        with self._transaction() as connection:

            report_count = connection.execute(
                "SELECT COUNT(*) FROM reports"
            ).fetchone()[0]

            part_count = connection.execute(
                "SELECT COUNT(*) FROM report_parts"
            ).fetchone()[0]

            outcomes = dict(connection.execute("""
                    SELECT status, COUNT(*)
                    FROM report_outcomes
                    GROUP BY status
                    """).fetchall())

            require(
                set(outcomes) <= ALLOWED_OUTCOMES,
                "Invalid stored report outcome.",
            )

            return {
                "schema_version": SCHEMA_VERSION,
                "report_count": report_count,
                "reserved_parts": part_count,
                "outcomes": outcomes,
                "unresolved_parts": (part_count - sum(outcomes.values())),
                "live_delivery_ready": (LIVE_REPORT_DELIVERY_READY),
                "automatic_retry_enabled": False,
                "automatic_resend_enabled": False,
                "automatic_resume_enabled": False,
            }


def deliver_daily_report(
    *,
    measurement_date,
    daily_manifest_path,
    execution_report_path,
    delivery_mode="scheduled",
    manual_request_id=None,
    authorized=False,
):

    result = {
        "status": "BLOCKED",
        "report_id": None,
        "part_count": 0,
        "sent_parts": 0,
        "request_attempts": 0,
        "part_outcomes": [],
        "manual_review_required": False,
        "automatic_retry_enabled": False,
        "automatic_resend_enabled": False,
        "automatic_resume_enabled": False,
        "execution_authorized": False,
    }

    if not delivery_authorized(
        authorized=authorized,
    ):
        return result

    preferences = NotificationPreferenceStore()
    store = DailyReportDeliveryStore()

    try:

        report_id = build_report_id(
            measurement_date,
            delivery_mode=delivery_mode,
            manual_request_id=manual_request_id,
        )

        result["report_id"] = report_id

        if not preferences.snapshot().notifications_enabled:

            result["status"] = "SUPPRESSED"
            return result

        collected = collect_daily_report(
            measurement_date=measurement_date,
            daily_manifest_path=daily_manifest_path,
            execution_report_path=execution_report_path,
        )

        messages = validate_messages(collected["messages"])

        chat_id = int(os.environ[c.ADMIN_CHAT_ENV])

        payloads = tuple(
            t.build_message_payload(
                chat_id,
                message,
            )
            for message in messages
        )

        reservation = store.reserve(
            measurement_date=measurement_date,
            delivery_mode=delivery_mode,
            messages=messages,
            manual_request_id=manual_request_id,
            authorized=authorized,
        )

    except Exception:

        result["status"] = "PREPARATION_FAILED"
        return result

    if not reservation["reserved"]:

        result["status"] = "DUPLICATE_BLOCKED"
        return result

    result["part_count"] = len(messages)

    stop_delivery = False

    for number, (message, payload) in enumerate(
        zip(messages, payloads),
        start=1,
    ):

        message_id = None
        request_started = False

        if stop_delivery:

            outcome = "NOT_ATTEMPTED"

        else:

            try:

                if not preferences.snapshot().notifications_enabled:

                    outcome = "SUPPRESSED"

                elif not delivery_authorized(
                    authorized=authorized,
                ):

                    outcome = "BLOCKED"

                else:

                    request_started = True

                    response = t.execute_request(
                        t.TelegramMethod.SEND_MESSAGE,
                        payload,
                        authorized=True,
                    )

                    if response.request_attempted:

                        result["request_attempts"] += 1

                    if (
                        response.status == "SUCCESS"
                        and response.request_attempted is True
                    ):

                        candidate_id = response.result["message_id"]

                        require(
                            type(candidate_id) is int and 0 < candidate_id <= 2**63 - 1,
                            "Invalid Telegram message ID.",
                        )

                        message_id = candidate_id
                        outcome = "SENT"

                    elif response.request_attempted:

                        outcome = "UNCERTAIN"

                    elif response.status in (
                        "BLOCKED",
                        "BUDGET_BLOCKED",
                    ):

                        outcome = "BLOCKED"

                    else:

                        outcome = "FAILED"

            except Exception:

                outcome = "UNCERTAIN" if request_started else "FAILED"

                message_id = None

        try:

            store.record_outcome(
                report_id=report_id,
                part_number=number,
                message=message,
                status=outcome,
                message_id=message_id,
            )

        except Exception:

            result["status"] = "OUTCOME_RECORDING_FAILED"
            result["manual_review_required"] = True

            return result

        result["part_outcomes"].append(
            {
                "part_number": number,
                "status": outcome,
                "message_id": message_id,
            }
        )

        if outcome == "SENT":

            result["sent_parts"] += 1

        else:

            stop_delivery = True

            if outcome == "UNCERTAIN":

                result["manual_review_required"] = True

    if result["sent_parts"] == len(messages):

        result["status"] = "SENT"

    elif result["manual_review_required"]:

        result["status"] = "UNCERTAIN"

    elif result["sent_parts"] > 0:

        result["status"] = "PARTIAL"

    else:

        result["status"] = "NOT_DELIVERED"

    return result
