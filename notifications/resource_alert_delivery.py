"""Budget-protected delivery of resource threshold alerts."""

from __future__ import annotations

import os
import sqlite3

from contextlib import contextmanager
from pathlib import Path

from notifications import resource_monitor as rm
from notifications import telegram_transport as t
from notifications import telegram_budget as b
from notifications import dispatcher as d
from notifications import controls as c

from notifications.preferences import (
    NotificationPreferenceStore,
)

from notifications.resource_alert_state import (
    ResourceAlertStateStore,
    ALLOWED_STATUSES,
)

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "resource_alert_delivery" / "history.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_ALERT_DELIVERY_READY = False

AUTHORIZATION_ENV = "PIPELINE_RESOURCE_ALERT_DELIVERY_ENABLED"

MAX_ALERTS_PER_MESSAGE = 18
MAX_MESSAGE_UNITS = 4096


class ResourceAlertDeliveryError(RuntimeError):
    """Invalid resource alert delivery operation."""


RESERVATION_SQL = """
CREATE TABLE alert_reservations (
    transition_id INTEGER PRIMARY KEY,
    reserved_at_utc TEXT NOT NULL
) STRICT
"""

OUTCOME_SQL = """
CREATE TABLE alert_outcomes (
    transition_id INTEGER PRIMARY KEY,
    status TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    FOREIGN KEY (transition_id)
        REFERENCES alert_reservations(transition_id)
) STRICT
"""

SCHEMA = {
    "alert_reservations": RESERVATION_SQL,
    "alert_outcomes": OUTCOME_SQL,
}

for table in (
    "alert_reservations",
    "alert_outcomes",
):
    for operation in ("UPDATE", "DELETE"):

        name = f"{table}_no_{operation.lower()}"

        SCHEMA[name] = f"""
        CREATE TRIGGER {name}
        BEFORE {operation} ON {table}
        BEGIN
            SELECT RAISE(
                ABORT,
                'Alert delivery history is immutable'
            );
        END
        """


ALLOWED_OUTCOMES = frozenset(
    {
        "SENT",
        "SUPPRESSED",
        "BLOCKED",
        "FAILED",
        "UNCERTAIN",
    }
)


def require(condition, message):
    if not condition:
        raise ResourceAlertDeliveryError(message)


def normalize_sql(sql):
    return " ".join(sql.strip().rstrip(";").split())


def delivery_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_ALERT_DELIVERY_READY is True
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


def validate_transition_id(value):

    require(
        type(value) is int and 0 < value <= 2**63 - 1,
        "Invalid resource transition ID.",
    )

    return value


class ResourceAlertDeliveryStore:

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
                "Unsupported alert delivery schema.",
            )

            rows = connection.execute("""
                SELECT name, sql
                FROM sqlite_master
                WHERE name NOT LIKE 'sqlite_%'
                """).fetchall()

            require(
                {name: normalize_sql(sql) for name, sql in rows}
                == {name: normalize_sql(sql) for name, sql in SCHEMA.items()},
                "Alert delivery schema mismatch.",
            )

            require(
                connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
                "Alert delivery integrity failure.",
            )

            require(
                not connection.execute("PRAGMA foreign_key_check").fetchall(),
                "Alert delivery reference failure.",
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
        transition_ids,
        *,
        authorized=False,
    ):

        require(
            delivery_authorized(
                authorized=authorized,
            ),
            "Alert delivery is not authorized.",
        )

        ids = tuple(validate_transition_id(value) for value in transition_ids)

        require(
            0 < len(ids) <= MAX_ALERTS_PER_MESSAGE and len(ids) == len(set(ids)),
            "Invalid transition batch.",
        )

        reserved = []

        with self._transaction(
            write=True,
        ) as connection:

            require(
                delivery_authorized(
                    authorized=authorized,
                ),
                "Alert delivery authorization revoked.",
            )

            now = rm.utc_now().isoformat()

            for transition_id in ids:

                cursor = connection.execute(
                    """
                    INSERT INTO alert_reservations (
                        transition_id,
                        reserved_at_utc
                    )
                    VALUES (?, ?)
                    ON CONFLICT(transition_id)
                    DO NOTHING
                    """,
                    (transition_id, now),
                )

                if cursor.rowcount == 1:
                    reserved.append(transition_id)

        return tuple(reserved)

    def record_outcome(
        self,
        transition_ids,
        status,
    ):

        require(
            status in ALLOWED_OUTCOMES,
            "Invalid alert delivery outcome.",
        )

        ids = tuple(validate_transition_id(value) for value in transition_ids)

        require(
            0 < len(ids) <= MAX_ALERTS_PER_MESSAGE and len(ids) == len(set(ids)),
            "Invalid outcome batch.",
        )

        with self._transaction(
            write=True,
        ) as connection:

            now = rm.utc_now().isoformat()

            for transition_id in ids:

                connection.execute(
                    """
                    INSERT INTO alert_outcomes (
                        transition_id,
                        status,
                        recorded_at_utc
                    )
                    VALUES (?, ?, ?)
                    """,
                    (transition_id, status, now),
                )

    def snapshot(self):

        with self._transaction() as connection:

            reservations = connection.execute("""
                SELECT COUNT(*)
                FROM alert_reservations
                """).fetchone()[0]

            outcomes = dict(connection.execute("""
                    SELECT status, COUNT(*)
                    FROM alert_outcomes
                    GROUP BY status
                    """).fetchall())

            require(
                set(outcomes) <= ALLOWED_OUTCOMES,
                "Invalid stored alert outcome.",
            )

            return {
                "schema_version": SCHEMA_VERSION,
                "reserved_transitions": reservations,
                "outcomes": outcomes,
                "unresolved_reservations": (reservations - sum(outcomes.values())),
                "live_delivery_ready": (LIVE_ALERT_DELIVERY_READY),
                "automatic_retry_enabled": False,
                "automatic_resend_enabled": False,
                "automatic_resume_enabled": False,
            }


def load_alert_candidates(
    transition_ids,
    *,
    alert_store,
):

    require(
        type(alert_store) is ResourceAlertStateStore,
        "Invalid resource alert state store.",
    )

    ids = tuple(validate_transition_id(value) for value in transition_ids)

    require(
        len(ids) <= MAX_ALERTS_PER_MESSAGE and len(ids) == len(set(ids)),
        "Invalid alert candidate batch.",
    )

    candidates = []

    with alert_store._transaction() as connection:

        for transition_id in ids:

            row = connection.execute(
                """
                SELECT provider,
                       metric,
                       previous_status,
                       current_status,
                       percentage,
                       evaluated_at_utc,
                       alert_required
                FROM resource_transitions
                WHERE transition_id = ?
                """,
                (transition_id,),
            ).fetchone()

            require(
                row is not None,
                "Unknown resource transition.",
            )

            (
                provider,
                metric,
                previous,
                current,
                percentage,
                evaluated_at,
                alert_required,
            ) = row

            provider_enum = rm.Provider(provider)

            require(
                metric in rm.PROVIDER_METRICS[provider_enum],
                "Invalid resource metric.",
            )

            require(
                previous is None or previous in ALLOWED_STATUSES,
                "Invalid previous status.",
            )

            require(
                current in ALLOWED_STATUSES,
                "Invalid current status.",
            )

            require(
                alert_required == 1,
                "Transition does not require an alert.",
            )

            require(
                rm.parse_utc_timestamp(evaluated_at) <= rm.utc_now(),
                "Future resource transition.",
            )

            if percentage is not None:
                rm.validate_number(percentage)

            latest_id = connection.execute(
                """
                SELECT MAX(transition_id)
                FROM resource_transitions
                WHERE provider = ?
                  AND metric = ?
                """,
                (provider, metric),
            ).fetchone()[0]

            require(
                latest_id == transition_id,
                "Resource transition has been superseded.",
            )

            candidates.append(
                {
                    "transition_id": transition_id,
                    "provider": provider,
                    "metric": metric,
                    "previous_status": previous,
                    "current_status": current,
                    "percentage": percentage,
                    "evaluated_at_utc": evaluated_at,
                }
            )

    return tuple(candidates)


def format_alert_message(candidates):

    require(
        0 < len(candidates) <= MAX_ALERTS_PER_MESSAGE,
        "Invalid resource alert message batch.",
    )

    lines = [
        "🇮🇳 INDIA AIR QUALITY MONITOR",
        "",
        "⚠️ RESOURCE STATUS CHANGES",
        "",
    ]

    for candidate in candidates:

        provider = candidate["provider"]
        metric = candidate["metric"]
        previous = candidate["previous_status"]
        current = candidate["current_status"]
        percentage = candidate["percentage"]

        lines.append(f"{provider.upper()} · " f"{metric.replace('_', ' ')}")

        lines.append(f"{previous or 'INITIAL'} → {current}")

        if percentage is not None:
            lines.append(f"Observed usage: {percentage:.2f}%")

        lines.append("")

    lines.extend(
        [
            "Provider billing remains unverified.",
            "Unknown usage does not mean zero.",
            "Automatic retry: Disabled",
            "Automatic resume: Disabled",
            "No pipeline execution authorized.",
        ]
    )

    message = "\n".join(lines)

    require(
        len(message.encode("utf-16-le")) // 2 <= MAX_MESSAGE_UNITS,
        "Resource alert exceeds Telegram message limit.",
    )

    return message


def deliver_resource_alerts(
    transition_ids,
    *,
    authorized=False,
):

    result = {
        "status": "BLOCKED",
        "reserved_transitions": 0,
        "request_attempted": False,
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
    delivery_store = ResourceAlertDeliveryStore()
    alert_store = ResourceAlertStateStore()

    reserved = ()
    request_started = False

    try:

        if not preferences.snapshot().notifications_enabled:
            result["status"] = "SUPPRESSED"
            return result

        candidates = load_alert_candidates(
            transition_ids,
            alert_store=alert_store,
        )

        if not candidates:
            result["status"] = "NO_ALERTS"
            return result

        # Validate the complete message before reserving.
        format_alert_message(candidates)

        chat_id = int(os.environ[c.ADMIN_CHAT_ENV])

        reserved = delivery_store.reserve(
            tuple(item["transition_id"] for item in candidates),
            authorized=authorized,
        )

        result["reserved_transitions"] = len(reserved)

        if not reserved:
            result["status"] = "DUPLICATE_BLOCKED"
            return result

        # Re-read the reserved transitions before delivery.
        candidates = load_alert_candidates(
            reserved,
            alert_store=alert_store,
        )

        message = format_alert_message(candidates)

        payload = t.build_message_payload(
            chat_id,
            message,
        )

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

            result["request_attempted"] = response.request_attempted

            if response.status == "SUCCESS" and response.request_attempted is True:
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

        if request_started:
            result["request_attempted"] = None

    if reserved:

        try:

            delivery_store.record_outcome(
                reserved,
                outcome,
            )

        except Exception:

            result["status"] = "OUTCOME_RECORDING_FAILED"

            return result

    result["status"] = outcome

    return result
