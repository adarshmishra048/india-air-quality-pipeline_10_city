"""Persistent service heartbeat tracking."""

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

DEFAULT_PATH = PROJECT_ROOT / "data" / "metadata" / "heartbeat" / "history.sqlite3"

SCHEMA_VERSION = 1

LIVE_HEARTBEAT_READY = False

SERVICE_INTERVALS = {
    "pipeline_scheduler": 300,
    "resource_monitor": 3600,
    "telegram_polling": 60,
    "cloud_watchdog": 3600,
}

GRACE_SECONDS = {
    "pipeline_scheduler": 120,
    "resource_monitor": 900,
    "telegram_polling": 120,
    "cloud_watchdog": 1800,
}


class HeartbeatError(RuntimeError):
    """Invalid heartbeat operation."""


HEARTBEAT_SQL = """
CREATE TABLE heartbeats (
    heartbeat_id INTEGER PRIMARY KEY,
    service TEXT NOT NULL
        CHECK(service IN (
            'pipeline_scheduler',
            'resource_monitor',
            'telegram_polling',
            'cloud_watchdog'
        )),
    recorded_at_utc TEXT NOT NULL
) STRICT
"""

INDEX_SQL = """
CREATE INDEX heartbeat_service_index
ON heartbeats(service, heartbeat_id)
"""

SCHEMA = {
    "heartbeats": HEARTBEAT_SQL,
    "heartbeat_service_index": INDEX_SQL,
}

for operation in ("UPDATE", "DELETE"):

    name = f"heartbeats_no_{operation.lower()}"

    SCHEMA[name] = f"""
    CREATE TRIGGER {name}
    BEFORE {operation} ON heartbeats
    BEGIN
        SELECT RAISE(
            ABORT,
            'Heartbeat history is immutable'
        );
    END
    """


def require(condition, message):

    if not condition:
        raise HeartbeatError(message)


def normalize_sql(sql):

    return " ".join(sql.strip().rstrip(";").split())


def validate_service(service):

    require(
        type(service) is str and service in SERVICE_INTERVALS,
        "Unknown heartbeat service.",
    )

    return service


def evaluate_heartbeat(
    service,
    recorded_at_utc,
    *,
    now=None,
):

    validate_service(service)

    now = rm.utc_now() if now is None else now

    require(
        now.tzinfo is not None and now.utcoffset().total_seconds() == 0,
        "Heartbeat evaluation requires UTC.",
    )

    interval = SERVICE_INTERVALS[service]
    grace = GRACE_SECONDS[service]

    result = {
        "service": service,
        "status": "UNKNOWN",
        "last_heartbeat_utc": recorded_at_utc,
        "age_seconds": None,
        "expected_interval_seconds": interval,
        "grace_seconds": grace,
        "stale_after_seconds": interval + grace,
        "host_offline_confirmed": False,
        "execution_authorized": False,
        "automatic_resume_enabled": False,
    }

    if recorded_at_utc is None:
        return result

    timestamp = rm.parse_utc_timestamp(recorded_at_utc)

    age = (now - timestamp).total_seconds()

    require(
        age >= 0,
        "Heartbeat timestamp is in the future.",
    )

    result["age_seconds"] = round(age, 3)

    result["status"] = "HEALTHY" if age <= interval + grace else "STALE"

    return result


class HeartbeatStore:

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
                    "Unexpected heartbeat database objects.",
                )

                for sql in SCHEMA.values():

                    connection.execute(sql)

                connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

            require(
                connection.execute("PRAGMA user_version").fetchone()[0]
                == SCHEMA_VERSION,
                "Unsupported heartbeat schema.",
            )

            rows = connection.execute("""
                SELECT name, sql
                FROM sqlite_master
                WHERE name NOT LIKE 'sqlite_%'
                """).fetchall()

            require(
                {name: normalize_sql(sql) for name, sql in rows}
                == {name: normalize_sql(sql) for name, sql in SCHEMA.items()},
                "Heartbeat schema mismatch.",
            )

            require(
                connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
                "Heartbeat database integrity failure.",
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

    def record_heartbeat(
        self,
        service,
        *,
        authorized=False,
    ):

        require(
            authorized is True,
            "Explicit heartbeat recording approval required.",
        )

        validate_service(service)

        with self._transaction(
            write=True,
        ) as connection:

            now = rm.utc_now()

            previous = connection.execute(
                """
                SELECT recorded_at_utc
                FROM heartbeats
                WHERE service = ?
                ORDER BY heartbeat_id DESC
                LIMIT 1
                """,
                (service,),
            ).fetchone()

            if previous is not None:

                previous_time = rm.parse_utc_timestamp(previous[0])

                require(
                    now >= previous_time,
                    "Heartbeat clock regression.",
                )

                elapsed = (now - previous_time).total_seconds()

                if elapsed < SERVICE_INTERVALS[service]:

                    return {
                        "status": "NOT_DUE",
                        "service": service,
                        "recorded_at_utc": previous[0],
                        "heartbeat_recorded": False,
                        "execution_authorized": False,
                    }

            cursor = connection.execute(
                """
                INSERT INTO heartbeats (
                    service,
                    recorded_at_utc
                )
                VALUES (?, ?)
                """,
                (
                    service,
                    now.isoformat(),
                ),
            )

            return {
                "status": "RECORDED",
                "service": service,
                "heartbeat_id": cursor.lastrowid,
                "recorded_at_utc": now.isoformat(),
                "heartbeat_recorded": True,
                "execution_authorized": False,
            }

    def snapshot(self):

        with self._transaction() as connection:

            now = rm.utc_now()

            count = connection.execute("SELECT COUNT(*) FROM heartbeats").fetchone()[0]

            services = {}

            for service in SERVICE_INTERVALS:

                row = connection.execute(
                    """
                    SELECT recorded_at_utc
                    FROM heartbeats
                    WHERE service = ?
                    ORDER BY heartbeat_id DESC
                    LIMIT 1
                    """,
                    (service,),
                ).fetchone()

                timestamp = row[0] if row is not None else None

                services[service] = evaluate_heartbeat(
                    service,
                    timestamp,
                    now=now,
                )

            return {
                "schema_version": SCHEMA_VERSION,
                "heartbeat_count": count,
                "service_count": len(services),
                "evaluated_at_utc": now.isoformat(),
                "services": services,
                "live_heartbeat_ready": (LIVE_HEARTBEAT_READY),
                "host_offline_confirmed": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
            }


def collect_heartbeat_status(*, store=None):

    if store is None:

        store = HeartbeatStore()

    require(
        type(store) is HeartbeatStore,
        "Invalid heartbeat store.",
    )

    try:

        return store.snapshot()

    except Exception:

        services = {}

        for service in SERVICE_INTERVALS:

            result = evaluate_heartbeat(
                service,
                None,
            )

            result["status"] = "UNAVAILABLE"

            services[service] = result

        return {
            "schema_version": SCHEMA_VERSION,
            "heartbeat_count": None,
            "service_count": len(services),
            "evaluated_at_utc": (rm.utc_now().isoformat()),
            "services": services,
            "live_heartbeat_ready": False,
            "host_offline_confirmed": False,
            "execution_authorized": False,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
        }
