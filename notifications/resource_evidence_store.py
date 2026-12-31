"""Persistent resource monitoring evidence and observation history."""

from __future__ import annotations

import hashlib
import json
import sqlite3

from contextlib import contextmanager
from dataclasses import asdict
from pathlib import Path

from notifications import resource_monitor as rm
from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "resource_evidence" / "observations.sqlite3"
)

SCHEMA_VERSION = 1
MAX_PAYLOAD_BYTES = 16_000


class ResourceEvidenceError(RuntimeError):
    """Invalid or unavailable persistent resource evidence."""


TABLE_SQL = """
CREATE TABLE resource_observations (
    observation_id INTEGER PRIMARY KEY,
    provider TEXT NOT NULL,
    metric TEXT NOT NULL,
    recorded_at_utc TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    payload_sha256 TEXT NOT NULL UNIQUE
        CHECK(length(payload_sha256) = 64)
) STRICT
"""

INDEX_SQL = """
CREATE INDEX resource_observation_lookup
ON resource_observations (
    provider,
    metric,
    observation_id
)
"""

UPDATE_TRIGGER_SQL = """
CREATE TRIGGER resource_observations_no_update
BEFORE UPDATE ON resource_observations
BEGIN
    SELECT RAISE(ABORT, 'Resource history is immutable');
END
"""

DELETE_TRIGGER_SQL = """
CREATE TRIGGER resource_observations_no_delete
BEFORE DELETE ON resource_observations
BEGIN
    SELECT RAISE(ABORT, 'Resource history is immutable');
END
"""

SCHEMA = {
    "resource_observations": TABLE_SQL,
    "resource_observation_lookup": INDEX_SQL,
    "resource_observations_no_update": UPDATE_TRIGGER_SQL,
    "resource_observations_no_delete": DELETE_TRIGGER_SQL,
}


def require(condition, message):
    if not condition:
        raise ResourceEvidenceError(message)


def normalize_sql(sql):
    return " ".join(sql.strip().rstrip(";").split())


def canonical_payload(metric):
    rm.validate_metric(metric)

    payload = json.dumps(
        asdict(metric),
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=True,
        allow_nan=False,
    )

    require(
        len(payload.encode("utf-8")) <= MAX_PAYLOAD_BYTES,
        "Resource evidence payload too large.",
    )

    return payload


def payload_checksum(payload):
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def decode_metric(payload, checksum):
    require(
        type(payload) is str,
        "Invalid stored resource payload.",
    )

    require(
        len(payload.encode("utf-8")) <= MAX_PAYLOAD_BYTES,
        "Stored resource payload too large.",
    )

    require(
        payload_checksum(payload) == checksum,
        "Resource evidence checksum mismatch.",
    )

    try:
        data = json.loads(payload)

        data["provider"] = rm.Provider(data["provider"])

        if data["source"] is not None:
            data["source"] = rm.EvidenceSource(data["source"])

        metric = rm.ResourceMetric(**data)

        rm.validate_metric(metric)

        require(
            canonical_payload(metric) == payload,
            "Noncanonical resource evidence.",
        )

        return metric

    except Exception as exc:
        raise ResourceEvidenceError("Stored resource evidence is invalid.") from exc


def validate_schema(connection):
    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported resource evidence schema.",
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
        "Resource evidence schema mismatch.",
    )

    integrity = connection.execute("PRAGMA quick_check").fetchall()

    require(
        integrity == [("ok",)],
        "Resource evidence database integrity failure.",
    )


class ResourceEvidenceStore:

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
                        "Unexpected existing database objects.",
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
        """Explicitly initialize local evidence storage."""

        with self._transaction(
            write=True,
            initialize=True,
        ):
            pass

        return self.snapshot()

    def _decode_row(self, row):
        (
            observation_id,
            provider,
            metric_name,
            recorded_at,
            payload,
            checksum,
        ) = row

        require(
            type(observation_id) is int and observation_id > 0,
            "Invalid observation identifier.",
        )

        recorded = rm.parse_utc_timestamp(recorded_at)

        require(
            recorded <= rm.utc_now(),
            "Resource recording time is in the future.",
        )

        metric = decode_metric(payload, checksum)

        require(
            metric.provider.value == provider and metric.metric == metric_name,
            "Stored resource identity mismatch.",
        )

        return {
            "observation_id": observation_id,
            "recorded_at_utc": recorded_at,
            "payload_sha256": checksum,
            "metric": metric,
        }

    def record(self, metric, *, authorized=False):
        """Record one explicitly approved resource observation."""

        require(
            authorized is True,
            "Explicit resource recording approval required.",
        )

        rm.validate_metric(metric)

        payload = canonical_payload(metric)
        checksum = payload_checksum(payload)

        with self._transaction(write=True) as connection:

            now = rm.utc_now()

            rm.evaluate_metric(metric, now=now)

            existing = connection.execute(
                """
                SELECT observation_id, provider, metric,
                       recorded_at_utc, payload_json,
                       payload_sha256
                FROM resource_observations
                WHERE payload_sha256 = ?
                """,
                (checksum,),
            ).fetchone()

            if existing is not None:
                decoded = self._decode_row(existing)

                require(
                    canonical_payload(decoded["metric"]) == payload,
                    "Resource evidence checksum conflict.",
                )

                return {
                    "status": "DUPLICATE",
                    "observation_id": decoded["observation_id"],
                    "payload_sha256": checksum,
                }

            history = connection.execute(
                """
                SELECT observation_id, provider, metric,
                       recorded_at_utc, payload_json,
                       payload_sha256
                FROM resource_observations
                WHERE provider = ? AND metric = ?
                ORDER BY observation_id DESC
                """,
                (metric.provider.value, metric.metric),
            )

            current_time = (
                rm.parse_utc_timestamp(metric.observed_at_utc)
                if metric.observed_at_utc is not None
                else None
            )

            for row in history:
                previous = self._decode_row(row)
                previous_metric = previous["metric"]

                previous_recorded = rm.parse_utc_timestamp(
                    previous["recorded_at_utc"]
                )

                require(
                    now >= previous_recorded,
                    "Resource recording clock regression.",
                )

                if (
                    current_time is not None
                    and previous_metric.observed_at_utc is not None
                ):
                    previous_time = rm.parse_utc_timestamp(
                        previous_metric.observed_at_utc
                    )

                    require(
                        current_time > previous_time,
                        "Older or conflicting observation.",
                    )

            cursor = connection.execute(
                """
                INSERT INTO resource_observations (
                    provider,
                    metric,
                    recorded_at_utc,
                    payload_json,
                    payload_sha256
                )
                VALUES (?, ?, ?, ?, ?)
                """,
                (
                    metric.provider.value,
                    metric.metric,
                    now.isoformat(),
                    payload,
                    checksum,
                ),
            )

            return {
                "status": "RECORDED",
                "observation_id": cursor.lastrowid,
                "payload_sha256": checksum,
            }

    def latest(self, provider, metric_name):
        """Read the latest observation for one metric."""

        require(
            type(provider) is rm.Provider,
            "Unsupported provider.",
        )

        require(
            metric_name in rm.PROVIDER_METRICS[provider],
            "Unsupported resource metric.",
        )

        with self._transaction() as connection:

            row = connection.execute(
                """
                SELECT observation_id, provider, metric,
                       recorded_at_utc, payload_json,
                       payload_sha256
                FROM resource_observations
                WHERE provider = ? AND metric = ?
                ORDER BY observation_id DESC
                LIMIT 1
                """,
                (provider.value, metric_name),
            ).fetchone()

            if row is None:
                return None

            return self._decode_row(row)

    def snapshot(self):
        """Read the latest stored observations."""

        with self._transaction() as connection:

            rows = connection.execute("""
                SELECT observation_id, provider, metric,
                       recorded_at_utc, payload_json,
                       payload_sha256
                FROM resource_observations
                WHERE observation_id IN (
                    SELECT MAX(observation_id)
                    FROM resource_observations
                    GROUP BY provider, metric
                )
                ORDER BY provider, metric
                """).fetchall()

            observations = tuple(self._decode_row(row) for row in rows)

            count = connection.execute("""
                SELECT COUNT(*)
                FROM resource_observations
                """).fetchone()[0]

            now = rm.utc_now()

            decisions = tuple(
                rm.evaluate_metric(
                    observation["metric"],
                    now=now,
                )
                for observation in observations
            )

            return {
                "schema_version": SCHEMA_VERSION,
                "observed_at_utc": now.isoformat(),
                "historical_observation_count": count,
                "latest_observation_count": len(observations),
                "observations": observations,
                "decisions": decisions,
                "provider_billing_verified": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
            }
