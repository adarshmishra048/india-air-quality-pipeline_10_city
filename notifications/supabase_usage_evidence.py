"""Persistent archive of unverified Supabase usage evidence."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3

from contextlib import contextmanager
from pathlib import Path

from notifications import supabase_usage_collector as uc

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "supabase_usage_evidence" / "evidence.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_USAGE_EVIDENCE_READY = False

AUTHORIZATION_ENV = "PIPELINE_SUPABASE_USAGE_EVIDENCE_ENABLED"

MAX_PAYLOAD_BYTES = 4_000_000

ALLOWED_STATUSES = frozenset(
    {
        "COLLECTED_UNVERIFIED",
        "PARTIAL",
        "FAILED",
    }
)


# ==================================================
# DATABASE SCHEMA
# ==================================================

SCHEMA_STATEMENTS = (
    """
    CREATE TABLE usage_evidence (
        evidence_id INTEGER PRIMARY KEY,
        recorded_at_utc TEXT NOT NULL,
        collection_status TEXT NOT NULL
            CHECK (
                collection_status IN (
                    'COLLECTED_UNVERIFIED',
                    'PARTIAL',
                    'FAILED'
                )
            ),
        payload_json TEXT NOT NULL,
        payload_sha256 TEXT NOT NULL UNIQUE
            CHECK (length(payload_sha256) = 64)
    ) STRICT
    """,
    """
    CREATE TRIGGER usage_evidence_no_update
    BEFORE UPDATE ON usage_evidence
    BEGIN
        SELECT RAISE(
            ABORT,
            'Usage evidence is immutable'
        );
    END
    """,
    """
    CREATE TRIGGER usage_evidence_no_delete
    BEFORE DELETE ON usage_evidence
    BEGIN
        SELECT RAISE(
            ABORT,
            'Usage evidence is immutable'
        );
    END
    """,
)


# ==================================================
# ERRORS AND AUTHORIZATION
# ==================================================


class SupabaseUsageEvidenceError(RuntimeError):
    pass


def require(condition, message):

    if not condition:
        raise SupabaseUsageEvidenceError(message)


def evidence_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_USAGE_EVIDENCE_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and uc.collection_authorized(authorized=True)
    )


# ==================================================
# EVIDENCE VALIDATION
# ==================================================


def validate_collection_result(result):

    require(
        type(result) is dict,
        "Invalid collection evidence.",
    )

    require(
        type(result.get("schema_version")) is int
        and result["schema_version"] == SCHEMA_VERSION
        and result.get("provider") == "supabase"
        and result.get("status") in ALLOWED_STATUSES,
        "Unexpected collection evidence structure.",
    )

    for field in (
        "quota_verified",
        "billing_period_verified",
        "provider_freshness_verified",
        "provider_billing_verified",
        "evidence_persisted",
        "new_operations_allowed",
        "execution_authorized",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
    ):

        require(
            result.get(field) is False,
            "Unsafe collection evidence flags.",
        )

    start, end = uc.validate_usage_window(
        result.get("window_start_at"),
        result.get("window_end_at"),
    )

    require(
        end <= uc.utc_now(),
        "Future collection evidence.",
    )

    meters = result.get("parsed_meter_evidence")
    observations = result.get("resource_observations")

    require(
        type(meters) is dict and type(observations) is dict,
        "Invalid collected evidence mappings.",
    )

    require(
        set(meters).issubset(set(uc.SUPPORTED_METRICS.values()))
        and set(observations).issubset(set(uc.SUPPORTED_METRICS)),
        "Unexpected evidence identifiers.",
    )

    successful = result.get("successful_meter_count")
    failed = result.get("failed_meter_count")
    invoked = result.get("usage_fetch_invocation_count")

    require(
        type(successful) is int
        and type(failed) is int
        and type(invoked) is int
        and 0 <= successful <= 9
        and 0 <= failed <= 1
        and 0 <= invoked <= 9
        and successful == len(meters)
        and successful + failed == invoked,
        "Invalid collection counters.",
    )

    expected_observations = {
        metric_name
        for metric_name, meter_id in uc.SUPPORTED_METRICS.items()
        if meter_id in meters
    }

    require(
        set(observations) == expected_observations,
        "Incomplete resource evidence mapping.",
    )

    for meter_id, evidence in meters.items():

        require(
            type(evidence) is dict
            and evidence.get("meter_id") == meter_id
            and evidence.get("provider") == "supabase"
            and evidence.get("status") == "PARSED"
            and evidence.get("execution_authorized") is False,
            "Invalid parsed meter evidence.",
        )

    for metric_name, observation in observations.items():

        require(
            type(observation) is dict
            and observation.get("metric") == metric_name
            and observation.get("meter_id") == uc.SUPPORTED_METRICS[metric_name]
            and observation.get("provider") == "supabase"
            and observation.get("execution_authorized") is False
            and observation.get("new_operations_allowed") is False
            and observation.get("quota_verified") is False
            and observation.get("limit") is None
            and observation.get("percentage") is None,
            "Invalid resource observation.",
        )

        used = observation.get("used")

        if used is not None:
            uc.validate_quantity(used)

    status = result["status"]

    if status == "COLLECTED_UNVERIFIED":

        require(
            successful == 9 and failed == 0 and len(observations) == 11,
            "Incomplete successful collection.",
        )

    elif status == "PARTIAL":

        require(
            successful > 0,
            "Invalid partial collection.",
        )

    else:

        require(
            successful == 0,
            "Invalid failed collection.",
        )

    return result


# ==================================================
# CANONICAL JSON AND CHECKSUMS
# ==================================================


def canonical_payload(result):

    validate_collection_result(result)

    try:

        payload = json.dumps(
            result,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )

    except (TypeError, ValueError, RecursionError):

        raise SupabaseUsageEvidenceError("Invalid evidence serialization.") from None

    require(
        0 < len(payload.encode("utf-8")) <= MAX_PAYLOAD_BYTES,
        "Evidence payload exceeds size limit.",
    )

    return payload


def payload_checksum(payload):

    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def normalize_sql(value):

    return " ".join(value.strip().rstrip(";").split()).lower()


# ==================================================
# DATABASE VALIDATION
# ==================================================


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unexpected evidence schema version.",
    )

    actual = {normalize_sql(sql) for (sql,) in connection.execute("""
            SELECT sql
            FROM sqlite_master
            WHERE name NOT LIKE 'sqlite_%'
            """) if sql is not None}

    expected = {normalize_sql(statement) for statement in SCHEMA_STATEMENTS}

    require(
        actual == expected,
        "Evidence database schema mismatch.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "Evidence database integrity failure.",
    )


def decode_evidence_row(row):

    require(
        type(row) is tuple and len(row) == 5,
        "Invalid stored evidence row.",
    )

    (
        evidence_id,
        recorded_at,
        status,
        payload,
        checksum,
    ) = row

    require(
        type(evidence_id) is int
        and evidence_id > 0
        and type(payload) is str
        and 0 < len(payload.encode("utf-8")) <= MAX_PAYLOAD_BYTES
        and payload_checksum(payload) == checksum,
        "Stored evidence checksum mismatch.",
    )

    recorded = uc.parse_usage_timestamp(recorded_at)

    require(
        recorded.isoformat() == recorded_at and recorded <= uc.utc_now(),
        "Invalid evidence timestamp.",
    )

    try:

        decoded = json.loads(
            payload,
            object_pairs_hook=(uc.reject_duplicate_json_keys),
            parse_constant=(uc.reject_nonfinite_json),
        )

    except (ValueError, RecursionError):

        raise SupabaseUsageEvidenceError("Invalid stored evidence JSON.") from None

    require(
        canonical_payload(decoded) == payload and decoded["status"] == status,
        "Stored evidence validation failed.",
    )

    return {
        "evidence_id": evidence_id,
        "recorded_at_utc": recorded_at,
        "collection_status": status,
        "payload_sha256": checksum,
        "collection_result": decoded,
        "evidence_persisted": True,
        "provider_billing_verified": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
    }


# ==================================================
# PERSISTENT EVIDENCE STORE
# ==================================================


class SupabaseUsageEvidenceStore:

    def __init__(self, path=None):

        self.path = DEFAULT_PATH if path is None else Path(path)

    @contextmanager
    def _transaction(
        self,
        *,
        write=False,
        initialize=False,
    ):

        if initialize:
            prepare_file(self.path)

        validate_path(self.path)

        mode = "rw" if write else "ro"

        connection = sqlite3.connect(
            f"{self.path.absolute().as_uri()}?mode={mode}",
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            connection.execute("PRAGMA recursive_triggers = ON")

            if write:

                connection.execute("PRAGMA synchronous = FULL")

                connection.execute("BEGIN IMMEDIATE")

            else:

                connection.execute("PRAGMA query_only = ON")

                connection.execute("BEGIN")

            if initialize:

                version = connection.execute("PRAGMA user_version").fetchone()[0]

                objects = connection.execute("""
                    SELECT name
                    FROM sqlite_master
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                if version == 0 and not objects:

                    for statement in SCHEMA_STATEMENTS:
                        connection.execute(statement)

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

        return True

    def record(
        self,
        result,
        *,
        authorized=False,
    ):

        require(
            evidence_authorized(
                authorized=authorized,
            ),
            "Evidence recording is disabled.",
        )

        payload = canonical_payload(result)
        checksum = payload_checksum(payload)

        with self._transaction(write=True) as connection:

            require(
                evidence_authorized(
                    authorized=authorized,
                ),
                "Evidence authorization revoked.",
            )

            existing = connection.execute(
                """
                SELECT evidence_id,
                       recorded_at_utc,
                       collection_status,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                WHERE payload_sha256 = ?
                """,
                (checksum,),
            ).fetchone()

            if existing is not None:

                evidence = decode_evidence_row(existing)

                return {
                    **evidence,
                    "status": "DUPLICATE",
                }

            now = uc.utc_now().isoformat()

            latest = connection.execute("""
                SELECT recorded_at_utc
                FROM usage_evidence
                ORDER BY evidence_id DESC
                LIMIT 1
                """).fetchone()

            if latest is not None:

                require(
                    uc.parse_usage_timestamp(now)
                    >= uc.parse_usage_timestamp(latest[0]),
                    "Evidence clock regression.",
                )

            cursor = connection.execute(
                """
                INSERT INTO usage_evidence (
                    recorded_at_utc,
                    collection_status,
                    payload_json,
                    payload_sha256
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    now,
                    result["status"],
                    payload,
                    checksum,
                ),
            )

            row = connection.execute(
                """
                SELECT evidence_id,
                       recorded_at_utc,
                       collection_status,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                WHERE evidence_id = ?
                """,
                (cursor.lastrowid,),
            ).fetchone()

            evidence = decode_evidence_row(row)

            return {
                **evidence,
                "status": "RECORDED",
            }

    def latest(self):

        with self._transaction() as connection:

            row = connection.execute("""
                SELECT evidence_id,
                       recorded_at_utc,
                       collection_status,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                ORDER BY evidence_id DESC
                LIMIT 1
                """).fetchone()

            if row is None:
                return None

            return decode_evidence_row(row)

    def snapshot(self):

        with self._transaction() as connection:

            count = connection.execute(
                "SELECT COUNT(*) FROM usage_evidence"
            ).fetchone()[0]

            return {
                "schema_version": SCHEMA_VERSION,
                "provider": "supabase",
                "evidence_count": count,
                "provider_billing_verified": False,
                "new_operations_allowed": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
            }
