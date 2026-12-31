"""Persistent evidence for GitHub Actions billing observations."""

from __future__ import annotations

import hashlib
import json
import os
import re
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

from notifications import (
    github_actions_usage_collector as gc,
)

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT
    / "data"
    / "metadata"
    / "github_actions_usage_evidence"
    / "evidence.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_USAGE_EVIDENCE_READY = False

AUTHORIZATION_ENV = "PIPELINE_GITHUB_USAGE_EVIDENCE_ENABLED"

MAX_PAYLOAD_BYTES = 16_000_000

SHA256_PATTERN = re.compile(r"[a-f0-9]{64}")

DECIMAL_PATTERN = re.compile(r"[0-9]{1,32}(?:\.[0-9]{1,18})?")

REQUIRED_FALSE_FIELDS = frozenset(
    {
        "response_completeness_verified",
        "quota_verified",
        "billing_period_verified",
        "provider_freshness_verified",
        "provider_billing_verified",
        "evidence_persisted",
        "new_operations_allowed",
        "execution_authorized",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "automatic_refund_enabled",
    }
)

REQUIRED_UNKNOWN_FIELDS = frozenset(
    {
        "included_compute_used_usd",
        "included_compute_limit_usd",
        "current_storage_used_gb",
        "storage_limit_gb",
    }
)

EXPECTED_FIELDS = (
    frozenset(
        {
            "schema_version",
            "provider",
            "status",
            "billing_year",
            "billing_month",
            "requested_period_start_utc",
            "requested_period_end_utc",
            "collected_at_utc",
            "total_usage_item_count",
            "actions_usage_item_count",
            "execution_minutes",
            "gross_usage_usd",
            "discounts_usd",
            "net_usage_usd",
            "sku_breakdown",
            "usage_records",
            "reference_compute_allowance_usd",
            "reference_storage_allowance_gb",
            "request_reservation_id",
            "request_reserved_at_utc",
            "http_status",
            "http_request_count",
            "request_budget_reserved",
        }
    )
    | REQUIRED_FALSE_FIELDS
    | REQUIRED_UNKNOWN_FIELDS
)

RECORD_FIELDS = frozenset(
    {
        "date",
        "product",
        "sku",
        "unit",
        "quantity",
        "price_per_unit",
        "gross_amount_usd",
        "discount_amount_usd",
        "net_amount_usd",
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
        billing_year INTEGER NOT NULL
            CHECK (billing_year BETWEEN 2020 AND 9998),
        billing_month INTEGER NOT NULL
            CHECK (billing_month BETWEEN 1 AND 12),
        reservation_id INTEGER NOT NULL UNIQUE
            CHECK (reservation_id > 0),
        payload_json TEXT NOT NULL,
        payload_sha256 TEXT NOT NULL UNIQUE
            CHECK (length(payload_sha256) = 64)
    ) STRICT
    """,
    """
    CREATE INDEX usage_evidence_period_idx
    ON usage_evidence (
        billing_year,
        billing_month,
        evidence_id
    )
    """,
    """
    CREATE TRIGGER usage_evidence_no_update
    BEFORE UPDATE ON usage_evidence
    BEGIN
        SELECT RAISE(
            ABORT,
            'GitHub usage evidence is immutable'
        );
    END
    """,
    """
    CREATE TRIGGER usage_evidence_no_delete
    BEFORE DELETE ON usage_evidence
    BEGIN
        SELECT RAISE(
            ABORT,
            'GitHub usage evidence is immutable'
        );
    END
    """,
)


# ==================================================
# ERRORS AND AUTHORIZATION
# ==================================================


class GitHubUsageEvidenceError(RuntimeError):
    pass


def require(condition, message):

    if not condition:
        raise GitHubUsageEvidenceError(message)


def utc_now():

    return datetime.now(timezone.utc)


def evidence_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_USAGE_EVIDENCE_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and gc.collection_authorized(authorized=True)
    )


# ==================================================
# BASIC VALIDATION
# ==================================================


def parse_timestamp(value):

    require(
        type(value) is str and 0 < len(value) <= 64,
        "Invalid evidence timestamp.",
    )

    try:

        parsed = datetime.fromisoformat(value)

    except ValueError:

        raise GitHubUsageEvidenceError("Invalid evidence timestamp.") from None

    require(
        parsed.tzinfo is not None
        and parsed.utcoffset() == timezone.utc.utcoffset(None)
        and parsed.isoformat() == value,
        "Evidence timestamp must be canonical UTC.",
    )

    return parsed


def parse_decimal(value):

    require(
        type(value) is str and DECIMAL_PATTERN.fullmatch(value) is not None,
        "Invalid evidence decimal.",
    )

    number = Decimal(value)

    require(
        number.is_finite() and Decimal("0") <= number <= Decimal("100000000000000000"),
        "Unsafe evidence decimal.",
    )

    return number


def validate_count(value, *, maximum):

    require(
        type(value) is int and 0 <= value <= maximum,
        "Invalid evidence count.",
    )

    return value


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate evidence JSON key.",
        )

        result[key] = value

    return result


def reject_nonfinite_constant(value):

    raise GitHubUsageEvidenceError("Nonfinite evidence JSON value.")


# ==================================================
# BILLING RECORD VALIDATION
# ==================================================


def validate_usage_record(
    record,
    *,
    period_start,
    period_end,
    collected_at,
):

    require(
        type(record) is dict and set(record) == RECORD_FIELDS,
        "Unexpected billing evidence record.",
    )

    require(
        record["product"] == "actions",
        "Unexpected billing product.",
    )

    timestamp = parse_timestamp(record["date"])

    require(
        period_start <= timestamp < period_end and timestamp <= collected_at,
        "Billing evidence outside requested period.",
    )

    sku = gc.validate_text(record["sku"])

    unit = gc.validate_text(
        record["unit"],
        maximum=64,
    )

    quantity = gc.validate_quantity(parse_decimal(record["quantity"]))

    price = gc.validate_quantity(parse_decimal(record["price_per_unit"]))

    gross = gc.validate_quantity(parse_decimal(record["gross_amount_usd"]))

    discount = gc.validate_quantity(parse_decimal(record["discount_amount_usd"]))

    net = gc.validate_quantity(parse_decimal(record["net_amount_usd"]))

    require(
        discount <= gross,
        "Invalid billing evidence discount.",
    )

    require(
        abs(gross - discount - net) <= Decimal("0.000001"),
        "Inconsistent billing evidence amounts.",
    )

    return {
        "sku": sku,
        "unit": unit,
        "quantity": quantity,
        "price_per_unit": price,
        "gross_amount_usd": gross,
        "discount_amount_usd": discount,
        "net_amount_usd": net,
    }


# ==================================================
# AGGREGATE VALIDATION
# ==================================================


def validate_billing_aggregates(
    result,
    *,
    period_start,
    period_end,
    collected_at,
):

    records = result["usage_records"]

    require(
        type(records) is list and len(records) <= gc.MAX_USAGE_ITEMS,
        "Invalid billing evidence records.",
    )

    require(
        len(records) == result["actions_usage_item_count"],
        "Billing evidence record count mismatch.",
    )

    execution_minutes = Decimal("0")

    gross_total = Decimal("0")

    discount_total = Decimal("0")

    net_total = Decimal("0")

    sku_totals = {}

    for record in records:

        parsed = validate_usage_record(
            record,
            period_start=period_start,
            period_end=period_end,
            collected_at=collected_at,
        )

        gross_total += parsed["gross_amount_usd"]

        discount_total += parsed["discount_amount_usd"]

        net_total += parsed["net_amount_usd"]

        if parsed["unit"].lower() == "minutes":

            execution_minutes += parsed["quantity"]

        key = (
            parsed["sku"],
            parsed["unit"],
        )

        if key not in sku_totals:

            sku_totals[key] = {
                "quantity": Decimal("0"),
                "gross_amount_usd": Decimal("0"),
                "discount_amount_usd": Decimal("0"),
                "net_amount_usd": Decimal("0"),
            }

        for field in sku_totals[key]:

            sku_totals[key][field] += parsed[field]

    expected_totals = {
        "execution_minutes": execution_minutes,
        "gross_usage_usd": gross_total,
        "discounts_usd": discount_total,
        "net_usage_usd": net_total,
    }

    for field, expected in expected_totals.items():

        require(
            parse_decimal(result[field]) == expected,
            "Billing aggregate mismatch.",
        )

    breakdown = result["sku_breakdown"]

    require(
        type(breakdown) is list and len(breakdown) == len(sku_totals),
        "Invalid billing SKU breakdown.",
    )

    expected_fields = {
        "sku",
        "unit",
        "quantity",
        "gross_amount_usd",
        "discount_amount_usd",
        "net_amount_usd",
    }

    seen = set()

    for entry in breakdown:

        require(
            type(entry) is dict and set(entry) == expected_fields,
            "Unexpected billing SKU fields.",
        )

        sku = gc.validate_text(entry["sku"])

        unit = gc.validate_text(
            entry["unit"],
            maximum=64,
        )

        key = (sku, unit)

        require(
            key in sku_totals and key not in seen,
            "Invalid or duplicate billing SKU.",
        )

        seen.add(key)

        for field, expected in sku_totals[key].items():

            require(
                parse_decimal(entry[field]) == expected,
                "Billing SKU aggregate mismatch.",
            )

    require(
        seen == set(sku_totals),
        "Incomplete billing SKU breakdown.",
    )


# ==================================================
# COLLECTION RESULT VALIDATION
# ==================================================


def validate_collection_result(result):

    require(
        type(result) is dict and set(result) == EXPECTED_FIELDS,
        "Unexpected GitHub collection evidence fields.",
    )

    require(
        type(result["schema_version"]) is int
        and result["schema_version"] == gc.SCHEMA_VERSION,
        "Unexpected GitHub collection schema.",
    )

    require(
        result["provider"] == "github_actions"
        and result["status"] == "PARSED_UNVERIFIED",
        "Unexpected GitHub collection status.",
    )

    for field in REQUIRED_FALSE_FIELDS:

        require(
            result[field] is False,
            "Unsafe GitHub evidence authorization flag.",
        )

    for field in REQUIRED_UNKNOWN_FIELDS:

        require(
            result[field] is None,
            "Unverified GitHub quota must remain unknown.",
        )

    require(
        result["request_budget_reserved"] is True
        and type(result["http_status"]) is int
        and result["http_status"] == 200
        and type(result["http_request_count"]) is int
        and result["http_request_count"] == 1,
        "Invalid GitHub request evidence.",
    )

    require(
        type(result["request_reservation_id"]) is int
        and 0 < result["request_reservation_id"] <= 9223372036854775807,
        "Invalid GitHub reservation identifier.",
    )

    period_start, period_end = gc.validate_billing_period(
        result["billing_year"],
        result["billing_month"],
    )

    require(
        result["requested_period_start_utc"] == period_start.isoformat()
        and result["requested_period_end_utc"] == period_end.isoformat(),
        "GitHub billing period mismatch.",
    )

    collected_at = parse_timestamp(result["collected_at_utc"])

    reserved_at = parse_timestamp(result["request_reserved_at_utc"])

    require(
        period_start <= collected_at <= utc_now() and reserved_at <= collected_at,
        "Invalid GitHub collection chronology.",
    )

    total_count = validate_count(
        result["total_usage_item_count"],
        maximum=gc.MAX_USAGE_ITEMS,
    )

    actions_count = validate_count(
        result["actions_usage_item_count"],
        maximum=gc.MAX_USAGE_ITEMS,
    )

    require(
        actions_count <= total_count,
        "GitHub usage count mismatch.",
    )

    require(
        parse_decimal(result["reference_compute_allowance_usd"])
        == gc.REFERENCE_COMPUTE_ALLOWANCE_USD,
        "Unexpected reference compute allowance.",
    )

    require(
        parse_decimal(result["reference_storage_allowance_gb"])
        == gc.REFERENCE_STORAGE_ALLOWANCE_GB,
        "Unexpected reference storage allowance.",
    )

    validate_billing_aggregates(
        result,
        period_start=period_start,
        period_end=period_end,
        collected_at=collected_at,
    )

    return result


# ==================================================
# CANONICAL EVIDENCE ENCODING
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

        raise GitHubUsageEvidenceError("GitHub evidence encoding failed.") from None

    encoded = payload.encode("utf-8")

    require(
        0 < len(encoded) <= MAX_PAYLOAD_BYTES,
        "GitHub evidence exceeds payload limit.",
    )

    checksum = hashlib.sha256(encoded).hexdigest()

    return payload, checksum


# ==================================================
# DATABASE VALIDATION
# ==================================================


def normalize_sql(value):

    return " ".join(value.strip().rstrip(";").split()).lower()


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unexpected GitHub evidence schema version.",
    )

    actual = {normalize_sql(sql) for (sql,) in connection.execute("""
            SELECT sql
            FROM sqlite_master
            WHERE name NOT LIKE 'sqlite_%'
            """) if sql is not None}

    expected = {normalize_sql(statement) for statement in SCHEMA_STATEMENTS}

    require(
        actual == expected,
        "GitHub evidence schema mismatch.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "GitHub evidence integrity failure.",
    )


# ==================================================
# STORED EVIDENCE DECODING
# ==================================================


def decode_evidence_row(row):

    require(
        type(row) is tuple and len(row) == 7,
        "Invalid GitHub evidence row.",
    )

    (
        evidence_id,
        recorded_at,
        year,
        month,
        reservation_id,
        payload,
        checksum,
    ) = row

    require(
        type(evidence_id) is int and evidence_id > 0,
        "Invalid GitHub evidence identifier.",
    )

    recorded = parse_timestamp(recorded_at)

    require(
        recorded <= utc_now(),
        "Future GitHub evidence timestamp.",
    )

    require(
        type(payload) is str and 0 < len(payload) <= MAX_PAYLOAD_BYTES,
        "Invalid stored GitHub evidence payload.",
    )

    encoded = payload.encode("utf-8")

    require(
        len(encoded) <= MAX_PAYLOAD_BYTES,
        "Stored GitHub evidence exceeds size limit.",
    )

    require(
        type(checksum) is str and SHA256_PATTERN.fullmatch(checksum) is not None,
        "Invalid GitHub evidence checksum.",
    )

    require(
        hashlib.sha256(encoded).hexdigest() == checksum,
        "GitHub evidence checksum mismatch.",
    )

    try:

        result = json.loads(
            payload,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_nonfinite_constant,
        )

    except (ValueError, RecursionError):

        raise GitHubUsageEvidenceError("Invalid stored GitHub evidence JSON.") from None

    canonical, verified_checksum = canonical_payload(result)

    require(
        canonical == payload and verified_checksum == checksum,
        "Noncanonical GitHub evidence payload.",
    )

    require(
        result["billing_year"] == year
        and result["billing_month"] == month
        and result["request_reservation_id"] == reservation_id,
        "GitHub evidence metadata mismatch.",
    )

    require(
        parse_timestamp(result["collected_at_utc"]) <= recorded,
        "Invalid stored evidence chronology.",
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "github_actions",
        "status": "STORED_UNVERIFIED",
        "evidence_id": evidence_id,
        "recorded_at_utc": recorded_at,
        "billing_year": year,
        "billing_month": month,
        "reservation_id": reservation_id,
        "payload_sha256": checksum,
        "collection_result": result,
        "evidence_persisted": True,
        "quota_verified": False,
        "provider_billing_verified": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# PERSISTENT EVIDENCE STORE
# ==================================================


class GitHubUsageEvidenceStore:

    def __init__(self, path=DEFAULT_PATH):

        self.path = Path(path)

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
            "GitHub evidence recording is disabled.",
        )

        payload, checksum = canonical_payload(result)

        year = result["billing_year"]

        month = result["billing_month"]

        reservation_id = result["request_reservation_id"]

        with self._transaction(
            write=True,
        ) as connection:

            existing = connection.execute(
                """
                SELECT evidence_id,
                       recorded_at_utc,
                       billing_year,
                       billing_month,
                       reservation_id,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                WHERE reservation_id = ?
                """,
                (reservation_id,),
            ).fetchone()

            if existing is not None:

                decoded = decode_evidence_row(existing)

                require(
                    decoded["payload_sha256"] == checksum,
                    "Conflicting GitHub reservation evidence.",
                )

                return {
                    **decoded,
                    "status": "DUPLICATE",
                }

            now = utc_now()

            previous = connection.execute("""
                SELECT recorded_at_utc
                FROM usage_evidence
                ORDER BY evidence_id DESC
                LIMIT 1
                """).fetchone()

            if previous is not None:

                require(
                    parse_timestamp(previous[0]) <= now,
                    "GitHub evidence clock regression.",
                )

            require(
                parse_timestamp(result["collected_at_utc"]) <= now,
                "Future GitHub collection timestamp.",
            )

            latest_period = connection.execute(
                """
                SELECT evidence_id,
                       recorded_at_utc,
                       billing_year,
                       billing_month,
                       reservation_id,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                WHERE billing_year = ?
                  AND billing_month = ?
                ORDER BY evidence_id DESC
                LIMIT 1
                """,
                (year, month),
            ).fetchone()

            if latest_period is not None:

                previous_result = decode_evidence_row(latest_period)[
                    "collection_result"
                ]

                require(
                    parse_timestamp(previous_result["collected_at_utc"])
                    < parse_timestamp(result["collected_at_utc"]),
                    "Non-increasing GitHub observation time.",
                )

            require(
                evidence_authorized(
                    authorized=authorized,
                ),
                "GitHub evidence authorization revoked.",
            )

            cursor = connection.execute(
                """
                INSERT INTO usage_evidence (
                    recorded_at_utc,
                    billing_year,
                    billing_month,
                    reservation_id,
                    payload_json,
                    payload_sha256
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    now.isoformat(),
                    year,
                    month,
                    reservation_id,
                    payload,
                    checksum,
                ),
            )

            stored = connection.execute(
                """
                SELECT evidence_id,
                       recorded_at_utc,
                       billing_year,
                       billing_month,
                       reservation_id,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                WHERE evidence_id = ?
                """,
                (cursor.lastrowid,),
            ).fetchone()

            require(
                stored is not None,
                "GitHub evidence readback failed.",
            )

            decoded = decode_evidence_row(stored)

            return {
                **decoded,
                "status": "RECORDED",
            }

    def latest(
        self,
        *,
        year,
        month,
    ):

        gc.validate_billing_period(
            year,
            month,
        )

        with self._transaction() as connection:

            row = connection.execute(
                """
                SELECT evidence_id,
                       recorded_at_utc,
                       billing_year,
                       billing_month,
                       reservation_id,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                WHERE billing_year = ?
                  AND billing_month = ?
                ORDER BY evidence_id DESC
                LIMIT 1
                """,
                (year, month),
            ).fetchone()

            if row is None:

                return None

            return decode_evidence_row(row)

    def latest_current_month(self):

        now = utc_now()

        return self.latest(
            year=now.year,
            month=now.month,
        )

    def snapshot(self):

        with self._transaction() as connection:

            count = connection.execute("""
                SELECT COUNT(*)
                FROM usage_evidence
                """).fetchone()[0]

            row = connection.execute("""
                SELECT evidence_id,
                       recorded_at_utc,
                       billing_year,
                       billing_month,
                       reservation_id,
                       payload_json,
                       payload_sha256
                FROM usage_evidence
                ORDER BY evidence_id DESC
                LIMIT 1
                """).fetchone()

            latest = decode_evidence_row(row) if row is not None else None

            return {
                "schema_version": SCHEMA_VERSION,
                "provider": "github_actions",
                "observed_at_utc": utc_now().isoformat(),
                "evidence_count": count,
                "latest_evidence_id": (
                    latest["evidence_id"] if latest is not None else None
                ),
                "latest_payload_sha256": (
                    latest["payload_sha256"] if latest is not None else None
                ),
                "latest_recorded_at_utc": (
                    latest["recorded_at_utc"] if latest is not None else None
                ),
                "quota_verified": False,
                "provider_billing_verified": False,
                "new_operations_allowed": False,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
            }


# ==================================================
# IMPLEMENTATION INVENTORY
# ==================================================


def github_evidence_inventory():

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "github_actions",
        "persistent_evidence_implemented": True,
        "immutable_evidence_implemented": True,
        "checksum_validation_implemented": True,
        "aggregate_validation_implemented": True,
        "duplicate_reservation_protection": True,
        "billing_period_validation_implemented": True,
        "credential_storage_enabled": False,
        "reservation_cross_verification_implemented": False,
        "collection_integration_completed": False,
        "offline_verification_completed": False,
        "live_evidence_ready": LIVE_USAGE_EVIDENCE_READY,
        "quota_verified": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }
