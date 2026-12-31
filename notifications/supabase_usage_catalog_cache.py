"""Persistent cache for validated Supabase usage meter catalogs."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3

from contextlib import contextmanager
from datetime import datetime, timezone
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
    PROJECT_ROOT / "data" / "metadata" / "supabase_usage_catalog" / "catalog.sqlite3"
)

SCHEMA_VERSION = 1

LIVE_CATALOG_CACHE_READY = False

AUTHORIZATION_ENV = "PIPELINE_SUPABASE_CATALOG_CACHE_ENABLED"

MAX_PAYLOAD_BYTES = 2_000_000


class SupabaseCatalogCacheError(RuntimeError):
    """Raised when catalog cache validation fails."""


# ==================================================
# DATABASE SCHEMA
# ==================================================


TABLE_SQL = """
CREATE TABLE catalog_cache (
    utc_day TEXT PRIMARY KEY NOT NULL,

    fetched_at_utc TEXT NOT NULL,

    payload_json TEXT NOT NULL,

    payload_sha256 TEXT NOT NULL
) STRICT
"""


UPDATE_TRIGGER_SQL = """
CREATE TRIGGER catalog_cache_no_update
BEFORE UPDATE ON catalog_cache
BEGIN
    SELECT RAISE(ABORT, 'Immutable catalog cache');
END
"""


DELETE_TRIGGER_SQL = """
CREATE TRIGGER catalog_cache_no_delete
BEFORE DELETE ON catalog_cache
BEGIN
    SELECT RAISE(ABORT, 'Immutable catalog cache');
END
"""


EXPECTED_SCHEMA = {
    (
        "table",
        "catalog_cache",
    ): TABLE_SQL,
    (
        "trigger",
        "catalog_cache_no_update",
    ): UPDATE_TRIGGER_SQL,
    (
        "trigger",
        "catalog_cache_no_delete",
    ): DELETE_TRIGGER_SQL,
}


# ==================================================
# VALIDATION HELPERS
# ==================================================


def require(condition, message):

    if not condition:

        raise SupabaseCatalogCacheError(message)


def utc_now():

    return datetime.now(timezone.utc)


def cache_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_CATALOG_CACHE_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and uc.collection_authorized(authorized=True)
    )


def normalize_sql(value):

    require(
        type(value) is str,
        "Invalid catalog cache schema.",
    )

    return " ".join(value.strip().rstrip(";").split())


def canonical_payload(payload):

    require(
        type(payload) is dict,
        "Invalid catalog payload.",
    )

    uc.parse_catalog(payload)

    try:

        encoded = json.dumps(
            payload,
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=True,
            allow_nan=False,
        )

    except (TypeError, ValueError, RecursionError):

        raise SupabaseCatalogCacheError("Catalog serialization failed.") from None

    require(
        0 < len(encoded.encode("utf-8")) <= MAX_PAYLOAD_BYTES,
        "Catalog payload exceeds size limit.",
    )

    return encoded


def payload_checksum(payload):

    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported catalog cache schema version.",
    )

    rows = connection.execute("""
        SELECT type, name, sql
        FROM sqlite_schema
        WHERE name NOT LIKE 'sqlite_%'
        """).fetchall()

    actual = {(kind, name): normalize_sql(sql) for kind, name, sql in rows}

    expected = {key: normalize_sql(sql) for key, sql in EXPECTED_SCHEMA.items()}

    require(
        actual == expected,
        "Unexpected catalog cache schema.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "Catalog cache integrity check failed.",
    )


# ==================================================
# CACHED EVIDENCE VALIDATION
# ==================================================


def decode_catalog_row(row, *, now):

    require(
        type(row) is tuple and len(row) == 4,
        "Invalid cached catalog row.",
    )

    utc_day, fetched_at, payload, checksum = row

    require(
        type(payload) is str and 0 < len(payload.encode("utf-8")) <= MAX_PAYLOAD_BYTES,
        "Invalid cached catalog payload size.",
    )

    require(
        type(checksum) is str and payload_checksum(payload) == checksum,
        "Catalog cache checksum mismatch.",
    )

    fetched = uc.parse_usage_timestamp(fetched_at)

    require(
        fetched.isoformat() == fetched_at,
        "Noncanonical catalog timestamp.",
    )

    require(
        fetched.date().isoformat() == utc_day,
        "Catalog cache date mismatch.",
    )

    require(
        fetched <= now,
        "Catalog cache clock regression.",
    )

    try:

        decoded = json.loads(
            payload,
            object_pairs_hook=(uc.reject_duplicate_json_keys),
            parse_constant=(uc.reject_nonfinite_json),
        )

    except (ValueError, RecursionError):

        raise SupabaseCatalogCacheError("Invalid cached catalog JSON.") from None

    require(
        canonical_payload(decoded) == payload,
        "Noncanonical cached catalog payload.",
    )

    catalog = uc.parse_catalog(decoded)

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "utc_day": utc_day,
        "fetched_at_utc": fetched_at,
        "payload_sha256": checksum,
        "catalog": catalog,
        "catalog_meter_count": len(catalog),
        "expired": (utc_day != now.date().isoformat()),
        "mapping_verified": False,
        "quota_verified": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
    }


# ==================================================
# PERSISTENT CATALOG CACHE
# ==================================================


class SupabaseUsageCatalogCache:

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
            "Cache initialization requires write access.",
        )

        if initialize:

            prepare_file(self.path)

        validate_path(self.path)

        mode = "rw" if write else "ro"

        connection = sqlite3.connect(
            self.path.as_uri() + "?mode=" + mode,
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            connection.execute("PRAGMA recursive_triggers=ON")

            if write:

                connection.execute("PRAGMA synchronous=FULL")

                connection.execute("BEGIN IMMEDIATE")

            else:

                connection.execute("PRAGMA query_only=ON")

                connection.execute("BEGIN")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if initialize and version == 0:

                objects = connection.execute("""
                    SELECT name
                    FROM sqlite_schema
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                require(
                    not objects,
                    "Unexpected uninitialized cache contents.",
                )

                for statement in EXPECTED_SCHEMA.values():

                    connection.execute(statement)

                connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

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

    def _latest(self, connection, *, now):

        row = connection.execute("""
            SELECT utc_day,
                   fetched_at_utc,
                   payload_json,
                   payload_sha256
            FROM catalog_cache
            ORDER BY utc_day DESC
            LIMIT 1
            """).fetchone()

        if row is None:

            return None

        return decode_catalog_row(
            row,
            now=now,
        )

    def record(
        self,
        payload,
        *,
        fetched_at_utc,
        authorized=False,
    ):

        require(
            cache_authorized(authorized=authorized),
            "Catalog cache recording is disabled.",
        )

        encoded = canonical_payload(payload)

        checksum = payload_checksum(encoded)

        fetched = uc.parse_usage_timestamp(fetched_at_utc)

        with self._transaction(write=True) as connection:

            now = utc_now()

            require(
                fetched <= now,
                "Catalog timestamp is in the future.",
            )

            require(
                fetched.date() == now.date(),
                "Catalog belongs to an expired UTC day.",
            )

            require(
                (now - fetched).total_seconds() <= 120,
                "Catalog recording window expired.",
            )

            utc_day = fetched.date().isoformat()

            latest = self._latest(
                connection,
                now=now,
            )

            if latest is not None:

                previous = uc.parse_usage_timestamp(latest["fetched_at_utc"])

                require(
                    fetched >= previous,
                    "Catalog timestamp regression.",
                )

                if latest["utc_day"] == utc_day:

                    require(
                        latest["payload_sha256"] == checksum,
                        "Conflicting catalog for current UTC day.",
                    )

                    return {
                        **latest,
                        "status": "DUPLICATE",
                    }

            require(
                cache_authorized(authorized=authorized),
                "Catalog cache authorization revoked.",
            )

            connection.execute(
                """
                INSERT INTO catalog_cache (
                    utc_day,
                    fetched_at_utc,
                    payload_json,
                    payload_sha256
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    utc_day,
                    fetched.isoformat(),
                    encoded,
                    checksum,
                ),
            )

            result = self._latest(
                connection,
                now=now,
            )

            require(
                result is not None and result["expired"] is False,
                "Catalog persistence verification failed.",
            )

            return {
                **result,
                "status": "RECORDED",
            }

    def read_current(self):

        with self._transaction() as connection:

            now = utc_now()

            latest = self._latest(
                connection,
                now=now,
            )

            if latest is None:

                return None

            if latest["expired"]:

                return None

            return {
                **latest,
                "status": "AVAILABLE",
            }

    def snapshot(self):

        with self._transaction() as connection:

            now = utc_now()

            count = connection.execute("""
                SELECT COUNT(*)
                FROM catalog_cache
                """).fetchone()[0]

            latest = self._latest(
                connection,
                now=now,
            )

            return {
                "schema_version": SCHEMA_VERSION,
                "provider": "supabase",
                "utc_day": now.date().isoformat(),
                "cached_catalog_count": count,
                "current_catalog_available": (
                    latest is not None and latest["expired"] is False
                ),
                "latest_fetched_at_utc": (
                    latest["fetched_at_utc"] if latest is not None else None
                ),
                "latest_payload_sha256": (
                    latest["payload_sha256"] if latest is not None else None
                ),
                "latest_catalog_expired": (
                    latest["expired"] if latest is not None else None
                ),
                "live_cache_ready": (LIVE_CATALOG_CACHE_READY),
                "automatic_retry_enabled": False,
                "provider_billing_verified": False,
                "execution_authorized": False,
            }


# ==================================================
# CACHE-AWARE CATALOG COLLECTION
# ==================================================


def get_or_fetch_catalog(
    *,
    authorized=False,
    cache=None,
):

    require(
        cache_authorized(authorized=authorized),
        "Catalog collection is disabled.",
    )

    if cache is None:

        cache = SupabaseUsageCatalogCache()

    require(
        type(cache) is SupabaseUsageCatalogCache,
        "Invalid catalog cache.",
    )

    existing = cache.read_current()

    if existing is not None:

        return {
            **existing,
            "status": "CACHE_HIT",
            "additional_cloud_requests": 0,
            "automatic_retry_enabled": False,
        }

    require(
        cache_authorized(authorized=authorized),
        "Catalog collection authorization revoked.",
    )

    # The transport reserves the daily catalog allowance
    # before sending the request.

    request_started = utc_now()

    payload = uc.execute_management_request(
        uc.ub.UsageRequestCategory.CATALOG,
        authorized=True,
    )

    fetched_at = utc_now()

    require(
        request_started.date() == fetched_at.date(),
        "Catalog request crossed a UTC day boundary.",
    )

    require(
        fetched_at >= request_started,
        "Catalog collection clock regression.",
    )

    require(
        cache_authorized(authorized=authorized),
        "Catalog recording authorization revoked.",
    )

    result = cache.record(
        payload,
        fetched_at_utc=fetched_at.isoformat(),
        authorized=True,
    )

    return {
        **result,
        "status": "CATALOG_FETCHED",
        "additional_cloud_requests": 1,
        "automatic_retry_enabled": False,
    }
