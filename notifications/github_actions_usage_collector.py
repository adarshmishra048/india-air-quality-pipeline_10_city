"""Read-only GitHub Actions billing usage collection."""

from __future__ import annotations

import re

from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

# ==================================================
# CONFIGURATION
# ==================================================

SCHEMA_VERSION = 1

LIVE_GITHUB_USAGE_COLLECTION_READY = False

AUTHORIZATION_ENV = "PIPELINE_GITHUB_USAGE_COLLECTION_ENABLED"

TOKEN_ENV = "GITHUB_BILLING_TOKEN"

GITHUB_USERNAME = "adarshmishra048"

API_BASE_URL = "https://api.github.com"

BILLING_PATH = f"/users/{GITHUB_USERNAME}/settings/billing/usage"

MAX_RESPONSE_BYTES = 4_000_000

MAX_USAGE_ITEMS = 50_000

CONNECT_TIMEOUT_SECONDS = 5

READ_TIMEOUT_SECONDS = 30

DAILY_REQUEST_LIMIT = 25

MONTHLY_REQUEST_LIMIT = 775

# Dashboard-observed allowances.
# These are not automatically verified by the API.

REFERENCE_COMPUTE_ALLOWANCE_USD = Decimal("12.00")

REFERENCE_STORAGE_ALLOWANCE_GB = Decimal("0.5")

TOKEN_PATTERN = re.compile(r"github_pat_[A-Za-z0-9_]{20,512}")

REQUIRED_USAGE_FIELDS = frozenset(
    {
        "date",
        "product",
        "sku",
        "quantity",
        "unitType",
        "pricePerUnit",
        "grossAmount",
        "discountAmount",
        "netAmount",
    }
)


# ==================================================
# ERRORS AND VALIDATION
# ==================================================


class GitHubUsageError(RuntimeError):
    pass


def require(condition, message):

    if not condition:
        raise GitHubUsageError(message)


def utc_now():

    return datetime.now(timezone.utc)


def validate_billing_period(year, month):

    require(
        type(year) is int and 2020 <= year <= 9998,
        "Invalid billing year.",
    )

    require(
        type(month) is int and 1 <= month <= 12,
        "Invalid billing month.",
    )

    start = datetime(
        year,
        month,
        1,
        tzinfo=timezone.utc,
    )

    if month == 12:

        end = datetime(
            year + 1,
            1,
            1,
            tzinfo=timezone.utc,
        )

    else:

        end = datetime(
            year,
            month + 1,
            1,
            tzinfo=timezone.utc,
        )

    require(
        start <= utc_now(),
        "Future billing period.",
    )

    return start, end


def validate_text(value, *, maximum=256):

    require(
        type(value) is str
        and 0 < len(value) <= maximum
        and value == value.strip()
        and value.isprintable(),
        "Invalid billing text.",
    )

    return value


def validate_quantity(value):

    require(
        type(value) in (int, float, Decimal),
        "Invalid numeric billing value.",
    )

    try:

        number = Decimal(str(value))

    except (InvalidOperation, ValueError):

        raise GitHubUsageError("Invalid billing quantity.") from None

    require(
        number.is_finite() and Decimal("0") <= number <= Decimal("1000000000000"),
        "Unsafe billing quantity.",
    )

    require(
        number.as_tuple().exponent >= -18,
        "Unsupported billing precision.",
    )

    return number


def decimal_text(value):

    return format(value, "f")


def parse_usage_timestamp(value):

    require(
        type(value) is str and 0 < len(value) <= 64,
        "Invalid billing timestamp.",
    )

    try:

        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))

    except ValueError:

        raise GitHubUsageError("Invalid billing timestamp.") from None

    require(
        parsed.tzinfo is not None,
        "Billing timestamp has no timezone.",
    )

    return parsed.astimezone(timezone.utc)


# ==================================================
# INDIVIDUAL USAGE RECORD
# ==================================================


def parse_usage_item(
    item,
    *,
    period_start,
    period_end,
    observed_at,
):

    require(
        type(item) is dict and REQUIRED_USAGE_FIELDS.issubset(item),
        "Incomplete GitHub billing record.",
    )

    timestamp = parse_usage_timestamp(item["date"])

    require(
        period_start <= timestamp < period_end and timestamp <= observed_at,
        "Usage record outside billing period.",
    )

    product = validate_text(item["product"]).lower()

    sku = validate_text(item["sku"])

    unit = validate_text(
        item["unitType"],
        maximum=64,
    )

    quantity = validate_quantity(item["quantity"])

    price = validate_quantity(item["pricePerUnit"])

    gross = validate_quantity(item["grossAmount"])

    discount = validate_quantity(item["discountAmount"])

    net = validate_quantity(item["netAmount"])

    require(
        discount <= gross,
        "Discount exceeds gross usage.",
    )

    require(
        abs(gross - discount - net) <= Decimal("0.000001"),
        "Inconsistent billing amounts.",
    )

    return {
        "date": timestamp.isoformat(),
        "product": product,
        "sku": sku,
        "unit": unit,
        "quantity": decimal_text(quantity),
        "price_per_unit": decimal_text(price),
        "gross_amount_usd": decimal_text(gross),
        "discount_amount_usd": decimal_text(discount),
        "net_amount_usd": decimal_text(net),
    }


# ==================================================
# MONTHLY BILLING RESPONSE
# ==================================================


def parse_billing_response(
    payload,
    *,
    year,
    month,
):

    period_start, period_end = validate_billing_period(year, month)

    observed_at = utc_now()

    require(
        type(payload) is dict,
        "Invalid GitHub billing response.",
    )

    items = payload.get("usageItems")

    require(
        type(items) is list and len(items) <= MAX_USAGE_ITEMS,
        "Invalid GitHub usage items.",
    )

    records = []

    sku_totals = {}

    execution_minutes = Decimal("0")

    gross_total = Decimal("0")

    discount_total = Decimal("0")

    net_total = Decimal("0")

    for item in items:

        require(
            type(item) is dict,
            "Invalid usage item.",
        )

        product = validate_text(item.get("product")).lower()

        if product != "actions":
            continue

        record = parse_usage_item(
            item,
            period_start=period_start,
            period_end=period_end,
            observed_at=observed_at,
        )

        records.append(record)

        quantity = Decimal(record["quantity"])

        gross = Decimal(record["gross_amount_usd"])

        discount = Decimal(record["discount_amount_usd"])

        net = Decimal(record["net_amount_usd"])

        gross_total += gross

        discount_total += discount

        net_total += net

        if record["unit"].lower() == "minutes":

            execution_minutes += quantity

        key = (
            record["sku"],
            record["unit"],
        )

        if key not in sku_totals:

            sku_totals[key] = {
                "quantity": Decimal("0"),
                "gross_amount_usd": Decimal("0"),
                "discount_amount_usd": Decimal("0"),
                "net_amount_usd": Decimal("0"),
            }

        totals = sku_totals[key]

        totals["quantity"] += quantity

        totals["gross_amount_usd"] += gross

        totals["discount_amount_usd"] += discount

        totals["net_amount_usd"] += net

    breakdown = []

    for (sku, unit), totals in sorted(sku_totals.items()):

        breakdown.append(
            {
                "sku": sku,
                "unit": unit,
                **{name: decimal_text(value) for name, value in totals.items()},
            }
        )

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "github_actions",
        "status": "PARSED_UNVERIFIED",
        "billing_year": year,
        "billing_month": month,
        "requested_period_start_utc": (period_start.isoformat()),
        "requested_period_end_utc": (period_end.isoformat()),
        "collected_at_utc": (observed_at.isoformat()),
        "total_usage_item_count": len(items),
        "actions_usage_item_count": len(records),
        "execution_minutes": decimal_text(execution_minutes),
        "gross_usage_usd": decimal_text(gross_total),
        "discounts_usd": decimal_text(discount_total),
        "net_usage_usd": decimal_text(net_total),
        "sku_breakdown": breakdown,
        "usage_records": records,
        "included_compute_used_usd": None,
        "included_compute_limit_usd": None,
        "current_storage_used_gb": None,
        "storage_limit_gb": None,
        "reference_compute_allowance_usd": (
            decimal_text(REFERENCE_COMPUTE_ALLOWANCE_USD)
        ),
        "reference_storage_allowance_gb": (
            decimal_text(REFERENCE_STORAGE_ALLOWANCE_GB)
        ),
        "response_completeness_verified": False,
        "quota_verified": False,
        "billing_period_verified": False,
        "provider_freshness_verified": False,
        "provider_billing_verified": False,
        "evidence_persisted": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# IMPLEMENTATION INVENTORY
# ==================================================


def github_usage_inventory():

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "github_actions",
        "billing_endpoint": BILLING_PATH,
        "billing_parser_implemented": True,
        "decimal_accounting_implemented": True,
        "sku_breakdown_implemented": True,
        "execution_minutes_implemented": True,
        "allowance_mapping_verified": False,
        "storage_mapping_verified": False,
        "request_budget_integrated": False,
        "http_transport_implemented": False,
        "persistent_evidence_integrated": False,
        "resource_monitoring_integrated": False,
        "offline_verification_completed": False,
        "live_collection_ready": (LIVE_GITHUB_USAGE_COLLECTION_READY),
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# BUDGET-PROTECTED HTTP TRANSPORT
# ==================================================

import fcntl
import json
import os
import stat
import time

import requests

from contextlib import contextmanager
from pathlib import Path

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from notifications import (
    github_actions_usage_budget as gb,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

LOCK_PATH = PROJECT_ROOT / "data" / "metadata" / "locks" / "github_actions_usage.lock"

MAX_REQUEST_DURATION_SECONDS = 60

STREAM_CHUNK_BYTES = 8192


# ==================================================
# COLLECTION AUTHORIZATION
# ==================================================


def collection_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_GITHUB_USAGE_COLLECTION_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and gb.budget_authorized(authorized=True)
    )


def read_billing_token():

    token = os.environ.get(TOKEN_ENV, "")

    require(
        type(token) is str and TOKEN_PATTERN.fullmatch(token) is not None,
        "GitHub billing token is missing or invalid.",
    )

    return token


# ==================================================
# EXCLUSIVE COLLECTION LOCK
# ==================================================


@contextmanager
def collection_lock():

    parent = LOCK_PATH.parent

    parent.mkdir(
        mode=0o700,
        parents=True,
        exist_ok=True,
    )

    require(
        parent.resolve() == parent.absolute(),
        "Unsafe GitHub collection lock directory.",
    )

    flags = os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK

    descriptor = os.open(
        LOCK_PATH,
        flags,
        0o600,
    )

    locked = False

    try:

        metadata = os.fstat(descriptor)

        require(
            stat.S_ISREG(metadata.st_mode)
            and metadata.st_uid == os.getuid()
            and metadata.st_nlink == 1
            and stat.S_IMODE(metadata.st_mode) == 0o600,
            "Unsafe GitHub collection lock file.",
        )

        try:

            fcntl.flock(
                descriptor,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

            locked = True

        except BlockingIOError:

            raise GitHubUsageError("Another GitHub collection is active.") from None

        yield

    finally:

        try:

            if locked:

                fcntl.flock(
                    descriptor,
                    fcntl.LOCK_UN,
                )

        finally:

            os.close(descriptor)


# ==================================================
# STRICT JSON DECODING
# ==================================================


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate GitHub JSON key.",
        )

        result[key] = value

    return result


def reject_nonfinite_constant(value):

    raise GitHubUsageError("Nonfinite GitHub JSON value.")


def validate_request_duration(started_at):

    elapsed = time.monotonic() - started_at

    require(
        0 <= elapsed <= MAX_REQUEST_DURATION_SECONDS,
        "GitHub request duration exceeded.",
    )


def decode_billing_response(
    response,
    *,
    started_at,
):

    content_type = (
        response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
    )

    require(
        content_type == "application/json",
        "Unexpected GitHub response content type.",
    )

    encoding = (
        response.headers.get(
            "Content-Encoding",
            "identity",
        )
        .strip()
        .lower()
    )

    require(
        encoding in ("", "identity"),
        "Unexpected GitHub response encoding.",
    )

    content_length = response.headers.get("Content-Length")

    if content_length is not None:

        require(
            re.fullmatch(
                r"[0-9]{1,12}",
                content_length,
            )
            is not None,
            "Invalid GitHub content length.",
        )

        require(
            int(content_length) <= MAX_RESPONSE_BYTES,
            "GitHub response exceeds size limit.",
        )

    # Pagination semantics are not verified.
    # Reject any advertised additional page.

    link_header = response.headers.get("Link", "")

    require(
        re.search(
            r'rel\s*=\s*"?next\b',
            link_header,
            flags=re.IGNORECASE,
        )
        is None,
        "GitHub billing response requires pagination.",
    )

    buffer = bytearray()

    for chunk in response.iter_content(
        chunk_size=STREAM_CHUNK_BYTES,
    ):

        validate_request_duration(started_at)

        if not chunk:
            continue

        require(
            len(buffer) + len(chunk) <= MAX_RESPONSE_BYTES,
            "GitHub response exceeds size limit.",
        )

        buffer.extend(chunk)

    validate_request_duration(started_at)

    require(
        bool(buffer),
        "Empty GitHub billing response.",
    )

    if content_length is not None:

        require(
            len(buffer) == int(content_length),
            "GitHub response length mismatch.",
        )

    try:

        payload = json.loads(
            buffer.decode("utf-8"),
            parse_float=Decimal,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_nonfinite_constant,
        )

    except (
        UnicodeDecodeError,
        ValueError,
        RecursionError,
    ):

        raise GitHubUsageError("Invalid GitHub billing JSON.") from None

    require(
        type(payload) is dict,
        "Unexpected GitHub billing response structure.",
    )

    return payload


# ==================================================
# HTTP SESSION CONFIGURATION
# ==================================================


def build_http_session():

    retry_policy = Retry(
        total=0,
        connect=0,
        read=0,
        redirect=0,
        status=0,
        other=0,
        backoff_factor=0,
        raise_on_redirect=True,
        raise_on_status=False,
    )

    adapter = HTTPAdapter(
        max_retries=retry_policy,
        pool_connections=1,
        pool_maxsize=1,
        pool_block=True,
    )

    session = requests.Session()

    session.trust_env = False

    session.verify = True

    session.auth = None

    session.proxies.clear()

    for existing in session.adapters.values():

        existing.close()

    session.adapters.clear()

    session.mount(
        "https://api.github.com/",
        adapter,
    )

    return session


# ==================================================
# AUTHENTICATED BILLING REQUEST
# ==================================================


def fetch_monthly_billing_usage(
    *,
    year,
    month,
    authorized=False,
):

    require(
        collection_authorized(
            authorized=authorized,
        ),
        "GitHub billing collection is disabled.",
    )

    validate_billing_period(year, month)

    token = read_billing_token()

    require(
        API_BASE_URL == "https://api.github.com"
        and GITHUB_USERNAME == "adarshmishra048"
        and BILLING_PATH == "/users/adarshmishra048/settings/billing/usage",
        "Unexpected GitHub billing endpoint.",
    )

    url = API_BASE_URL + BILLING_PATH

    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.github+json",
        "Accept-Encoding": "identity",
        "User-Agent": "india-air-quality-pipeline",
    }

    params = {
        "year": year,
        "month": month,
    }

    with collection_lock():

        require(
            collection_authorized(
                authorized=authorized,
            ),
            "GitHub collection authorization revoked.",
        )

        ledger = gb.GitHubUsageRequestLedger()

        with build_http_session() as session:

            # Reserve before attempting any HTTP request.
            # Reservations are never automatically refunded.

            reservation = ledger.reserve(
                authorized=True,
            )

            require(
                type(reservation) is dict
                and reservation.get("status") == "RESERVED"
                and reservation.get("provider") == "github_actions"
                and type(reservation.get("reservation_id")) is int
                and reservation["reservation_id"] > 0
                and reservation.get("request_performed") is False,
                "Invalid GitHub request reservation.",
            )

            require(
                collection_authorized(
                    authorized=authorized,
                ),
                "GitHub collection authorization revoked.",
            )

            require(
                reservation.get("utc_day") == utc_now().date().isoformat(),
                "GitHub reservation period changed.",
            )

            started_at = time.monotonic()

            try:

                with session.get(
                    url,
                    headers=headers,
                    params=params,
                    timeout=(
                        CONNECT_TIMEOUT_SECONDS,
                        READ_TIMEOUT_SECONDS,
                    ),
                    allow_redirects=False,
                    stream=True,
                    verify=True,
                ) as response:

                    validate_request_duration(started_at)

                    require(
                        type(response.status_code) is int
                        and response.status_code == 200,
                        "GitHub billing request rejected.",
                    )

                    payload = decode_billing_response(
                        response,
                        started_at=started_at,
                    )

            except requests.RequestException:

                # Never expose raw HTTP exceptions,
                # request headers or credentials.

                raise GitHubUsageError("GitHub billing HTTP request failed.") from None

        require(
            collection_authorized(
                authorized=authorized,
            ),
            "GitHub collection authorization revoked.",
        )

        result = parse_billing_response(
            payload,
            year=year,
            month=month,
        )

        return {
            **result,
            "request_reservation_id": (reservation["reservation_id"]),
            "request_reserved_at_utc": (reservation["reserved_at_utc"]),
            "http_status": 200,
            "http_request_count": 1,
            "request_budget_reserved": True,
            "automatic_refund_enabled": False,
            "evidence_persisted": False,
            "execution_authorized": False,
            "new_operations_allowed": False,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
        }


# ==================================================
# CURRENT MONTH COLLECTION
# ==================================================


def collect_current_month_usage(
    *,
    authorized=False,
):

    require(
        collection_authorized(
            authorized=authorized,
        ),
        "GitHub billing collection is disabled.",
    )

    now = utc_now()

    return fetch_monthly_billing_usage(
        year=now.year,
        month=now.month,
        authorized=authorized,
    )


# ==================================================
# PERSISTENT COLLECTION INTEGRATION
# ==================================================

LIVE_PERSISTENT_COLLECTION_READY = False

PERSISTENT_COLLECTION_AUTHORIZATION_ENV = (
    "PIPELINE_GITHUB_PERSISTENT_COLLECTION_ENABLED"
)


def persistent_collection_authorized(
    *,
    authorized=False,
):

    # Local import avoids circular module imports.

    from notifications import (
        github_actions_usage_evidence as ge,
    )

    return (
        authorized is True
        and LIVE_PERSISTENT_COLLECTION_READY is True
        and os.environ.get(PERSISTENT_COLLECTION_AUTHORIZATION_ENV) == "true"
        and collection_authorized(authorized=True)
        and ge.evidence_authorized(authorized=True)
    )


# ==================================================
# RESERVATION CROSS-VERIFICATION
# ==================================================


def verify_collection_reservation(
    result,
    *,
    ledger,
):

    require(
        type(ledger) is gb.GitHubUsageRequestLedger,
        "Invalid GitHub request ledger.",
    )

    require(
        type(result) is dict
        and result.get("provider") == "github_actions"
        and result.get("request_budget_reserved") is True
        and result.get("execution_authorized") is False,
        "Invalid GitHub collection result.",
    )

    reservation_id = result.get("request_reservation_id")

    reserved_at = result.get("request_reserved_at_utc")

    require(
        type(reservation_id) is int and reservation_id > 0,
        "Invalid GitHub reservation identifier.",
    )

    reserved_timestamp = gb.parse_timestamp(reserved_at)

    collected_timestamp = gb.parse_timestamp(result.get("collected_at_utc"))

    require(
        reserved_timestamp <= collected_timestamp <= utc_now(),
        "Invalid GitHub reservation chronology.",
    )

    with ledger._transaction() as connection:

        period = gb.current_period()

        gb.validate_stored_reservations(
            connection,
            observed_at=period["observed_at_utc"],
        )

        row = connection.execute(
            """
            SELECT reservation_id,
                   utc_day,
                   utc_month,
                   reserved_at_utc,
                   request_type
            FROM request_reservations
            WHERE reservation_id = ?
            """,
            (reservation_id,),
        ).fetchone()

        require(
            row is not None,
            "GitHub request reservation not found.",
        )

        require(
            row
            == (
                reservation_id,
                reserved_timestamp.date().isoformat(),
                reserved_timestamp.strftime("%Y-%m"),
                reserved_at,
                "billing_usage",
            ),
            "GitHub request reservation mismatch.",
        )

    return {
        "reservation_verified": True,
        "reservation_id": reservation_id,
        "reserved_at_utc": reserved_at,
        "execution_authorized": False,
    }


# ==================================================
# SAFE COLLECTION RESULT
# ==================================================


def build_persistent_collection_result(
    *,
    year,
    month,
):

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "github_actions",
        "status": "BLOCKED",
        "billing_year": year,
        "billing_month": month,
        "collection_invoked": False,
        "http_request_count": None,
        "request_reservation_id": None,
        "reservation_verified": False,
        "evidence_id": None,
        "evidence_sha256": None,
        "evidence_recorded_at_utc": None,
        "evidence_persisted": False,
        "collection_result": None,
        "failure_code": None,
        "manual_review_required": False,
        "quota_verified": False,
        "provider_billing_verified": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_refund_enabled": False,
    }


# ==================================================
# COLLECT AND PERSIST BILLING EVIDENCE
# ==================================================


def collect_and_record_github_usage(
    *,
    year,
    month,
    authorized=False,
):

    from notifications import (
        github_actions_usage_evidence as ge,
    )

    validate_billing_period(
        year,
        month,
    )

    outcome = build_persistent_collection_result(
        year=year,
        month=month,
    )

    if not persistent_collection_authorized(
        authorized=authorized,
    ):

        outcome["failure_code"] = "PERSISTENT_COLLECTION_NOT_AUTHORIZED"

        outcome["http_request_count"] = 0

        return outcome

    ledger = gb.GitHubUsageRequestLedger()

    store = ge.GitHubUsageEvidenceStore()

    # Verify both databases before attempting collection.
    # Never initialize databases automatically.

    try:

        ledger.snapshot()

        store.snapshot()

    except Exception:

        outcome["failure_code"] = "PERSISTENT_COLLECTION_PREFLIGHT_FAILED"

        outcome["http_request_count"] = 0

        outcome["manual_review_required"] = True

        return outcome

    if not persistent_collection_authorized(
        authorized=authorized,
    ):

        outcome["failure_code"] = "PERSISTENT_COLLECTION_AUTHORIZATION_REVOKED"

        outcome["http_request_count"] = 0

        return outcome

    # ==================================================
    # STAGE 1: HTTP COLLECTION
    # ==================================================

    outcome["collection_invoked"] = True

    try:

        collected = fetch_monthly_billing_usage(
            year=year,
            month=month,
            authorized=True,
        )

    except Exception:

        outcome["status"] = "COLLECTION_UNCERTAIN"

        outcome["failure_code"] = "GITHUB_COLLECTION_STOPPED"

        outcome["manual_review_required"] = True

        # The request may or may not have reached GitHub.
        # Do not report an unverified request count.

        return outcome

    # ==================================================
    # STAGE 2: COLLECTION VALIDATION
    # ==================================================

    try:

        ge.validate_collection_result(collected)

        require(
            collected["billing_year"] == year and collected["billing_month"] == month,
            "Unexpected collected billing period.",
        )

        outcome["http_request_count"] = collected["http_request_count"]

        outcome["request_reservation_id"] = collected["request_reservation_id"]

        verification = verify_collection_reservation(
            collected,
            ledger=ledger,
        )

        require(
            verification["reservation_verified"] is True
            and verification["reservation_id"] == collected["request_reservation_id"],
            "GitHub reservation verification failed.",
        )

        outcome["reservation_verified"] = True

        outcome["collection_result"] = collected

    except Exception:

        outcome["status"] = "EVIDENCE_VALIDATION_FAILED"

        outcome["failure_code"] = "GITHUB_COLLECTION_EVIDENCE_INVALID"

        outcome["manual_review_required"] = True

        return outcome

    # ==================================================
    # STAGE 3: AUTHORIZATION RECHECK
    # ==================================================

    if not persistent_collection_authorized(
        authorized=authorized,
    ):

        outcome["status"] = "EVIDENCE_NOT_PERSISTED"

        outcome["failure_code"] = "EVIDENCE_AUTHORIZATION_REVOKED"

        outcome["manual_review_required"] = True

        return outcome

    # ==================================================
    # STAGE 4: PERSISTENT EVIDENCE
    # ==================================================

    try:

        stored = store.record(
            collected,
            authorized=True,
        )

        require(
            type(stored) is dict
            and stored.get("provider") == "github_actions"
            and stored.get("status") in ("RECORDED", "DUPLICATE")
            and stored.get("evidence_persisted") is True
            and stored.get("execution_authorized") is False
            and stored.get("new_operations_allowed") is False
            and stored.get("reservation_id") == collected["request_reservation_id"],
            "Unexpected GitHub evidence storage result.",
        )

        evidence_id = stored.get("evidence_id")

        checksum = stored.get("payload_sha256")

        recorded_at = stored.get("recorded_at_utc")

        require(
            type(evidence_id) is int
            and evidence_id > 0
            and type(checksum) is str
            and ge.SHA256_PATTERN.fullmatch(checksum) is not None,
            "Invalid stored GitHub evidence metadata.",
        )

        require(
            ge.parse_timestamp(collected["collected_at_utc"])
            <= ge.parse_timestamp(recorded_at)
            <= utc_now(),
            "Invalid stored GitHub evidence chronology.",
        )

        _, expected_checksum = ge.canonical_payload(collected)

        require(
            checksum == expected_checksum,
            "Stored GitHub evidence checksum mismatch.",
        )

        outcome["evidence_id"] = evidence_id

        outcome["evidence_sha256"] = checksum

        outcome["evidence_recorded_at_utc"] = recorded_at

        outcome["evidence_persisted"] = True

        outcome["status"] = "COLLECTED_AND_RECORDED_UNVERIFIED"

        return outcome

    except Exception:

        outcome["status"] = "EVIDENCE_PERSISTENCE_UNCERTAIN"

        outcome["failure_code"] = "GITHUB_EVIDENCE_PERSISTENCE_STOPPED"

        outcome["manual_review_required"] = True

        return outcome


# ==================================================
# CURRENT MONTH PERSISTENT COLLECTION
# ==================================================


def collect_and_record_current_month_usage(
    *,
    authorized=False,
):

    now = utc_now()

    return collect_and_record_github_usage(
        year=now.year,
        month=now.month,
        authorized=authorized,
    )


# ==================================================
# UPDATED IMPLEMENTATION INVENTORY
# ==================================================


def github_usage_inventory():

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "github_actions",
        "billing_endpoint": BILLING_PATH,
        "billing_parser_implemented": True,
        "decimal_accounting_implemented": True,
        "sku_breakdown_implemented": True,
        "execution_minutes_implemented": True,
        "allowance_mapping_verified": False,
        "storage_mapping_verified": False,
        "request_budget_integrated": True,
        "http_transport_implemented": True,
        "collection_lock_implemented": True,
        "persistent_evidence_integrated": True,
        "reservation_cross_verification_implemented": True,
        "resource_monitoring_integrated": False,
        "durable_cycle_idempotency_implemented": False,
        "offline_verification_completed": False,
        "live_collection_ready": (LIVE_GITHUB_USAGE_COLLECTION_READY),
        "live_persistent_collection_ready": (LIVE_PERSISTENT_COLLECTION_READY),
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_refund_enabled": False,
    }
