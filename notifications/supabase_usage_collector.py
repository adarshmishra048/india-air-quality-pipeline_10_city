"""Budget-protected Supabase resource usage collection."""

from __future__ import annotations

import math
import re
from datetime import datetime, timezone
from types import MappingProxyType

SCHEMA_VERSION = 1

LIVE_SUPABASE_USAGE_COLLECTION_READY = False

AUTHORIZATION_ENV = "PIPELINE_SUPABASE_USAGE_COLLECTION_ENABLED"
TOKEN_ENV = "SUPABASE_MANAGEMENT_API_TOKEN"
ORGANIZATION_ENV = "SUPABASE_ORGANIZATION_SLUG"

API_BASE_URL = "https://api.supabase.com"

CATALOG_PATH = "/v2/public/usage-meter-catalog"

MAX_RESPONSE_BYTES = 2_000_000
MAX_CATALOG_METERS = 256
MAX_USAGE_WINDOW_DAYS = 60

CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 30

METER_ID_PATTERN = re.compile(r"[a-z][a-z0-9_]{0,127}")
VARIANT_ID_PATTERN = re.compile(r"[a-z0-9][a-z0-9_]{0,127}")

SUPPORTED_METRICS = MappingProxyType(
    {
        "database_size": "database_size",
        "storage_size": "storage_size",
        "egress": "egress",
        "cached_egress": "egress",
        "log_ingestion": "logs_ingested",
        "log_query": "logs_queried",
        "monthly_active_users": "monthly_active_users",
        "third_party_mau": "monthly_active_users",
        "realtime_connections": "realtime_peak_connections",
        "realtime_messages": "realtime_messages",
        "edge_function_invocations": "function_invocations",
    }
)

SUPPORTED_UNITS = frozenset(
    {
        "hour",
        "byte",
        "gigabyte",
        "iops",
        "mbps",
        "connection",
        "message",
        "event",
        "invocation",
        "minute",
        "user",
        "image",
    }
)

SUPPORTED_AGGREGATIONS = frozenset(
    {
        "sum",
        "max",
        "last",
    }
)

SUPPORTED_KINDS = frozenset(
    {
        "counter",
        "gauge_max",
        "gauge_last",
    }
)


class SupabaseUsageError(RuntimeError):
    """Raised when Supabase usage evidence is unsafe."""


def require(condition, message):
    if not condition:
        raise SupabaseUsageError(message)


def utc_now():
    return datetime.now(timezone.utc)


def validate_quantity(value):

    require(
        type(value) in (int, float),
        "Usage quantity must be numeric.",
    )

    require(
        math.isfinite(value) and value >= 0,
        "Usage quantity must be finite and non-negative.",
    )

    return value


def validate_meter_id(value):

    require(
        type(value) is str and METER_ID_PATTERN.fullmatch(value) is not None,
        "Invalid usage meter identifier.",
    )

    return value


def validate_variant_id(value):

    require(
        type(value) is str and VARIANT_ID_PATTERN.fullmatch(value) is not None,
        "Invalid usage variant identifier.",
    )

    return value


def parse_catalog(payload):

    require(
        type(payload) is dict,
        "Invalid catalog response.",
    )

    entries = payload.get("data")

    require(
        type(entries) is list and 0 < len(entries) <= MAX_CATALOG_METERS,
        "Invalid catalog size.",
    )

    catalog = {}
    seen_meter_ids = set()

    for entry in entries:

        require(
            type(entry) is dict,
            "Invalid catalog entry.",
        )

        require(
            entry.get("type") == "usage_meter",
            "Unexpected catalog entry type.",
        )

        meter_id = validate_meter_id(entry.get("id"))

        require(
            meter_id not in seen_meter_ids,
            "Duplicate usage meter.",
        )

        seen_meter_ids.add(meter_id)

        attributes = entry.get("attributes")

        require(
            type(attributes) is dict,
            "Missing meter attributes.",
        )

        status = attributes.get("status")

        require(
            status in ("active", "deprecated"),
            "Unknown meter status.",
        )

        if status == "deprecated":
            continue

        unit = attributes.get("unit")
        kind = attributes.get("kind")
        aggregation = attributes.get("cycle_aggregation")
        display_aggregation = attributes.get("display_aggregation")

        require(
            unit in SUPPORTED_UNITS,
            "Unsupported meter unit.",
        )

        require(
            kind in SUPPORTED_KINDS,
            "Unsupported meter kind.",
        )

        require(
            aggregation in SUPPORTED_AGGREGATIONS,
            "Unsupported cycle aggregation.",
        )

        require(
            display_aggregation in SUPPORTED_AGGREGATIONS,
            "Unsupported display aggregation.",
        )

        divisor = validate_quantity(attributes.get("display_divisor"))

        require(
            divisor > 0,
            "Invalid display divisor.",
        )

        display_unit = attributes.get("display_unit")

        require(
            type(display_unit) is str and 0 < len(display_unit) <= 64,
            "Invalid display unit.",
        )

        require(
            "cycle_display_unit" in attributes,
            "Missing cycle display unit.",
        )

        cycle_display_unit = attributes["cycle_display_unit"]

        require(
            cycle_display_unit is None
            or (
                type(cycle_display_unit) is str
                and 0 < len(cycle_display_unit) <= 64
                and cycle_display_unit.strip() == cycle_display_unit
                and cycle_display_unit.isprintable()
            ),
            "Invalid cycle display unit.",
        )

        variants = attributes.get("variants")

        require(
            type(variants) is list and len(variants) <= 256,
            "Invalid meter variants.",
        )

        seen_variants = set()
        active_variants = []

        for variant in variants:

            require(
                type(variant) is dict,
                "Invalid meter variant.",
            )

            variant_id = validate_variant_id(variant.get("id"))

            require(
                variant_id not in seen_variants,
                "Duplicate meter variant.",
            )

            seen_variants.add(variant_id)

            variant_status = variant.get("status")

            require(
                variant_status in ("active", "deprecated"),
                "Unknown variant status.",
            )

            if variant_status == "active":
                active_variants.append(variant_id)

        catalog[meter_id] = {
            "meter_id": meter_id,
            "unit": unit,
            "kind": kind,
            "cycle_aggregation": aggregation,
            "display_aggregation": display_aggregation,
            "display_unit": display_unit,
            "display_divisor": divisor,
            "cycle_display_unit": cycle_display_unit,
            "active_variants": tuple(active_variants),
        }

    return catalog


def build_catalog_inventory(catalog):

    require(
        type(catalog) is dict,
        "Invalid parsed catalog.",
    )

    metrics = {}

    for metric_name, meter_id in SUPPORTED_METRICS.items():

        definition = catalog.get(meter_id)

        metrics[metric_name] = {
            "meter_id": meter_id,
            "catalog_available": definition is not None,
            "definition": definition,
            "mapping_verified": False,
            "quota_verified": False,
            "execution_authorized": False,
        }

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "catalog_meter_count": len(catalog),
        "supported_metric_count": len(SUPPORTED_METRICS),
        "metrics": metrics,
        "provider_billing_verified": False,
        "execution_authorized": False,
    }


def usage_collector_inventory():

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "supported_metrics": tuple(SUPPORTED_METRICS),
        "supported_metric_count": len(SUPPORTED_METRICS),
        "candidate_meter_count": len(set(SUPPORTED_METRICS.values())),
        # Implementation status
        "catalog_parser_implemented": True,
        "usage_parser_implemented": True,
        "persistent_request_budget_implemented": True,
        "http_transport_implemented": True,
        "catalog_cache_implemented": True,
        "request_pacing_implemented": True,
        "evidence_mapping_foundation_implemented": True,
        # Verification status
        "offline_verification_completed": False,
        "provider_contract_verified": False,
        "meter_mapping_verified": False,
        "quota_mapping_verified": False,
        "billing_period_verified": False,
        "provider_freshness_verified": False,
        "provider_billing_verified": False,
        # Operational readiness
        "catalog_parser_ready": True,
        "usage_parser_ready": False,
        "persistent_request_budget_ready": False,
        "persistent_evidence_ready": False,
        "live_collection_ready": (LIVE_SUPABASE_USAGE_COLLECTION_READY),
        "live_evidence_mapping_ready": (LIVE_SUPABASE_EVIDENCE_MAPPING_READY),
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "execution_authorized": False,
    }


def parse_usage_timestamp(value):

    require(
        type(value) is str and 0 < len(value) <= 64,
        "Invalid usage timestamp.",
    )

    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise SupabaseUsageError("Malformed usage timestamp.") from exc

    require(
        timestamp.tzinfo is not None,
        "Usage timestamp must include timezone.",
    )

    return timestamp.astimezone(timezone.utc)


def validate_usage_window(start_at, end_at):

    start = parse_usage_timestamp(start_at)
    end = parse_usage_timestamp(end_at)

    require(
        start < end,
        "Invalid usage window.",
    )

    require(
        (end - start).total_seconds() <= MAX_USAGE_WINDOW_DAYS * 86400,
        "Usage window exceeds allowed duration.",
    )

    require(
        all(
            value == 0
            for value in (
                start.minute,
                start.second,
                start.microsecond,
                end.minute,
                end.second,
                end.microsecond,
            )
        ),
        "Usage window must be hour-aligned.",
    )

    return start, end


def parse_usage_variants(entries, definition):

    require(
        type(entries) is list and len(entries) <= 256,
        "Invalid usage variants.",
    )

    quantities = {}

    allowed_variants = set(definition["active_variants"])

    for entry in entries:

        require(
            type(entry) is dict,
            "Invalid usage variant.",
        )

        variant_id = validate_variant_id(entry.get("variant"))

        require(
            variant_id in allowed_variants,
            "Unknown or inactive usage variant.",
        )

        require(
            variant_id not in quantities,
            "Duplicate usage variant.",
        )

        quantities[variant_id] = validate_quantity(entry.get("quantity"))

    return quantities


def parse_usage_response(
    payload,
    *,
    meter_id,
    catalog,
    expected_start_at,
    expected_end_at,
):

    meter_id = validate_meter_id(meter_id)

    require(
        type(catalog) is dict and meter_id in catalog,
        "Meter is missing from validated catalog.",
    )

    definition = catalog[meter_id]

    expected_start, expected_end = validate_usage_window(
        expected_start_at,
        expected_end_at,
    )

    require(
        type(payload) is dict,
        "Invalid usage response.",
    )

    data = payload.get("data")

    require(
        type(data) is dict,
        "Missing usage response data.",
    )

    require(
        data.get("id") == meter_id,
        "Usage response meter mismatch.",
    )

    attributes = data.get("attributes")

    require(
        type(attributes) is dict,
        "Missing usage response attributes.",
    )

    start, end = validate_usage_window(
        attributes.get("start_at"),
        attributes.get("end_at"),
    )

    require(
        start == expected_start and end == expected_end,
        "Usage response window mismatch.",
    )

    aggregation = attributes.get("aggregation")

    require(
        aggregation in SUPPORTED_AGGREGATIONS,
        "Unknown usage aggregation.",
    )

    require(
        aggregation == definition["cycle_aggregation"],
        "Usage aggregation differs from catalog.",
    )

    granularity = attributes.get("granularity")

    require(
        granularity in ("hour", "day", "week"),
        "Unknown usage granularity.",
    )

    summary = attributes.get("summary")

    require(
        type(summary) is dict,
        "Missing usage summary.",
    )

    quantity = validate_quantity(summary.get("quantity"))

    variants = parse_usage_variants(
        summary.get("variants"),
        definition,
    )

    divisor = validate_quantity(definition["display_divisor"])

    require(
        divisor > 0,
        "Invalid display divisor.",
    )

    display_quantity = validate_quantity(quantity / divisor)

    display_variants = {
        variant: validate_quantity(value / divisor)
        for variant, value in variants.items()
    }

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "meter_id": meter_id,
        "status": "PARSED",
        "window_start_at": start.isoformat(),
        "window_end_at": end.isoformat(),
        "parsed_at_utc": utc_now().isoformat(),
        "granularity": granularity,
        "aggregation": aggregation,
        "kind": definition["kind"],
        "base_quantity": quantity,
        "base_unit": definition["unit"],
        "display_quantity": display_quantity,
        "display_unit": definition["display_unit"],
        "cycle_display_unit": definition["cycle_display_unit"],
        "base_variants": variants,
        "display_variants": display_variants,
        "mapping_verified": False,
        "quota_verified": False,
        "billing_period_verified": False,
        "provider_billing_verified": False,
        "evidence_persisted": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# RESTRICTED MANAGEMENT API TRANSPORT
# ==================================================

import json
import os
import time

import requests

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from notifications import supabase_usage_budget as ub

ORGANIZATION_PATTERN = re.compile(r"[a-z0-9][a-z0-9-]{0,127}")

TOKEN_PATTERN = re.compile(r"[A-Za-z0-9._~-]{16,4096}")

MAX_REQUEST_DURATION_SECONDS = 60


def collection_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_SUPABASE_USAGE_COLLECTION_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and ub.budget_authorized(authorized=True)
    )


def read_management_token():

    token = os.environ.get(TOKEN_ENV)

    require(
        type(token) is str and TOKEN_PATTERN.fullmatch(token) is not None,
        "Management API credential unavailable or invalid.",
    )

    return token


def read_organization_slug():

    slug = os.environ.get(ORGANIZATION_ENV)

    require(
        type(slug) is str and ORGANIZATION_PATTERN.fullmatch(slug) is not None,
        "Organization slug unavailable or invalid.",
    )

    return slug


def reject_duplicate_json_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate JSON response key.",
        )

        result[key] = value

    return result


def reject_nonfinite_json(value):

    raise SupabaseUsageError("Non-finite JSON value received.")


def decode_json_response(response, *, started_at):

    content_type = response.headers.get(
        "Content-Type",
        "",
    )

    require(
        content_type.split(";")[0].strip().lower() == "application/json",
        "Unexpected Management API content type.",
    )

    content_length = response.headers.get("Content-Length")

    if content_length is not None:

        require(
            type(content_length) is str
            and len(content_length) <= 16
            and content_length.isascii()
            and content_length.isdigit(),
            "Invalid response content length.",
        )

        require(
            int(content_length) <= MAX_RESPONSE_BYTES,
            "Management API response exceeds size limit.",
        )

    chunks = bytearray()

    for chunk in response.iter_content(chunk_size=8192):

        require(
            time.monotonic() - started_at <= MAX_REQUEST_DURATION_SECONDS,
            "Management API request duration exceeded.",
        )

        if not chunk:
            continue

        require(
            len(chunks) + len(chunk) <= MAX_RESPONSE_BYTES,
            "Management API response exceeds size limit.",
        )

        chunks.extend(chunk)

    require(
        len(chunks) > 0,
        "Empty Management API response.",
    )

    require(
        time.monotonic() - started_at <= MAX_REQUEST_DURATION_SECONDS,
        "Management API request duration exceeded.",
    )

    try:

        payload = json.loads(
            chunks.decode("utf-8"),
            object_pairs_hook=reject_duplicate_json_keys,
            parse_constant=reject_nonfinite_json,
        )

    except (ValueError, UnicodeError, RecursionError):

        raise SupabaseUsageError("Invalid Management API JSON response.") from None

    require(
        type(payload) is dict,
        "Unexpected Management API response structure.",
    )

    return payload


def build_request_specification(
    category,
    *,
    meter_id=None,
    start_at=None,
    end_at=None,
):

    ub.validate_category(category)

    if category is ub.UsageRequestCategory.CATALOG:

        require(
            meter_id is None and start_at is None and end_at is None,
            "Unexpected catalog request parameters.",
        )

        return CATALOG_PATH, {}

    meter_id = validate_meter_id(meter_id)

    require(
        meter_id in SUPPORTED_METRICS.values(),
        "Usage meter is not permitted.",
    )

    slug = read_organization_slug()

    start, end = validate_usage_window(
        start_at,
        end_at,
    )

    require(
        end <= utc_now(),
        "Future usage windows are not permitted.",
    )

    path = f"/v2/organizations/{slug}" f"/usage/meters/{meter_id}"

    params = {
        "start_at": start.isoformat(),
        "end_at": end.isoformat(),
    }

    return path, params


def execute_management_request(
    category,
    *,
    meter_id=None,
    start_at=None,
    end_at=None,
    authorized=False,
):

    require(
        collection_authorized(authorized=authorized),
        "Management API collection is disabled.",
    )

    path, params = build_request_specification(
        category,
        meter_id=meter_id,
        start_at=start_at,
        end_at=end_at,
    )

    token = read_management_token()

    url = API_BASE_URL + path

    retry_policy = Retry(
        total=0,
        connect=0,
        read=0,
        redirect=0,
        status=0,
        other=0,
        raise_on_redirect=False,
        raise_on_status=False,
    )

    with requests.Session() as session:

        session.trust_env = False
        session.verify = True
        session.proxies.clear()
        session.auth = None

        for adapter in session.adapters.values():
            adapter.close()

        session.adapters.clear()

        session.mount(
            "https://api.supabase.com/",
            HTTPAdapter(max_retries=retry_policy),
        )

        headers = {
            "Authorization": f"Bearer {token}",
            "Accept": "application/json",
            "Accept-Encoding": "identity",
        }

        ledger = ub.SupabaseUsageRequestLedger()

        require(
            collection_authorized(authorized=authorized),
            "Management API authorization revoked.",
        )

        # Persist the reservation before transmission.
        # Failed attempts are never refunded.

        require(
            ledger.reserve(
                category,
                authorized=True,
            )
            is True,
            "Management API budget reservation failed.",
        )

        require(
            collection_authorized(authorized=authorized),
            "Management API authorization revoked.",
        )

        started_at = time.monotonic()

        try:

            with session.get(
                url,
                params=params,
                headers=headers,
                timeout=(
                    CONNECT_TIMEOUT_SECONDS,
                    READ_TIMEOUT_SECONDS,
                ),
                allow_redirects=False,
                stream=True,
                verify=True,
            ) as response:

                require(
                    type(response.status_code) is int,
                    "Invalid Management API status.",
                )

                require(
                    response.status_code == 200,
                    (
                        "Management API request failed "
                        f"with HTTP {response.status_code}."
                    ),
                )

                payload = decode_json_response(
                    response,
                    started_at=started_at,
                )

        except requests.RequestException:

            raise SupabaseUsageError(
                "Management API transport failed. " "Automatic retry is disabled."
            ) from None

    return payload


# ==================================================
# PUBLIC COLLECTION OPERATIONS
# ==================================================


def fetch_usage_catalog(*, authorized=False):

    payload = execute_management_request(
        ub.UsageRequestCategory.CATALOG,
        authorized=authorized,
    )

    return parse_catalog(payload)


def fetch_meter_usage(
    *,
    meter_id,
    catalog,
    start_at,
    end_at,
    authorized=False,
):

    meter_id = validate_meter_id(meter_id)

    require(
        type(catalog) is dict and meter_id in catalog,
        "Meter missing from validated catalog.",
    )

    payload = execute_management_request(
        ub.UsageRequestCategory.USAGE,
        meter_id=meter_id,
        start_at=start_at,
        end_at=end_at,
        authorized=authorized,
    )

    data = payload.get("data")

    require(
        type(data) is dict and data.get("type") == "organization_usage_meter",
        "Unexpected usage response resource type.",
    )

    return parse_usage_response(
        payload,
        meter_id=meter_id,
        catalog=catalog,
        expected_start_at=start_at,
        expected_end_at=end_at,
    )


# ==================================================
# RESOURCE EVIDENCE PERSISTENCE
# ==================================================

from notifications import resource_monitor as rm
from notifications import resource_collector as rc

from notifications.resource_evidence_store import (
    ResourceEvidenceStore,
)

LIVE_SUPABASE_EVIDENCE_MAPPING_READY = False


def evidence_mapping_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_SUPABASE_EVIDENCE_MAPPING_READY is True
        and collection_authorized(authorized=True)
    )


def build_unverified_usage_observation(
    *,
    metric_name,
    parsed_usage,
):

    require(
        type(metric_name) is str and metric_name in SUPPORTED_METRICS,
        "Unsupported Supabase resource metric.",
    )

    require(
        type(parsed_usage) is dict,
        "Invalid parsed usage observation.",
    )

    require(
        parsed_usage.get("schema_version") == SCHEMA_VERSION
        and parsed_usage.get("provider") == "supabase"
        and parsed_usage.get("status") == "PARSED",
        "Invalid Supabase usage evidence.",
    )

    require(
        parsed_usage.get("meter_id") == SUPPORTED_METRICS[metric_name],
        "Supabase resource meter mismatch.",
    )

    require(
        parsed_usage.get("execution_authorized") is False,
        "Unexpected usage authorization state.",
    )

    # Candidate meter mappings are not yet verified.
    # Never assign aggregate quantities to variant-specific
    # resource metrics without verified mapping evidence.

    metric = rm.ResourceMetric(
        provider=rm.Provider.SUPABASE,
        metric=metric_name,
        used=None,
        limit=None,
        unit=rc.METRIC_UNITS[metric_name],
        observed_at_utc=None,
        source=rm.EvidenceSource.PROVIDER_API,
        billing_period_start=None,
        billing_period_end=None,
        unavailable=False,
    )

    rc.validate_collected_metric(
        metric,
        provider=rm.Provider.SUPABASE,
        metric_name=metric_name,
    )

    decision = rm.evaluate_metric(metric)

    require(
        decision.status is rm.UsageStatus.UNKNOWN
        and decision.new_operations_allowed is False,
        "Unverified usage must not authorize execution.",
    )

    return metric


def record_unverified_usage_observation(
    *,
    metric_name,
    parsed_usage,
    authorized=False,
    store=None,
):

    require(
        evidence_mapping_authorized(authorized=authorized),
        "Supabase evidence recording is disabled.",
    )

    metric = build_unverified_usage_observation(
        metric_name=metric_name,
        parsed_usage=parsed_usage,
    )

    if store is None:

        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    # Do not replace existing provider observations with
    # incomplete candidate evidence.

    existing = store.latest(
        rm.Provider.SUPABASE,
        metric_name,
    )

    if existing is not None:

        return {
            "schema_version": SCHEMA_VERSION,
            "provider": "supabase",
            "metric": metric_name,
            "status": "EXISTING_EVIDENCE_RETAINED",
            "evidence_persisted": False,
            "mapping_verified": False,
            "quota_verified": False,
            "billing_period_verified": False,
            "provider_billing_verified": False,
            "execution_authorized": False,
        }

    require(
        evidence_mapping_authorized(authorized=authorized),
        "Supabase evidence authorization revoked.",
    )

    persistence = store.record(
        metric,
        authorized=True,
    )

    require(
        persistence["status"]
        in (
            "RECORDED",
            "DUPLICATE",
        ),
        "Unexpected evidence persistence status.",
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "metric": metric_name,
        "status": "UNVERIFIED",
        "evidence_persisted": True,
        "persistence_status": persistence["status"],
        "observation_id": persistence["observation_id"],
        "payload_sha256": persistence["payload_sha256"],
        "mapping_verified": False,
        "quota_verified": False,
        "billing_period_verified": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# PROVIDER CATALOG RESOURCE MAPPINGS
# ==================================================

RESOURCE_METER_MAPPINGS = MappingProxyType(
    {
        # meter, variant, unit, divisor, aggregation,
        # kind, cycle display unit
        "database_size": (
            "database_size",
            None,
            "GB",
            1_000_000_000,
            "sum",
            "counter",
            "GB-hours",
        ),
        "storage_size": (
            "storage_size",
            None,
            "GB",
            1_000_000_000,
            "sum",
            "counter",
            "GB-hours",
        ),
        "egress": (
            "egress",
            "uncached",
            "GB",
            1_000_000_000,
            "sum",
            "counter",
            None,
        ),
        "cached_egress": (
            "egress",
            "cached",
            "GB",
            1_000_000_000,
            "sum",
            "counter",
            None,
        ),
        "log_ingestion": (
            "logs_ingested",
            None,
            "GB",
            1_000_000_000,
            "sum",
            "counter",
            None,
        ),
        "log_query": (
            "logs_queried",
            None,
            "GB",
            1_000_000_000,
            "sum",
            "counter",
            None,
        ),
        "monthly_active_users": (
            "monthly_active_users",
            "platform",
            "users",
            1,
            "last",
            "gauge_last",
            None,
        ),
        "third_party_mau": (
            "monthly_active_users",
            "third_party",
            "users",
            1,
            "last",
            "gauge_last",
            None,
        ),
        "realtime_connections": (
            "realtime_peak_connections",
            None,
            "connections",
            1,
            "max",
            "gauge_max",
            None,
        ),
        "realtime_messages": (
            "realtime_messages",
            None,
            "messages",
            1,
            "sum",
            "counter",
            None,
        ),
        "edge_function_invocations": (
            "function_invocations",
            None,
            "invocations",
            1,
            "sum",
            "counter",
            None,
        ),
    }
)


RESOURCE_BASE_UNITS = MappingProxyType(
    {
        "GB": "byte",
        "users": "user",
        "connections": "connection",
        "messages": "message",
        "invocations": "invocation",
    }
)


def validate_resource_meter_mapping(
    metric_name,
    catalog,
):

    require(
        type(metric_name) is str and metric_name in RESOURCE_METER_MAPPINGS,
        "Unsupported resource meter mapping.",
    )

    require(
        type(catalog) is dict,
        "Invalid parsed catalog.",
    )

    (
        meter_id,
        variant_id,
        display_unit,
        divisor,
        aggregation,
        kind,
        cycle_unit,
    ) = RESOURCE_METER_MAPPINGS[metric_name]

    require(
        SUPPORTED_METRICS[metric_name] == meter_id,
        "Resource meter configuration mismatch.",
    )

    definition = catalog.get(meter_id)

    require(
        type(definition) is dict,
        "Required resource meter is unavailable.",
    )

    require(
        definition.get("meter_id") == meter_id
        and definition.get("unit") == RESOURCE_BASE_UNITS[display_unit]
        and definition.get("display_unit") == display_unit
        and definition.get("display_divisor") == divisor
        and definition.get("cycle_aggregation") == aggregation
        and definition.get("kind") == kind
        and definition.get("cycle_display_unit") == cycle_unit,
        "Provider meter definition has changed.",
    )

    variants = definition.get("active_variants")

    require(
        type(variants) is tuple,
        "Invalid active meter variants.",
    )

    if variant_id is not None:

        require(
            variant_id in variants,
            "Required resource variant is unavailable.",
        )

    else:

        require(
            not variants,
            "Unexpected resource meter variants.",
        )

    expected_display_aggregation = (
        "last" if metric_name in ("database_size", "storage_size") else aggregation
    )

    require(
        definition.get("display_aggregation") == expected_display_aggregation,
        "Provider display aggregation has changed.",
    )

    return {
        "metric": metric_name,
        "meter_id": meter_id,
        "variant_id": variant_id,
        "display_unit": display_unit,
        "display_divisor": divisor,
        "cycle_aggregation": aggregation,
        "display_aggregation": expected_display_aggregation,
        "cycle_display_unit": cycle_unit,
        "kind": kind,
        "catalog_mapping_verified": True,
        "quota_verified": False,
        "provider_freshness_verified": False,
        "execution_authorized": False,
    }


def validate_all_resource_meter_mappings(catalog):

    mappings = {
        metric_name: validate_resource_meter_mapping(
            metric_name,
            catalog,
        )
        for metric_name in RESOURCE_METER_MAPPINGS
    }

    require(
        set(mappings) == set(SUPPORTED_METRICS),
        "Incomplete resource meter mapping.",
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "status": "CATALOG_MAPPINGS_VALIDATED",
        "metric_count": len(mappings),
        "meter_count": len({mapping["meter_id"] for mapping in mappings.values()}),
        "mappings": mappings,
        "catalog_mapping_verified": True,
        "quota_verified": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
    }


# ==================================================
# RESOURCE USAGE QUANTITY EXTRACTION
# ==================================================


def extract_resource_usage_quantity(
    *,
    metric_name,
    parsed_usage,
    catalog,
):

    mapping = validate_resource_meter_mapping(
        metric_name,
        catalog,
    )

    require(
        type(parsed_usage) is dict,
        "Invalid parsed usage evidence.",
    )

    require(
        parsed_usage.get("schema_version") == SCHEMA_VERSION
        and parsed_usage.get("provider") == "supabase"
        and parsed_usage.get("status") == "PARSED"
        and parsed_usage.get("execution_authorized") is False,
        "Unexpected usage evidence structure.",
    )

    require(
        parsed_usage.get("meter_id") == mapping["meter_id"]
        and parsed_usage.get("aggregation") == mapping["cycle_aggregation"]
        and parsed_usage.get("kind") == mapping["kind"]
        and parsed_usage.get("display_unit") == mapping["display_unit"]
        and parsed_usage.get("base_unit")
        == RESOURCE_BASE_UNITS[mapping["display_unit"]]
        and parsed_usage.get("cycle_display_unit") == mapping["cycle_display_unit"],
        "Usage evidence does not match resource mapping.",
    )

    start, end = validate_usage_window(
        parsed_usage.get("window_start_at"),
        parsed_usage.get("window_end_at"),
    )

    require(
        end <= utc_now(),
        "Future usage evidence is not permitted.",
    )

    result = {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "metric": metric_name,
        "meter_id": mapping["meter_id"],
        "variant_id": mapping["variant_id"],
        "window_start_at": start.isoformat(),
        "window_end_at": end.isoformat(),
        "used": None,
        "limit": None,
        "percentage": None,
        "unit": mapping["display_unit"],
        "observed_at_utc": None,
        "catalog_mapping_verified": True,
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

    # Billing-cycle storage quantities are GB-hours.
    # They cannot be compared with current GB allowances.

    if mapping["cycle_display_unit"] is not None:

        return {
            **result,
            "status": "CURRENT_USAGE_REQUIRED",
            "reason": (
                "Billing-cycle quantity cannot represent " "current resource usage."
            ),
        }

    variant_id = mapping["variant_id"]

    if variant_id is None:

        base_quantity = validate_quantity(parsed_usage.get("base_quantity"))

        reported_quantity = validate_quantity(parsed_usage.get("display_quantity"))

    else:

        base_variants = parsed_usage.get("base_variants")
        display_variants = parsed_usage.get("display_variants")

        require(
            type(base_variants) is dict and type(display_variants) is dict,
            "Invalid variant usage evidence.",
        )

        if variant_id not in base_variants or variant_id not in display_variants:

            return {
                **result,
                "status": "VARIANT_USAGE_UNAVAILABLE",
                "reason": ("Required variant quantity is missing."),
            }

        base_quantity = validate_quantity(base_variants[variant_id])

        reported_quantity = validate_quantity(display_variants[variant_id])

    converted_quantity = validate_quantity(base_quantity / mapping["display_divisor"])

    require(
        converted_quantity == reported_quantity,
        "Usage quantity conversion mismatch.",
    )

    return {
        **result,
        "status": "QUANTITY_EXTRACTED",
        "used": converted_quantity,
        "reason": (
            "Quantity extracted successfully. "
            "Quota, billing period and freshness "
            "remain unverified."
        ),
    }
