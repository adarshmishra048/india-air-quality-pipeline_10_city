"""Passive collection of OpenAQ rate-limit evidence."""

from __future__ import annotations

import re

from collections.abc import Mapping
from datetime import datetime, timezone

from notifications import resource_monitor as rm
from notifications.resource_evidence_store import (
    ResourceEvidenceStore,
)

SCHEMA_VERSION = 1

LIVE_OPENAQ_QUOTA_COLLECTION_READY = False

MAX_HEADER_LENGTH = 32
MAX_HEADER_VALUE = 2**63 - 1

RATE_LIMIT_HEADERS = {
    "used": "x-ratelimit-used",
    "limit": "x-ratelimit-limit",
    "remaining": "x-ratelimit-remaining",
    "reset": "x-ratelimit-reset",
}


class OpenAQQuotaError(RuntimeError):
    """Invalid OpenAQ quota evidence."""


def require(condition, message):

    if not condition:
        raise OpenAQQuotaError(message)


def utc_now():

    return datetime.now(timezone.utc)


def parse_header_integer(value, *, field):

    require(
        type(value) is str,
        f"Invalid {field} header type.",
    )

    require(
        0 < len(value) <= MAX_HEADER_LENGTH,
        f"Invalid {field} header length.",
    )

    require(
        re.fullmatch(r"[0-9]+", value) is not None,
        f"Invalid {field} header value.",
    )

    parsed = int(value)

    require(
        0 <= parsed <= MAX_HEADER_VALUE,
        f"{field} header outside supported range.",
    )

    return parsed


def validate_observation_time(value):

    require(
        type(value) is datetime,
        "Invalid observation timestamp.",
    )

    require(
        value.tzinfo is not None and value.utcoffset() == timezone.utc.utcoffset(value),
        "UTC observation timestamp required.",
    )

    require(
        value <= utc_now(),
        "Future observation timestamp prohibited.",
    )

    return value


def build_result(*, observed_at, status, reason=None):

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "openaq",
        "metric": "openaq_quota",
        "status": status,
        "reason": reason,
        "source": "PROVIDER_RESPONSE_HEADERS",
        "observed_at_utc": observed_at.isoformat(),
        "used": None,
        "limit": None,
        "remaining": None,
        "reset_header_value": None,
        "percentage": None,
        "unit": "requests",
        "rate_limit_window_verified": False,
        "reset_semantics_verified": False,
        "expires_at_utc": None,
        "provider_billing_verified": False,
        "evidence_persisted": False,
        "additional_cloud_requests": 0,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


def collect_quota_headers(
    headers,
    *,
    observed_at=None,
):

    if observed_at is None:
        observed_at = utc_now()

    validate_observation_time(observed_at)

    require(
        isinstance(headers, Mapping),
        "Invalid HTTP response headers.",
    )

    result = build_result(
        observed_at=observed_at,
        status="UNAVAILABLE",
    )

    normalized = {}

    try:

        for name, value in headers.items():

            require(
                type(name) is str,
                "Invalid HTTP header name.",
            )

            canonical_name = name.lower()

            if canonical_name not in RATE_LIMIT_HEADERS.values():
                continue

            require(
                canonical_name not in normalized,
                "Duplicate rate-limit header.",
            )

            normalized[canonical_name] = value

        missing = tuple(
            header for header in RATE_LIMIT_HEADERS.values() if header not in normalized
        )

        if missing:

            result["reason"] = "RATE_LIMIT_HEADERS_MISSING"
            result["missing_headers"] = missing

            return result

        values = {
            field: parse_header_integer(
                normalized[header],
                field=field,
            )
            for field, header in RATE_LIMIT_HEADERS.items()
        }

        used = values["used"]
        limit = values["limit"]
        remaining = values["remaining"]
        reset = values["reset"]

        require(
            limit > 0,
            "Rate-limit capacity must be positive.",
        )

        require(
            remaining <= limit,
            "Remaining quota exceeds capacity.",
        )

        require(
            remaining == max(0, limit - used),
            "Inconsistent rate-limit evidence.",
        )

        percentage = round(
            (used / limit) * 100,
            4,
        )

        result.update(
            {
                "status": "OBSERVED",
                "reason": None,
                "used": used,
                "limit": limit,
                "remaining": remaining,
                "reset_header_value": reset,
                "percentage": percentage,
            }
        )

        return result

    except OpenAQQuotaError:

        result["status"] = "INVALID"
        result["reason"] = "INVALID_RATE_LIMIT_EVIDENCE"

        return result


def collect_response_quota(response):

    observed_at = utc_now()

    status_code = getattr(
        response,
        "status_code",
        None,
    )

    if type(status_code) is not int or not 100 <= status_code <= 599:

        return build_result(
            observed_at=observed_at,
            status="INVALID",
            reason="INVALID_HTTP_RESPONSE",
        )

    if not (200 <= status_code < 300 or status_code == 429):

        return build_result(
            observed_at=observed_at,
            status="UNAVAILABLE",
            reason="UNSUPPORTED_HTTP_STATUS",
        )

    headers = getattr(
        response,
        "headers",
        None,
    )

    if not isinstance(headers, Mapping):

        return build_result(
            observed_at=observed_at,
            status="UNAVAILABLE",
            reason="RESPONSE_HEADERS_UNAVAILABLE",
        )

    result = collect_quota_headers(
        headers,
        observed_at=observed_at,
    )

    result["http_status"] = status_code

    return result


def quota_collector_inventory():

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "openaq",
        "metric": "openaq_quota",
        "passive_collection_supported": True,
        "supported_headers": tuple(RATE_LIMIT_HEADERS.values()),
        "live_collection_ready": (LIVE_OPENAQ_QUOTA_COLLECTION_READY),
        "persistent_collection_ready": False,
        "rate_limit_window_verified": False,
        "reset_semantics_verified": False,
        "provider_billing_verified": False,
        "additional_cloud_requests": 0,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


def record_response_quota(
    response,
    *,
    authorized=False,
    store=None,
):
    """Persist passive OpenAQ quota evidence."""

    require(
        authorized is True,
        "Explicit quota recording approval required.",
    )

    require(
        LIVE_OPENAQ_QUOTA_COLLECTION_READY is True,
        "Live quota collection is disabled.",
    )

    observation = collect_response_quota(response)

    if observation["status"] != "OBSERVED":
        return observation

    if store is None:
        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    metric = rm.ResourceMetric(
        provider=rm.Provider.OPENAQ,
        metric="openaq_quota",
        used=observation["used"],
        limit=observation["limit"],
        unit="requests",
        observed_at_utc=observation["observed_at_utc"],
        source=rm.EvidenceSource.PROVIDER_API,
        billing_period_start=None,
        billing_period_end=None,
        unavailable=False,
    )

    rm.validate_metric(metric)

    result = store.record(
        metric,
        authorized=True,
    )

    return {
        **observation,
        "evidence_persisted": True,
        "persistence_status": result["status"],
        "observation_id": result["observation_id"],
        "payload_sha256": result["payload_sha256"],
        "execution_authorized": False,
    }
