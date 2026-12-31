"""Provider-independent resource monitoring and safety decisions."""

from __future__ import annotations

import math

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import StrEnum

LIVE_RESOURCE_MONITORING_READY = False

MAX_METRIC_AGE_SECONDS = 3600
MAX_CLOCK_SKEW_SECONDS = 30

INFORMATION_THRESHOLD = 25
WARNING_THRESHOLD = 50
HIGH_THRESHOLD = 75
BLOCK_THRESHOLD = 80
CRITICAL_THRESHOLD = 90
EXHAUSTED_THRESHOLD = 100


class ResourceMonitoringError(RuntimeError):
    """Invalid or unavailable resource monitoring evidence."""


class Provider(StrEnum):
    OPENAQ = "openaq"
    SUPABASE = "supabase"
    DATABRICKS = "databricks"
    GITHUB_ACTIONS = "github_actions"
    TELEGRAM = "telegram"


class UsageStatus(StrEnum):
    NORMAL = "NORMAL"
    INFORMATION = "INFORMATION"
    WARNING = "WARNING"
    HIGH = "HIGH"
    BLOCKED = "BLOCKED"
    CRITICAL = "CRITICAL"
    EXHAUSTED = "EXHAUSTED"
    UNKNOWN = "UNKNOWN"
    UNAVAILABLE = "UNAVAILABLE"
    STALE = "STALE"


class EvidenceSource(StrEnum):
    PROVIDER_API = "PROVIDER_API"
    PROVIDER_DASHBOARD = "PROVIDER_DASHBOARD"
    LOCAL_LEDGER = "LOCAL_LEDGER"


PROVIDER_METRICS = {
    Provider.OPENAQ: ("openaq_quota",),
    Provider.SUPABASE: (
        "database_size",
        "storage_size",
        "egress",
        "cached_egress",
        "log_ingestion",
        "log_query",
        "monthly_active_users",
        "third_party_mau",
        "realtime_connections",
        "realtime_messages",
        "edge_function_invocations",
    ),
    Provider.DATABRICKS: (
        "databricks_compute",
        "databricks_storage",
        "databricks_jobs",
    ),
    Provider.GITHUB_ACTIONS: (
        "github_actions_compute",
        "github_actions_storage",
    ),
    Provider.TELEGRAM: ("telegram_usage",),
}


@dataclass(frozen=True, slots=True)
class ResourceMetric:
    provider: Provider
    metric: str
    used: int | float | None
    limit: int | float | None
    unit: str
    observed_at_utc: str | None
    source: EvidenceSource | None
    billing_period_start: str | None = None
    billing_period_end: str | None = None
    unavailable: bool = False


@dataclass(frozen=True, slots=True)
class ResourceDecision:
    provider: Provider
    metric: str
    status: UsageStatus
    percentage: float | None
    new_operations_allowed: bool
    reason: str
    source: EvidenceSource | None
    provider_billing_verified: bool = False
    automatic_resume_enabled: bool = False
    automatic_retry_enabled: bool = False


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def validate_number(value, *, positive=False):
    if type(value) not in (int, float):
        raise ResourceMonitoringError("Resource value must be numeric.")

    try:
        finite = math.isfinite(value)
    except (OverflowError, TypeError):
        finite = False

    if not finite:
        raise ResourceMonitoringError("Resource value must be finite.")

    if value < 0 or (positive and value == 0):
        raise ResourceMonitoringError("Invalid resource value.")

    return value


def parse_utc_timestamp(value):
    if type(value) is not str or not value:
        raise ResourceMonitoringError("Missing UTC timestamp.")

    try:
        timestamp = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ResourceMonitoringError("Invalid UTC timestamp.") from exc

    if timestamp.tzinfo is None or timestamp.utcoffset() != timezone.utc.utcoffset(
        None
    ):
        raise ResourceMonitoringError("Timestamp must use UTC.")

    return timestamp


def validate_metric(metric):
    if type(metric) is not ResourceMetric:
        raise ResourceMonitoringError("Invalid resource metric.")

    if type(metric.provider) is not Provider:
        raise ResourceMonitoringError("Unsupported provider.")

    if metric.metric not in PROVIDER_METRICS[metric.provider]:
        raise ResourceMonitoringError("Unsupported provider metric.")

    if type(metric.unit) is not str or not metric.unit.strip() or len(metric.unit) > 32:
        raise ResourceMonitoringError("Invalid resource unit.")

    if type(metric.unavailable) is not bool:
        raise ResourceMonitoringError("Invalid availability state.")

    if metric.source is not None and type(metric.source) is not EvidenceSource:
        raise ResourceMonitoringError("Invalid evidence source.")

    if metric.used is not None:
        validate_number(metric.used)

    if metric.limit is not None:
        validate_number(metric.limit, positive=True)

    if metric.observed_at_utc is not None:
        parse_utc_timestamp(metric.observed_at_utc)

    start = metric.billing_period_start
    end = metric.billing_period_end

    if (start is None) != (end is None):
        raise ResourceMonitoringError("Incomplete billing period.")

    if start is not None:
        start_at = parse_utc_timestamp(start)
        end_at = parse_utc_timestamp(end)

        if start_at >= end_at:
            raise ResourceMonitoringError("Invalid billing period.")

    return metric


def calculate_percentage(used, limit):
    validate_number(used)
    validate_number(limit, positive=True)

    try:
        percentage = (used / limit) * 100
    except (OverflowError, ZeroDivisionError) as exc:
        raise ResourceMonitoringError(
            "Resource percentage calculation failed."
        ) from exc

    if not math.isfinite(percentage):
        raise ResourceMonitoringError("Resource percentage must be finite.")

    return percentage


def classify_percentage(percentage):
    validate_number(percentage)

    if percentage >= EXHAUSTED_THRESHOLD:
        return UsageStatus.EXHAUSTED

    if percentage >= CRITICAL_THRESHOLD:
        return UsageStatus.CRITICAL

    if percentage >= BLOCK_THRESHOLD:
        return UsageStatus.BLOCKED

    if percentage >= HIGH_THRESHOLD:
        return UsageStatus.HIGH

    if percentage >= WARNING_THRESHOLD:
        return UsageStatus.WARNING

    if percentage >= INFORMATION_THRESHOLD:
        return UsageStatus.INFORMATION

    return UsageStatus.NORMAL


def blocked_decision(metric, status, reason):
    return ResourceDecision(
        provider=metric.provider,
        metric=metric.metric,
        status=status,
        percentage=None,
        new_operations_allowed=False,
        reason=reason,
        source=metric.source,
    )


def evaluate_metric(
    metric,
    *,
    now=None,
    max_age_seconds=MAX_METRIC_AGE_SECONDS,
):
    validate_metric(metric)

    if (
        type(max_age_seconds) is not int
        or not 1 <= max_age_seconds <= MAX_METRIC_AGE_SECONDS
    ):
        raise ResourceMonitoringError("Invalid resource freshness limit.")

    if now is None:
        now = utc_now()

    if (
        not isinstance(now, datetime)
        or now.tzinfo is None
        or now.utcoffset() != timezone.utc.utcoffset(None)
    ):
        raise ResourceMonitoringError("Evaluation time must use UTC.")

    if metric.unavailable:
        return blocked_decision(
            metric,
            UsageStatus.UNAVAILABLE,
            "Provider metric unavailable.",
        )

    if (
        metric.used is None
        or metric.limit is None
        or metric.observed_at_utc is None
        or metric.source is None
    ):
        return blocked_decision(
            metric,
            UsageStatus.UNKNOWN,
            "Resource evidence is incomplete.",
        )

    # OpenAQ quota evidence must have an explicit
    # rate-limit validity window.
    if metric.provider is Provider.OPENAQ:
        if metric.billing_period_start is None or metric.billing_period_end is None:
            return blocked_decision(
                metric,
                UsageStatus.UNKNOWN,
                "OpenAQ rate-limit validity window is missing.",
            )

    # Supabase resource evidence must belong to
    # an explicitly established billing period.
    if metric.provider is Provider.SUPABASE:

        if metric.billing_period_start is None or metric.billing_period_end is None:

            return blocked_decision(
                metric,
                UsageStatus.UNKNOWN,
                "Supabase billing period is missing.",
            )

    # Billing amounts without a current allowance and explicit period
    # are informational, not quota protection.
    if metric.provider is Provider.GITHUB_ACTIONS:
        if (
            metric.source is not EvidenceSource.PROVIDER_DASHBOARD
            or metric.billing_period_start is None
            or metric.billing_period_end is None
        ):
            return blocked_decision(
                metric,
                UsageStatus.UNKNOWN,
                "GitHub allowance or billing period is unverified.",
            )

    observed = parse_utc_timestamp(metric.observed_at_utc)

    age_seconds = (now - observed).total_seconds()

    if age_seconds < -MAX_CLOCK_SKEW_SECONDS:
        raise ResourceMonitoringError("Resource observation is in the future.")

    if age_seconds > max_age_seconds:
        return blocked_decision(
            metric,
            UsageStatus.STALE,
            "Resource evidence has expired.",
        )

    if metric.billing_period_start is not None:
        start = parse_utc_timestamp(metric.billing_period_start)
        end = parse_utc_timestamp(metric.billing_period_end)

        if not (start <= observed < end and start <= now < end):
            return blocked_decision(
                metric,
                UsageStatus.STALE,
                "Resource billing period is not current.",
            )

    percentage = calculate_percentage(
        metric.used,
        metric.limit,
    )

    status = classify_percentage(percentage)

    if metric.source is EvidenceSource.LOCAL_LEDGER:
        return ResourceDecision(
            provider=metric.provider,
            metric=metric.metric,
            status=status,
            percentage=percentage,
            new_operations_allowed=False,
            reason=("Local usage is not verified " "provider resource usage."),
            source=metric.source,
        )

    allowed = percentage < BLOCK_THRESHOLD

    return ResourceDecision(
        provider=metric.provider,
        metric=metric.metric,
        status=status,
        percentage=percentage,
        new_operations_allowed=allowed,
        reason=(
            "Resource threshold permits further evaluation."
            if allowed
            else "Resource protection threshold reached."
        ),
        source=metric.source,
    )


def evaluate_provider(provider, metrics, *, now=None):
    if type(provider) is not Provider:
        raise ResourceMonitoringError("Unsupported provider.")

    if type(metrics) not in (list, tuple):
        raise ResourceMonitoringError("Invalid metric collection.")

    if now is None:
        now = utc_now()

    expected = set(PROVIDER_METRICS[provider])
    received = set()
    decisions = []

    for metric in metrics:
        validate_metric(metric)

        if metric.provider is not provider:
            raise ResourceMonitoringError("Provider evidence mismatch.")

        if metric.metric in received:
            raise ResourceMonitoringError("Duplicate resource metric.")

        received.add(metric.metric)

        decisions.append(evaluate_metric(metric, now=now))

    missing = expected - received

    return {
        "provider": provider.value,
        "expected_metrics": len(expected),
        "received_metrics": len(received),
        "missing_metrics": sorted(missing),
        "decisions": tuple(decisions),
        "resource_thresholds_satisfied": (
            not missing
            and bool(decisions)
            and all(decision.new_operations_allowed for decision in decisions)
        ),
        "execution_authorized": False,
        "provider_billing_verified": False,
        "automatic_resume_enabled": False,
        "automatic_retry_enabled": False,
        "live_monitoring_ready": (LIVE_RESOURCE_MONITORING_READY),
    }
