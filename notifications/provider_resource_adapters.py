"""Provider resource evidence adapters."""

from __future__ import annotations

from datetime import timezone

from notifications import resource_monitor as rm
from notifications import resource_collector as rc
from notifications.resource_evidence_store import (
    ResourceEvidenceStore,
)

LIVE_PROVIDER_COLLECTION_READY = False


class ProviderResourceError(RuntimeError):
    """Invalid or unavailable provider resource evidence."""


def require(condition, message):
    if not condition:
        raise ProviderResourceError(message)


def validate_identity(provider, metric_name):
    require(
        type(provider) is rm.Provider,
        "Unsupported resource provider.",
    )

    require(
        type(metric_name) is str and metric_name in rm.PROVIDER_METRICS[provider],
        "Unsupported provider metric.",
    )


def build_dashboard_observation(
    *,
    provider,
    metric_name,
    used,
    limit,
    observed_at_utc,
    billing_period_start=None,
    billing_period_end=None,
):
    """Build an explicitly sourced dashboard observation."""

    validate_identity(provider, metric_name)

    rm.validate_number(used)

    rm.validate_number(limit, positive=True)

    observed = rm.parse_utc_timestamp(observed_at_utc)

    require(
        observed <= rm.utc_now(),
        "Dashboard observation is in the future.",
    )

    require(
        billing_period_start is not None and billing_period_end is not None,
        "Explicit billing period required.",
    )

    period_start = rm.parse_utc_timestamp(billing_period_start)

    period_end = rm.parse_utc_timestamp(billing_period_end)

    require(
        period_start <= observed < period_end,
        "Observation outside billing period.",
    )

    metric = rm.ResourceMetric(
        provider=provider,
        metric=metric_name,
        used=used,
        limit=limit,
        unit=rc.METRIC_UNITS[metric_name],
        observed_at_utc=observed.isoformat(),
        source=rm.EvidenceSource.PROVIDER_DASHBOARD,
        billing_period_start=period_start.isoformat(),
        billing_period_end=period_end.isoformat(),
        unavailable=False,
    )

    rm.validate_metric(metric)

    return metric


def record_dashboard_observation(
    *,
    provider,
    metric_name,
    used,
    limit,
    observed_at_utc,
    billing_period_start=None,
    billing_period_end=None,
    authorized=False,
    store=None,
):
    """Persist manually supplied dashboard evidence."""

    require(
        authorized is True,
        "Explicit dashboard recording approval required.",
    )

    if store is None:
        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    metric = build_dashboard_observation(
        provider=provider,
        metric_name=metric_name,
        used=used,
        limit=limit,
        observed_at_utc=observed_at_utc,
        billing_period_start=billing_period_start,
        billing_period_end=billing_period_end,
    )

    result = store.record(
        metric,
        authorized=True,
    )

    return {
        "status": result["status"],
        "provider": provider.value,
        "metric": metric_name,
        "observation_id": result["observation_id"],
        "payload_sha256": result["payload_sha256"],
        "source": metric.source.value,
        "provider_authenticated": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_resume_enabled": False,
        "automatic_retry_enabled": False,
    }


def read_stored_observation(
    provider,
    metric_name,
    *,
    store=None,
):
    """Retrieve stored evidence without contacting a provider."""

    validate_identity(provider, metric_name)

    if store is None:
        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    observation = store.latest(
        provider,
        metric_name,
    )

    if observation is None:
        return rc.unavailable_metric(
            provider,
            metric_name,
        )

    metric = observation["metric"]

    rc.validate_collected_metric(
        metric,
        provider=provider,
        metric_name=metric_name,
    )

    return metric


def build_stored_collectors(*, store=None):
    """Create read-only adapters for every supported metric."""

    if store is None:
        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    collectors = {}

    def make_collector(provider, metric_name):

        def collect():
            return read_stored_observation(
                provider,
                metric_name,
                store=store,
            )

        return collect

    for provider, metrics in rm.PROVIDER_METRICS.items():

        for metric_name in metrics:

            collectors[(provider, metric_name)] = make_collector(
                provider,
                metric_name,
            )

    return collectors


def collect_stored_provider_resources(
    *,
    store=None,
    now=None,
):
    """Evaluate all stored provider observations."""

    if now is None:
        now = rm.utc_now()

    require(
        now.tzinfo is not None and now.utcoffset() == timezone.utc.utcoffset(now),
        "UTC evaluation timestamp required.",
    )

    collectors = build_stored_collectors(
        store=store,
    )

    result = rc.collect_all_resources(
        collectors=collectors,
        now=now,
    )

    return {
        **result,
        "collection_mode": "STORED_EVIDENCE",
        "live_collection_ready": (LIVE_PROVIDER_COLLECTION_READY),
        "provider_authenticated": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_resume_enabled": False,
        "automatic_retry_enabled": False,
    }


def provider_adapter_inventory():
    """Describe provider collection capabilities."""

    return {
        "schema_version": 1,
        "live_collection_ready": (LIVE_PROVIDER_COLLECTION_READY),
        "provider_count": len(rm.PROVIDER_METRICS),
        "metric_count": sum(len(metrics) for metrics in rm.PROVIDER_METRICS.values()),
        "providers": {
            provider.value: {
                "metrics": tuple(metrics),
                "stored_evidence_supported": True,
                "manual_dashboard_supported": True,
                "automatic_api_collection_ready": False,
                "provider_billing_verified": False,
            }
            for provider, metrics in rm.PROVIDER_METRICS.items()
        },
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# GITHUB ACTIONS BILLING EVIDENCE ADAPTER
# ==================================================

GITHUB_RESOURCE_METRICS = (
    "github_actions_compute",
    "github_actions_storage",
)

GITHUB_BILLING_MAX_AGE_SECONDS = 3600


def build_unknown_github_billing_summary(
    *,
    year,
    month,
):

    return {
        "schema_version": 1,
        "provider": "github_actions",
        "status": "UNAVAILABLE",
        "billing_year": year,
        "billing_month": month,
        "evidence_id": None,
        "payload_sha256": None,
        "collected_at_utc": None,
        "recorded_at_utc": None,
        "age_seconds": None,
        "execution_minutes": None,
        "gross_usage_usd": None,
        "discounts_usd": None,
        "net_usage_usd": None,
        "actions_usage_item_count": None,
        "sku_breakdown": None,
        "included_compute_used_usd": None,
        "included_compute_limit_usd": None,
        "current_storage_used_gb": None,
        "storage_limit_gb": None,
        "reference_compute_allowance_usd": None,
        "reference_storage_allowance_gb": None,
        "evidence_persisted": False,
        "evidence_fresh": False,
        "response_completeness_verified": False,
        "provider_freshness_verified": False,
        "quota_verified": False,
        "billing_period_verified": False,
        "provider_billing_verified": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# READ PERSISTENT BILLING EVIDENCE
# ==================================================


def read_github_billing_summary(
    *,
    year=None,
    month=None,
    store=None,
    now=None,
):

    from notifications import (
        github_actions_usage_collector as gc,
    )

    from notifications import (
        github_actions_usage_evidence as ge,
    )

    if now is None:

        now = rm.utc_now()

    require(
        now.tzinfo is not None and now.utcoffset() == timezone.utc.utcoffset(now),
        "UTC evaluation timestamp required.",
    )

    require(
        now <= rm.utc_now(),
        "Future GitHub evaluation timestamp.",
    )

    require(
        type(GITHUB_BILLING_MAX_AGE_SECONDS) is int
        and 1 <= GITHUB_BILLING_MAX_AGE_SECONDS <= 3600,
        "Invalid GitHub evidence freshness limit.",
    )

    require(
        (year is None) == (month is None),
        "Both billing year and month are required.",
    )

    if year is None:

        year = now.year

        month = now.month

    gc.validate_billing_period(
        year,
        month,
    )

    summary = build_unknown_github_billing_summary(
        year=year,
        month=month,
    )

    if store is None:

        store = ge.GitHubUsageEvidenceStore()

    require(
        type(store) is ge.GitHubUsageEvidenceStore,
        "Invalid GitHub billing evidence store.",
    )

    try:

        evidence = store.latest(
            year=year,
            month=month,
        )

        if evidence is None:

            return summary

        require(
            type(evidence) is dict
            and evidence.get("provider") == "github_actions"
            and evidence.get("status") == "STORED_UNVERIFIED"
            and evidence.get("evidence_persisted") is True
            and evidence.get("execution_authorized") is False
            and evidence.get("new_operations_allowed") is False,
            "Invalid stored GitHub billing evidence.",
        )

        result = evidence["collection_result"]

        ge.validate_collection_result(result)

        require(
            result["billing_year"] == year and result["billing_month"] == month,
            "GitHub billing evidence period mismatch.",
        )

        collected_at = ge.parse_timestamp(result["collected_at_utc"])

        recorded_at = ge.parse_timestamp(evidence["recorded_at_utc"])

        require(
            collected_at <= recorded_at <= now,
            "Invalid GitHub billing evidence chronology.",
        )

        age = (now - collected_at).total_seconds()

        require(
            age >= 0,
            "Invalid GitHub billing evidence age.",
        )

        _, checksum = ge.canonical_payload(result)

        require(
            checksum == evidence["payload_sha256"],
            "GitHub billing evidence checksum mismatch.",
        )

        current_period = year == now.year and month == now.month

        fresh = current_period and age <= GITHUB_BILLING_MAX_AGE_SECONDS

        if not current_period:

            status = "HISTORICAL_UNVERIFIED"

        elif not fresh:

            status = "STALE_UNVERIFIED"

        else:

            status = "AVAILABLE_UNVERIFIED"

        return {
            **summary,
            "status": status,
            "evidence_id": evidence["evidence_id"],
            "payload_sha256": checksum,
            "collected_at_utc": (collected_at.isoformat()),
            "recorded_at_utc": (recorded_at.isoformat()),
            "age_seconds": age,
            "execution_minutes": (result["execution_minutes"]),
            "gross_usage_usd": (result["gross_usage_usd"]),
            "discounts_usd": (result["discounts_usd"]),
            "net_usage_usd": (result["net_usage_usd"]),
            "actions_usage_item_count": (result["actions_usage_item_count"]),
            "sku_breakdown": (result["sku_breakdown"]),
            "reference_compute_allowance_usd": (
                result["reference_compute_allowance_usd"]
            ),
            "reference_storage_allowance_gb": (
                result["reference_storage_allowance_gb"]
            ),
            "evidence_persisted": True,
            "evidence_fresh": fresh,
        }

    except Exception:

        return {
            **summary,
            "status": "EVIDENCE_UNAVAILABLE_OR_INVALID",
        }


# ==================================================
# UNKNOWN GITHUB RESOURCE OBSERVATION
# ==================================================


def build_unknown_github_resource_metric(
    metric_name,
):

    require(
        metric_name in GITHUB_RESOURCE_METRICS,
        "Unsupported GitHub resource metric.",
    )

    provider = rm.Provider.GITHUB_ACTIONS

    validate_identity(
        provider,
        metric_name,
    )

    metric = rm.ResourceMetric(
        provider=provider,
        metric=metric_name,
        used=None,
        limit=None,
        unit=rc.METRIC_UNITS[metric_name],
        observed_at_utc=None,
        source=None,
        billing_period_start=None,
        billing_period_end=None,
        unavailable=False,
    )

    rc.validate_collected_metric(
        metric,
        provider=provider,
        metric_name=metric_name,
    )

    return metric


# ==================================================
# READ GITHUB RESOURCE OBSERVATION
# ==================================================


def read_github_resource_observation(
    metric_name,
    *,
    store=None,
):

    require(
        metric_name in GITHUB_RESOURCE_METRICS,
        "Unsupported GitHub resource metric.",
    )

    provider = rm.Provider.GITHUB_ACTIONS

    if store is None:

        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    try:

        observation = store.latest(
            provider,
            metric_name,
        )

        if observation is None:

            return build_unknown_github_resource_metric(metric_name)

        metric = observation["metric"]

        rc.validate_collected_metric(
            metric,
            provider=provider,
            metric_name=metric_name,
        )

        # Billing accounting is not equivalent to
        # included compute or current storage usage.
        # Accept only explicitly sourced dashboard
        # observations until API quota mapping is verified.

        if (
            metric.source is not rm.EvidenceSource.PROVIDER_DASHBOARD
            or metric.used is None
            or metric.limit is None
            or metric.observed_at_utc is None
            or metric.billing_period_start is None
            or metric.billing_period_end is None
        ):

            return build_unknown_github_resource_metric(metric_name)

        # Preserve valid dashboard observations.
        # The resource monitor evaluates freshness,
        # billing period and usage thresholds.

        return metric

    except Exception:

        return rc.unavailable_metric(
            provider,
            metric_name,
        )


# ==================================================
# COMBINED STORED RESOURCE COLLECTORS
# ==================================================


def build_billing_aware_stored_collectors(
    *,
    store=None,
):

    if store is None:

        store = ResourceEvidenceStore()

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    collectors = build_stored_collectors(
        store=store,
    )

    def make_github_collector(metric_name):

        def collect():

            return read_github_resource_observation(
                metric_name,
                store=store,
            )

        return collect

    for metric_name in GITHUB_RESOURCE_METRICS:

        collectors[
            (
                rm.Provider.GITHUB_ACTIONS,
                metric_name,
            )
        ] = make_github_collector(metric_name)

    rc.validate_collectors(collectors)

    return collectors


# ==================================================
# BILLING-AWARE RESOURCE COLLECTION
# ==================================================


def collect_billing_aware_provider_resources(
    *,
    store=None,
    github_store=None,
    now=None,
):

    if now is None:

        now = rm.utc_now()

    require(
        now.tzinfo is not None and now.utcoffset() == timezone.utc.utcoffset(now),
        "UTC evaluation timestamp required.",
    )

    collectors = build_billing_aware_stored_collectors(
        store=store,
    )

    resources = rc.collect_all_resources(
        collectors=collectors,
        now=now,
    )

    github_billing = read_github_billing_summary(
        store=github_store,
        now=now,
    )

    return {
        **resources,
        "collection_mode": ("STORED_EVIDENCE_WITH_BILLING"),
        "github_billing": github_billing,
        "live_collection_ready": (LIVE_PROVIDER_COLLECTION_READY),
        "provider_authenticated": False,
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_resume_enabled": False,
        "automatic_retry_enabled": False,
    }


# ==================================================
# GITHUB ADAPTER INVENTORY
# ==================================================


def github_billing_adapter_inventory():

    return {
        "schema_version": 1,
        "provider": "github_actions",
        "stored_billing_adapter_implemented": True,
        "billing_accounting_separated_from_quota": True,
        "billing_evidence_freshness_implemented": True,
        "dashboard_observation_preserved": True,
        "unknown_quota_handling_implemented": True,
        "resource_collector_adapter_implemented": True,
        "resource_monitoring_cycle_integrated": False,
        "daily_report_integrated": False,
        "allowance_mapping_verified": False,
        "storage_mapping_verified": False,
        "offline_verification_completed": False,
        "cloud_requests_performed": 0,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# Supabase Management API quantities are evidence, not an allowance estimate.
def read_supabase_usage_summary(*, store=None, now=None):
    """Read the latest archived collection without promoting it to provider quota."""
    from notifications import supabase_usage_evidence as ue
    from notifications import supabase_usage_collector as uc

    current = rm.utc_now() if now is None else now
    fallback = {
        "schema_version": 1,
        "provider": "supabase",
        "status": "UNAVAILABLE",
        "recorded_at_utc": None,
        "window_start_at": None,
        "window_end_at": None,
        "observations": {},
        "quota_verified": False,
        "provider_freshness_verified": False,
        "billing_period_verified": False,
        "provider_billing_verified": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
    }
    try:
        if store is None:
            store = ue.SupabaseUsageEvidenceStore()
        require(
            type(store) is ue.SupabaseUsageEvidenceStore,
            "Invalid Supabase evidence store.",
        )
        row = store.latest()
        if row is None:
            return fallback
        require(
            row["evidence_persisted"] is True
            and row["provider_billing_verified"] is False
            and row["new_operations_allowed"] is False
            and row["execution_authorized"] is False,
            "Unsafe archive metadata.",
        )
        result = ue.validate_collection_result(row["collection_result"])
        require(
            row["payload_sha256"] == ue.payload_checksum(ue.canonical_payload(result)),
            "Supabase archive checksum mismatch.",
        )
        start, end = uc.validate_usage_window(
            result["window_start_at"], result["window_end_at"]
        )
        recorded = rm.parse_utc_timestamp(row["recorded_at_utc"])
        require(start < end <= recorded <= current, "Invalid archive chronology.")
        observations = {}
        for name, obs in result["resource_observations"].items():
            require(
                obs.get("window_start_at") == start.isoformat()
                and obs.get("window_end_at") == end.isoformat()
                and obs.get("unit") == rc.METRIC_UNITS[name],
                "Archive observation window or unit mismatch.",
            )
            used = obs.get("used")
            if used is not None:
                require(
                    obs.get("status") == "QUANTITY_EXTRACTED",
                    "Invalid archived quantity status.",
                )
                rm.validate_number(used)
            observations[name] = {
                "status": obs["status"],
                "used": used,
                "limit": None,
                "unit": obs["unit"],
            }
        age = (current - recorded).total_seconds()
        complete = result["status"] == "COLLECTED_UNVERIFIED"
        status = (
            "STALE_UNVERIFIED"
            if age > rm.MAX_METRIC_AGE_SECONDS
            or start.year != current.year
            or start.month != current.month
            else (
                "AVAILABLE_UNVERIFIED"
                if complete
                else (
                    "FAILED_UNVERIFIED"
                    if result["status"] == "FAILED"
                    else "PARTIAL_UNVERIFIED"
                )
            )
        )
        return {
            **fallback,
            "status": status,
            "recorded_at_utc": recorded.isoformat(),
            "window_start_at": start.isoformat(),
            "window_end_at": end.isoformat(),
            "observations": observations,
            "evidence_id": row["evidence_id"],
            "payload_sha256": row["payload_sha256"],
        }
    except Exception:
        return {**fallback, "status": "EVIDENCE_UNAVAILABLE_OR_INVALID"}
