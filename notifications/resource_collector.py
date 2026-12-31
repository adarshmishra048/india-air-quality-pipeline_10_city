"""Offline resource evidence collection for pipeline monitoring."""

from __future__ import annotations

from collections.abc import Mapping

from notifications import resource_monitor as rm

LIVE_COLLECTION_READY = False

METRIC_UNITS = {
    "openaq_quota": "requests",
    "database_size": "GB",
    "storage_size": "GB",
    "egress": "GB",
    "cached_egress": "GB",
    "log_ingestion": "GB",
    "log_query": "GB",
    "monthly_active_users": "users",
    "third_party_mau": "users",
    "realtime_connections": "connections",
    "realtime_messages": "messages",
    "edge_function_invocations": "invocations",
    "databricks_compute": "DBU",
    "databricks_storage": "GB",
    "databricks_jobs": "runs",
    "github_actions_compute": "USD",
    "github_actions_storage": "GB",
    "telegram_usage": "requests",
}


class ResourceCollectionError(RuntimeError):
    """Invalid resource collection configuration or evidence."""


def unavailable_metric(provider, metric_name):
    """Represent unavailable evidence without inventing usage."""

    if type(provider) is not rm.Provider:
        raise ResourceCollectionError("Unsupported provider.")

    if metric_name not in rm.PROVIDER_METRICS[provider]:
        raise ResourceCollectionError("Unsupported metric.")

    return rm.ResourceMetric(
        provider=provider,
        metric=metric_name,
        used=None,
        limit=None,
        unit=METRIC_UNITS[metric_name],
        observed_at_utc=None,
        source=None,
        unavailable=True,
    )


def validate_collected_metric(
    metric,
    *,
    provider,
    metric_name,
):
    """Validate evidence identity and expected units."""

    rm.validate_metric(metric)

    if metric.provider is not provider:
        raise ResourceCollectionError("Collected provider mismatch.")

    if metric.metric != metric_name:
        raise ResourceCollectionError("Collected metric mismatch.")

    if metric.unit != METRIC_UNITS[metric_name]:
        raise ResourceCollectionError("Collected metric unit mismatch.")

    return metric


def validate_collectors(collectors):
    """Validate the supplied offline collector mapping."""

    if not isinstance(collectors, Mapping):
        raise ResourceCollectionError("Invalid collector mapping.")

    for key, collector in collectors.items():
        if type(key) is not tuple or len(key) != 2:
            raise ResourceCollectionError("Invalid collector identity.")

        provider, metric_name = key

        if type(provider) is not rm.Provider:
            raise ResourceCollectionError("Unsupported collector provider.")

        if metric_name not in rm.PROVIDER_METRICS[provider]:
            raise ResourceCollectionError("Unsupported collector metric.")

        if not callable(collector):
            raise ResourceCollectionError("Collector must be callable.")


def collect_provider(
    provider,
    *,
    collectors=None,
    now=None,
):
    """Collect and evaluate one provider's resource evidence."""

    if type(provider) is not rm.Provider:
        raise ResourceCollectionError("Unsupported provider.")

    if collectors is None:
        collectors = {}

    validate_collectors(collectors)

    if now is None:
        now = rm.utc_now()

    metrics = []
    collection_errors = []

    for metric_name in rm.PROVIDER_METRICS[provider]:
        collector = collectors.get((provider, metric_name))

        if collector is None:
            metrics.append(
                unavailable_metric(
                    provider,
                    metric_name,
                )
            )
            continue

        try:
            metric = collector()

            validate_collected_metric(
                metric,
                provider=provider,
                metric_name=metric_name,
            )

            rm.evaluate_metric(metric, now=now)

        except Exception:
            collection_errors.append(
                {
                    "metric": metric_name,
                    "reason": "COLLECTION_FAILED",
                }
            )

            metric = unavailable_metric(
                provider,
                metric_name,
            )

        metrics.append(metric)

    evaluation = rm.evaluate_provider(
        provider,
        metrics,
        now=now,
    )

    unavailable_count = sum(metric.unavailable for metric in metrics)

    return {
        "provider": provider.value,
        "observed_at_utc": now.isoformat(),
        "metrics": tuple(metrics),
        "evaluation": evaluation,
        "unavailable_count": unavailable_count,
        "collection_errors": tuple(collection_errors),
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "provider_billing_verified": False,
        "live_collection_ready": LIVE_COLLECTION_READY,
    }


def collect_all_resources(
    *,
    collectors=None,
    now=None,
):
    """Build a complete resource monitoring snapshot."""

    if collectors is None:
        collectors = {}

    validate_collectors(collectors)

    if now is None:
        now = rm.utc_now()

    providers = {}

    for provider in rm.Provider:
        providers[provider.value] = collect_provider(
            provider,
            collectors=collectors,
            now=now,
        )

    expected_metrics = sum(len(names) for names in rm.PROVIDER_METRICS.values())

    unavailable_metrics = sum(
        report["unavailable_count"] for report in providers.values()
    )

    collection_errors = sum(
        len(report["collection_errors"]) for report in providers.values()
    )

    thresholds_satisfied = all(
        report["evaluation"]["resource_thresholds_satisfied"]
        for report in providers.values()
    )

    return {
        "schema_version": 1,
        "collected_at_utc": now.isoformat(),
        "provider_count": len(providers),
        "expected_metric_count": expected_metrics,
        "unavailable_metric_count": unavailable_metrics,
        "collection_error_count": collection_errors,
        "providers": providers,
        "resource_thresholds_satisfied": (thresholds_satisfied),
        "execution_authorized": False,
        "provider_billing_verified": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_cancellation_enabled": False,
        "live_collection_ready": LIVE_COLLECTION_READY,
    }


# ==================================================
# LOCAL RESOURCE BUDGET COLLECTION
# ==================================================


def normalize_telegram_budget(snapshot, observed_at_utc):
    """Normalize locally reserved Telegram API requests."""

    from notifications import daily_report_evidence as evidence

    if type(snapshot) is not dict:
        raise ResourceCollectionError("Invalid Telegram budget snapshot.")

    observed = rm.parse_utc_timestamp(observed_at_utc)

    if snapshot.get("utc_day") != observed.date().isoformat():
        raise ResourceCollectionError("Telegram daily period mismatch.")

    if snapshot.get("utc_month") != observed.strftime("%Y-%m"):
        raise ResourceCollectionError("Telegram monthly period mismatch.")

    daily = evidence.make_usage(
        snapshot.get("daily_reserved"),
        snapshot.get("daily_limit"),
        "requests",
        observed_at_utc,
    )

    monthly = evidence.make_usage(
        snapshot.get("monthly_reserved"),
        snapshot.get("monthly_limit"),
        "requests",
        observed_at_utc,
    )

    if daily["used"] > monthly["used"]:
        raise ResourceCollectionError("Telegram cumulative usage mismatch.")

    for period, usage in (
        ("daily", daily),
        ("monthly", monthly),
    ):

        remaining = snapshot.get(f"{period}_remaining")

        if type(remaining) is not int or remaining != usage["limit"] - usage["used"]:
            raise ResourceCollectionError("Telegram remaining budget mismatch.")

    return (
        {"telegram_requests": daily},
        {"telegram_requests": monthly},
    )


# ==================================================
# GITHUB ACTIONS REQUEST BUDGET NORMALIZATION
# ==================================================


def normalize_github_budget(snapshot, observed_at_utc):
    """Normalize locally reserved GitHub billing API requests."""

    from notifications import daily_report_evidence as evidence

    from notifications import github_actions_usage_budget as gb

    if type(snapshot) is not dict:

        raise ResourceCollectionError("Invalid GitHub budget snapshot.")

    if (
        type(snapshot.get("schema_version")) is not int
        or snapshot["schema_version"] != gb.SCHEMA_VERSION
        or snapshot.get("provider") != "github_actions"
    ):

        raise ResourceCollectionError("Invalid GitHub budget identity.")

    observed = rm.parse_utc_timestamp(observed_at_utc)

    snapshot_observed = gb.parse_timestamp(snapshot.get("observed_at_utc"))

    if snapshot_observed > observed:

        raise ResourceCollectionError("Future GitHub budget snapshot.")

    if (observed - snapshot_observed).total_seconds() > 60:

        raise ResourceCollectionError("Stale GitHub budget snapshot.")

    expected_day = observed.date().isoformat()

    expected_month = observed.strftime("%Y-%m")

    if (
        snapshot.get("utc_day") != expected_day
        or snapshot_observed.date().isoformat() != expected_day
    ):

        raise ResourceCollectionError("GitHub daily period mismatch.")

    if (
        snapshot.get("utc_month") != expected_month
        or snapshot_observed.strftime("%Y-%m") != expected_month
    ):

        raise ResourceCollectionError("GitHub monthly period mismatch.")

    # ==================================================
    # VALIDATE SAFETY FLAGS
    # ==================================================

    for field in (
        "provider_quota_verified",
        "provider_billing_verified",
        "execution_authorized",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "automatic_refund_enabled",
    ):

        if snapshot.get(field) is not False:

            raise ResourceCollectionError("Unsafe GitHub budget snapshot flag.")

    # ==================================================
    # VALIDATE CONFIGURED LIMITS
    # ==================================================

    for field, expected in (
        (
            "daily_limit",
            gb.DAILY_REQUEST_LIMIT,
        ),
        (
            "monthly_limit",
            gb.MONTHLY_REQUEST_LIMIT,
        ),
        (
            "minimum_request_interval_seconds",
            gb.MIN_REQUEST_INTERVAL_SECONDS,
        ),
    ):

        value = snapshot.get(field)

        if type(value) is not int or value != expected or value <= 0:

            raise ResourceCollectionError("GitHub configured budget limit mismatch.")

    # ==================================================
    # VALIDATE REQUEST COUNTERS
    # ==================================================

    daily_used = snapshot.get("daily_used")

    monthly_used = snapshot.get("monthly_used")

    daily_limit = snapshot["daily_limit"]

    monthly_limit = snapshot["monthly_limit"]

    if (
        type(daily_used) is not int
        or type(monthly_used) is not int
        or not 0 <= daily_used <= daily_limit
        or not daily_used <= monthly_used <= monthly_limit
    ):

        raise ResourceCollectionError("Invalid GitHub request counters.")

    for period, used, limit in (
        (
            "daily",
            daily_used,
            daily_limit,
        ),
        (
            "monthly",
            monthly_used,
            monthly_limit,
        ),
    ):

        remaining = snapshot.get(f"{period}_remaining")

        if type(remaining) is not int or remaining != limit - used:

            raise ResourceCollectionError("GitHub remaining budget mismatch.")

    # ==================================================
    # NORMALIZE BUDGET EVIDENCE
    # ==================================================

    daily = evidence.make_usage(
        daily_used,
        daily_limit,
        "requests",
        snapshot_observed.isoformat(),
    )

    monthly = evidence.make_usage(
        monthly_used,
        monthly_limit,
        "requests",
        snapshot_observed.isoformat(),
    )

    return (
        {"github_actions_requests": daily},
        {"github_actions_requests": monthly},
    )


# ==================================================
# LOCAL REQUEST BUDGET COLLECTION
# ==================================================


def normalize_supabase_management_budget(snapshot, observed_at_utc):
    """Normalize Management API reservations separately from ingestion."""
    from notifications import daily_report_evidence as evidence
    from notifications import supabase_usage_budget as ub

    if (
        type(snapshot) is not dict
        or type(snapshot.get("schema_version")) is not int
        or snapshot["schema_version"] != ub.SCHEMA_VERSION
        or snapshot.get("provider") != "supabase"
        or snapshot.get("budget_scope") != "management_usage_api"
    ):
        raise ResourceCollectionError("Invalid Supabase Management budget identity.")

    observed = rm.parse_utc_timestamp(observed_at_utc)
    captured = rm.parse_utc_timestamp(snapshot.get("observed_at_utc"))
    if (
        not 0 <= (observed - captured).total_seconds() <= 60
        or captured.date() != observed.date()
        or snapshot.get("utc_day") != observed.date().isoformat()
        or snapshot.get("utc_month") != observed.strftime("%Y-%m")
    ):
        raise ResourceCollectionError("Invalid Management budget period.")

    for field in (
        "automatic_retry_enabled", "automatic_refund_enabled",
        "provider_billing_verified", "execution_authorized",
    ):
        if snapshot.get(field) is not False:
            raise ResourceCollectionError("Unsafe Management budget flag.")

    def normalize(entry, daily_limit, monthly_limit):
        if type(entry) is not dict:
            raise ResourceCollectionError("Invalid Management budget entry.")
        counts = []
        for period, limit in (("daily", daily_limit), ("monthly", monthly_limit)):
            used = entry.get(f"{period}_reserved")
            configured = entry.get(f"{period}_limit")
            remaining = entry.get(f"{period}_remaining")
            if (
                type(limit) is not int or limit <= 0
                or type(configured) is not int or configured != limit
                or type(used) is not int or not 0 <= used <= limit
                or type(remaining) is not int or remaining != limit - used
            ):
                raise ResourceCollectionError("Invalid Management budget counters.")
            counts.append(used)
        if counts[0] > counts[1]:
            raise ResourceCollectionError("Management cumulative usage mismatch.")
        return (
            evidence.make_usage(counts[0], daily_limit, "requests", captured.isoformat()),
            evidence.make_usage(counts[1], monthly_limit, "requests", captured.isoformat()),
        )

    categories = snapshot.get("categories")
    mapping = {
        ub.UsageRequestCategory.CATALOG: "supabase_catalog_requests",
        ub.UsageRequestCategory.USAGE: "supabase_usage_requests",
    }
    if type(categories) is not dict or set(categories) != {c.value for c in mapping}:
        raise ResourceCollectionError("Unexpected Management budget categories.")

    daily, monthly = {}, {}
    for category, key in mapping.items():
        entry = categories[category.value]
        daily[key], monthly[key] = normalize(
            entry, ub.DAILY_LIMITS[category], ub.MONTHLY_LIMITS[category],
        )
        effective = entry.get("effective_remaining")
        if type(effective) is not int or effective != min(
            entry["daily_remaining"], entry["monthly_remaining"],
        ):
            raise ResourceCollectionError("Management effective remaining mismatch.")

    total_daily, total_monthly = normalize(
        snapshot, ub.DAILY_REQUEST_LIMIT, ub.MONTHLY_REQUEST_LIMIT,
    )
    for total, entries in ((total_daily, daily), (total_monthly, monthly)):
        for field in ("used", "limit"):
            if total[field] != sum(entry[field] for entry in entries.values()):
                raise ResourceCollectionError("Management aggregate budget mismatch.")

    daily["supabase_management_requests"] = total_daily
    monthly["supabase_management_requests"] = total_monthly
    return daily, monthly


def collect_local_budget_resources():
    """Read existing local ledgers without reserving requests."""

    from notifications import daily_report_evidence as evidence

    from notifications.daily_report_collector import (
        PROJECT_ROOT,
        DATABRICKS_CATEGORY_INDICES,
        resolve_artifact_path,
    )

    from openaq_request_ledger import (
        OpenAQRequestLedger,
        DEFAULT_LEDGER_PATH,
    )

    from supabase_integration.daily_ingestion_ledger import (
        DailyIngestionLedger,
        DEFAULT_PATH as SUPABASE_PATH,
    )

    from databricks_integration.job_ledger import (
        DatabricksJobLedger,
        DEFAULT_PATH as DATABRICKS_PATH,
    )

    from notifications.telegram_budget import (
        TelegramRequestLedger,
        DEFAULT_PATH as TELEGRAM_PATH,
    )

    from notifications.github_actions_usage_budget import (
        GitHubUsageRequestLedger,
        DEFAULT_PATH as GITHUB_PATH,
    )

    from notifications.supabase_usage_budget import (
        SupabaseUsageRequestLedger,
        DEFAULT_PATH as SUPABASE_MANAGEMENT_PATH,
    )

    started = rm.utc_now()

    sources = (
        (
            "openaq",
            DEFAULT_LEDGER_PATH,
            lambda path: OpenAQRequestLedger(
                path=path,
                authorized=False,
            ),
            evidence.normalize_openaq_budget,
            ("openaq_requests",),
        ),
        (
            "supabase",
            SUPABASE_PATH,
            DailyIngestionLedger,
            evidence.normalize_supabase_budget,
            (
                "supabase_requests",
                "supabase_uploads",
                "supabase_downloads",
                "supabase_upload_bytes",
                "supabase_download_allowance",
            ),
        ),
        (
            "supabase_management",
            SUPABASE_MANAGEMENT_PATH,
            SupabaseUsageRequestLedger,
            normalize_supabase_management_budget,
            (
                "supabase_management_requests",
                "supabase_catalog_requests",
                "supabase_usage_requests",
            ),
        ),
        (
            "databricks",
            DATABRICKS_PATH,
            DatabricksJobLedger,
            lambda snapshot, observed: (
                evidence.normalize_databricks_budget(
                    snapshot,
                    observed,
                    category_indices=(DATABRICKS_CATEGORY_INDICES),
                )
            ),
            (
                "databricks_submissions",
                "databricks_monitoring",
                "databricks_cancellations",
            ),
        ),
        (
            "telegram",
            TELEGRAM_PATH,
            TelegramRequestLedger,
            normalize_telegram_budget,
            ("telegram_requests",),
        ),
        (
            "github_actions",
            GITHUB_PATH,
            GitHubUsageRequestLedger,
            normalize_github_budget,
            ("github_actions_requests",),
        ),
    )

    daily_budgets = {}

    monthly_budgets = {}

    collection_status = {}

    for name, path, factory, normalizer, keys in sources:

        try:

            safe_path = resolve_artifact_path(
                path,
                project_root=PROJECT_ROOT,
            )

            snapshot = factory(safe_path).snapshot()

            observed = rm.utc_now()

            if observed < started or observed.date() != started.date():

                raise ResourceCollectionError("UTC budget period or clock changed.")

            daily, monthly = normalizer(
                snapshot,
                observed.isoformat(),
            )

            if name == "openaq":

                daily = {"openaq_requests": daily}

                monthly = {"openaq_requests": monthly}

            if set(daily) != set(keys) or set(monthly) != set(keys):

                raise ResourceCollectionError("Unexpected budget categories.")

            daily_budgets.update(daily)

            monthly_budgets.update(monthly)

            collection_status[name] = "AVAILABLE"

        except Exception:

            for key in keys:

                daily_budgets[key] = None

                monthly_budgets[key] = None

            collection_status[name] = "UNAVAILABLE"

    finished = rm.utc_now()

    if finished < started or finished.date() != started.date():

        raise ResourceCollectionError(
            "UTC budget period or clock changed during collection."
        )

    return {
        "schema_version": 1,
        "collected_at_utc": (finished.isoformat()),
        "utc_day": (finished.date().isoformat()),
        "utc_month": (finished.strftime("%Y-%m")),
        "source": "LOCAL_LEDGER",
        "daily_budgets": daily_budgets,
        "monthly_budgets": monthly_budgets,
        "collection_status": collection_status,
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }
