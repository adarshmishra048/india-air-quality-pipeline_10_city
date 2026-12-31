"""Coordinate local budget and provider resource monitoring."""

from __future__ import annotations

from notifications import resource_monitor as rm
from notifications import resource_collector as rc

from notifications.provider_resource_adapters import (
    read_stored_observation,
    read_github_resource_observation,
    read_github_billing_summary,
    read_supabase_usage_summary,
    GITHUB_RESOURCE_METRICS,
)

from notifications.resource_evidence_store import (
    ResourceEvidenceStore,
)

from notifications.resource_alert_state import (
    ResourceAlertStateStore,
)

LIVE_MONITORING_READY = False


class ResourceMonitoringError(RuntimeError):
    """Resource monitoring coordination failure."""


def require(condition, message):

    if not condition:

        raise ResourceMonitoringError(message)


# ==================================================
# PROVIDER OBSERVATION COLLECTION
# ==================================================


def collect_provider_observations(*, store):

    require(
        type(store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    observations = []

    errors = []

    for provider, metrics in rm.PROVIDER_METRICS.items():

        for metric_name in metrics:

            try:

                if (
                    provider is rm.Provider.GITHUB_ACTIONS
                    and metric_name in GITHUB_RESOURCE_METRICS
                ):

                    metric = read_github_resource_observation(
                        metric_name,
                        store=store,
                    )

                else:

                    metric = read_stored_observation(
                        provider,
                        metric_name,
                        store=store,
                    )

                rc.validate_collected_metric(
                    metric,
                    provider=provider,
                    metric_name=metric_name,
                )

                rm.evaluate_metric(metric)

            except Exception:

                metric = rc.unavailable_metric(
                    provider,
                    metric_name,
                )

                errors.append(
                    {
                        "provider": provider.value,
                        "metric": metric_name,
                        "reason": "EVIDENCE_COLLECTION_FAILED",
                    }
                )

            observations.append(metric)

    return tuple(observations), tuple(errors)


# ==================================================
# LOCAL BUDGET EVALUATION
# ==================================================


def evaluate_local_budgets(budgets):

    require(
        type(budgets) is dict,
        "Invalid local budget collection.",
    )

    evaluations = {}

    for period in ("daily", "monthly"):

        entries = budgets[f"{period}_budgets"]

        require(
            type(entries) is dict,
            "Invalid budget entries.",
        )

        period_results = {}

        for name, usage in entries.items():

            if type(usage) is not dict or usage.get("status") != "AVAILABLE":

                period_results[name] = {
                    "status": "UNAVAILABLE",
                    "percentage": None,
                    "remaining": None,
                    "capacity_available": False,
                }

                continue

            used = usage["used"]

            limit = usage["limit"]

            rm.validate_number(used)

            rm.validate_number(
                limit,
                positive=True,
            )

            percentage = used / limit * 100

            rm.validate_number(percentage)

            status = rm.classify_percentage(percentage)

            period_results[name] = {
                "status": status.value.upper(),
                "used": used,
                "limit": limit,
                "percentage": percentage,
                "remaining": max(0, limit - used),
                "capacity_available": used < limit,
            }

        evaluations[period] = period_results

    return evaluations


# ==================================================
# GITHUB BILLING EVIDENCE COLLECTION
# ==================================================


def collect_github_billing_evidence(
    *,
    store=None,
    now=None,
):

    from notifications.provider_resource_adapters import (
        build_unknown_github_billing_summary,
    )

    if now is None:

        now = rm.utc_now()

    fallback = build_unknown_github_billing_summary(
        year=now.year,
        month=now.month,
    )

    try:

        summary = read_github_billing_summary(
            store=store,
            now=now,
        )

        require(
            type(summary) is dict
            and summary.get("schema_version") == 1
            and summary.get("provider") == "github_actions",
            "Invalid GitHub billing summary.",
        )

        require(
            summary.get("billing_year") == now.year
            and summary.get("billing_month") == now.month,
            "Unexpected GitHub billing period.",
        )

        require(
            summary.get("status")
            in (
                "UNAVAILABLE",
                "AVAILABLE_UNVERIFIED",
                "STALE_UNVERIFIED",
                "EVIDENCE_UNAVAILABLE_OR_INVALID",
            ),
            "Unexpected GitHub billing status.",
        )

        for field in (
            "quota_verified",
            "billing_period_verified",
            "provider_billing_verified",
            "provider_freshness_verified",
            "response_completeness_verified",
            "new_operations_allowed",
            "execution_authorized",
            "automatic_retry_enabled",
            "automatic_resume_enabled",
        ):

            require(
                summary.get(field) is False,
                "Unsafe GitHub billing evidence flag.",
            )

        for field in (
            "included_compute_used_usd",
            "included_compute_limit_usd",
            "current_storage_used_gb",
            "storage_limit_gb",
        ):

            require(
                field in summary and summary[field] is None,
                "Unverified GitHub allowance mapping.",
            )

        return summary

    except Exception:

        return {
            **fallback,
            "status": "EVIDENCE_UNAVAILABLE_OR_INVALID",
        }


# ==================================================
# RESOURCE MONITORING COORDINATOR
# ==================================================


def run_resource_monitoring(
    *,
    persist_transitions=False,
    authorized=False,
    evidence_store=None,
    alert_store=None,
    github_store=None,
    supabase_store=None,
):
    """Collect and evaluate resource evidence without cloud calls."""

    require(
        type(persist_transitions) is bool,
        "Invalid persistence option.",
    )

    if persist_transitions:

        require(
            authorized is True,
            "Explicit transition recording approval required.",
        )

    if evidence_store is None:

        evidence_store = ResourceEvidenceStore()

    if alert_store is None:

        alert_store = ResourceAlertStateStore()

    require(
        type(evidence_store) is ResourceEvidenceStore,
        "Invalid resource evidence store.",
    )

    require(
        type(alert_store) is ResourceAlertStateStore,
        "Invalid resource alert state store.",
    )

    started = rm.utc_now()

    # ==================================================
    # STAGE 1: LOCAL REQUEST BUDGETS
    # ==================================================

    local_budgets = rc.collect_local_budget_resources()

    local_evaluations = evaluate_local_budgets(local_budgets)

    # ==================================================
    # STAGE 2: PROVIDER RESOURCE OBSERVATIONS
    # ==================================================

    observations, collection_errors = collect_provider_observations(
        store=evidence_store,
    )

    # ==================================================
    # STAGE 3: GITHUB BILLING ACCOUNTING
    # ==================================================

    github_billing = collect_github_billing_evidence(
        store=github_store,
        now=rm.utc_now(),
    )

    # Billing accounting remains separate from
    # provider allowance consumption.

    billing_collection_errors = []

    if github_billing["status"] != ("AVAILABLE_UNVERIFIED"):

        billing_collection_errors.append(
            {
                "provider": "github_actions",
                "reason": github_billing["status"],
            }
        )

    supabase_usage = read_supabase_usage_summary(
        store=supabase_store,
        now=rm.utc_now(),
    )
    if supabase_usage["status"] != "AVAILABLE_UNVERIFIED":
        billing_collection_errors.append(
            {"provider": "supabase", "reason": supabase_usage["status"]}
        )

    evaluation_time = rm.utc_now()

    provider_results = {}

    transitions = []

    transition_errors = []

    # ==================================================
    # STAGE 4: PROVIDER RESOURCE EVALUATION
    # ==================================================

    for provider, expected_metrics in rm.PROVIDER_METRICS.items():

        provider_observations = tuple(
            metric for metric in observations if metric.provider is provider
        )

        require(
            len(provider_observations) == len(expected_metrics),
            "Incomplete provider observation inventory.",
        )

        provider_results[provider.value] = rm.evaluate_provider(
            provider,
            provider_observations,
            now=evaluation_time,
        )

    # ==================================================
    # STAGE 5: ALERT TRANSITION PERSISTENCE
    # ==================================================

    if persist_transitions:

        for metric in observations:

            try:

                transition = alert_store.record_evaluation(
                    metric,
                    authorized=True,
                )

                transitions.append(transition)

            except Exception:

                transition_errors.append(
                    {
                        "provider": metric.provider.value,
                        "metric": metric.metric,
                        "reason": ("TRANSITION_RECORDING_FAILED"),
                    }
                )

    alert_candidates = tuple(
        transition for transition in transitions if transition["alert_required"]
    )

    # ==================================================
    # STAGE 6: RESOURCE THRESHOLD SUMMARY
    # ==================================================

    all_thresholds_satisfied = all(
        result["resource_thresholds_satisfied"] for result in provider_results.values()
    )

    completed = rm.utc_now()

    require(
        completed >= started,
        "Resource monitoring clock regression.",
    )

    require(
        completed.date() == started.date(),
        "UTC budget period changed during monitoring.",
    )

    collection_complete = (
        not collection_errors
        and not transition_errors
        and not billing_collection_errors
        and all(
            status == "AVAILABLE"
            for status in (local_budgets["collection_status"].values())
        )
    )

    # ==================================================
    # STAGE 7: FINAL MONITORING RESULT
    # ==================================================

    return {
        "schema_version": 1,
        "status": ("COMPLETED" if collection_complete else "PARTIAL"),
        "collection_mode": ("OFFLINE_STORED_EVIDENCE"),
        "started_at_utc": (started.isoformat()),
        "completed_at_utc": (completed.isoformat()),
        "provider_count": (len(provider_results)),
        "metric_count": (len(observations)),
        "local_budgets": (local_budgets),
        "local_budget_evaluations": (local_evaluations),
        "provider_results": (provider_results),
        "github_billing": (github_billing),
        "supabase_usage": supabase_usage,
        # Collection completeness is not the same as quota availability.
        "unavailable_provider_metrics": tuple(
            {"provider": metric.provider.value, "metric": metric.metric}
            for metric in observations
            if metric.unavailable or metric.used is None or metric.limit is None
        ),
        "billing_collection_errors": (tuple(billing_collection_errors)),
        "collection_errors": (collection_errors),
        "transition_errors": (tuple(transition_errors)),
        "transitions_persisted": len(
            [
                transition
                for transition in transitions
                if transition["transition_id"] is not None
            ]
        ),
        "transitions": (tuple(transitions)),
        "alert_candidates": (alert_candidates),
        "alert_candidate_count": (len(alert_candidates)),
        "resource_thresholds_satisfied": (all_thresholds_satisfied),
        "github_billing_integrated": True,
        "github_quota_mapping_verified": False,
        "provider_billing_verified": False,
        "provider_authenticated": False,
        "live_monitoring_ready": (LIVE_MONITORING_READY),
        "notification_delivery_attempted": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resend_enabled": False,
        "automatic_resume_enabled": False,
        "cloud_requests": 0,
    }


# ==================================================
# IMPLEMENTATION INVENTORY
# ==================================================


def resource_monitoring_inventory():

    return {
        "schema_version": 1,
        "provider_observation_collection_implemented": True,
        "local_budget_evaluation_implemented": True,
        "provider_threshold_evaluation_implemented": True,
        "alert_transition_persistence_implemented": True,
        "github_resource_adapter_integrated": True,
        "github_billing_evidence_integrated": True,
        "github_billing_separated_from_quota": True,
        "github_billing_failure_handling_implemented": True,
        "github_quota_mapping_verified": False,
        "github_storage_mapping_verified": False,
        "github_request_budget_reporting_integrated": True,
        "supabase_usage_archive_integrated": True,
        "resource_execution_enforcement_implemented": False,
        "offline_verification_completed": False,
        "live_monitoring_ready": (LIVE_MONITORING_READY),
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "cloud_requests_performed": 0,
    }
