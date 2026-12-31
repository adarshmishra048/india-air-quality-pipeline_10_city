"""Read-only, operation-specific capacity checks. Never authorizes execution."""

from __future__ import annotations

from notifications import resource_monitor as rm
from notifications import resource_collector as rc

MAX_LOCAL_AGE_SECONDS = 60

# A provider API observation with a proven request window and scope is
# required before unattended OpenAQ extraction can be enabled.
LIVE_OPENAQ_QUOTA_SCOPE_VERIFIED = False


class ResourceEnforcementError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise ResourceEnforcementError(message)


def _utc_now(now):
    current = rm.utc_now() if now is None else now
    require(
        current.tzinfo is not None and current.utcoffset().total_seconds() == 0,
        "UTC evaluation time required.",
    )
    return current


def check_local_capacity(budgets, *, ledger, requirements, now=None):
    """Check daily AND monthly remaining reservations, not provider charges.

    requirements maps a normalized request counter to the number of attempts
    needed. Aggregate and category counters are checked independently.
    No reservation, network request or data mutation is performed.
    """
    current = _utc_now(now)
    require(
        type(budgets) is dict and budgets.get("source") == "LOCAL_LEDGER",
        "Local budget evidence required.",
    )
    require(
        budgets.get("utc_day") == current.date().isoformat()
        and budgets.get("utc_month") == current.strftime("%Y-%m"),
        "Budget period mismatch.",
    )
    require(
        budgets["collection_status"].get(ledger) == "AVAILABLE",
        "Required local ledger unavailable.",
    )
    captured = rm.parse_utc_timestamp(budgets["collected_at_utc"])
    require(
        0 <= (current - captured).total_seconds() <= MAX_LOCAL_AGE_SECONDS,
        "Budget collection is stale or in the future.",
    )
    require(type(requirements) is dict and bool(requirements), "Missing requirements.")
    for name, count in requirements.items():
        require(
            type(name) is str and type(count) is int and count > 0,
            "Invalid request projection.",
        )
        counts = []
        for period in ("daily", "monthly"):
            usage = budgets[f"{period}_budgets"].get(name)
            require(
                type(usage) is dict
                and usage.get("status") == "AVAILABLE"
                and usage.get("unit") == "requests",
                "Required budget unavailable.",
            )
            used, limit = usage.get("used"), usage.get("limit")
            require(
                type(used) is int
                and type(limit) is int
                and 0 <= used <= limit
                and limit > 0,
                "Invalid request counters.",
            )
            stamp = rm.parse_utc_timestamp(usage["observed_at_utc"])
            require(
                stamp.date() == current.date()
                and 0 <= (current - stamp).total_seconds() <= MAX_LOCAL_AGE_SECONDS,
                "Request evidence is stale or from another period.",
            )
            require(limit - used >= count, f"Insufficient {period} {name} capacity.")
            counts.append((used, limit))
        require(
            counts[0][0] <= counts[1][0] and counts[0][1] <= counts[1][1],
            "Inconsistent cumulative request counters.",
        )
    return True


def monitoring_requirements(provider, *, catalog_required=False):
    """Bounds for the existing read-only management API collectors."""
    require(type(catalog_required) is bool, "Invalid catalog requirement.")
    if provider == "supabase":
        requests = 9
        result = {
            "supabase_management_requests": requests + int(catalog_required),
            "supabase_usage_requests": requests,
        }
        if catalog_required:
            result["supabase_catalog_requests"] = 1
        return "supabase_management", result
    if provider == "github_actions":
        require(not catalog_required, "GitHub has no catalog request.")
        return "github_actions", {"github_actions_requests": 1}
    raise ResourceEnforcementError("Unsupported monitoring provider.")


def check_monitoring_capacity(
    provider, *, catalog_required=False, budgets=None, now=None
):
    ledger, requirements = monitoring_requirements(
        provider, catalog_required=catalog_required
    )
    if budgets is None:
        budgets = rc.collect_local_budget_resources()
    return check_local_capacity(
        budgets, ledger=ledger, requirements=requirements, now=now
    )


def scheduled_extraction_decision():
    """Evaluate the full bounded OpenAQ run, independently of other providers.

    Unverified quota scope cannot permit an unattended extraction. Existing
    request reservations and orchestrator approvals still apply after a pass.
    """
    outcome = {
        "operation": "openaq_extraction",
        "eligible_for_further_checks": False,
        "reason": "OPENAQ_QUOTA_SCOPE_UNVERIFIED",
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }
    if LIVE_OPENAQ_QUOTA_SCOPE_VERIFIED is not True:
        return outcome
    try:
        from openaq_request_budget import TOTAL_REQUEST_LIMIT
        from openaq_request_ledger import DAILY_REQUEST_LIMIT, MONTHLY_REQUEST_LIMIT
        from notifications.provider_resource_adapters import read_stored_observation

        budgets = rc.collect_local_budget_resources()
        require(
            type(TOTAL_REQUEST_LIMIT) is int and TOTAL_REQUEST_LIMIT > 0,
            "Invalid extraction request ceiling.",
        )
        for period, limit in (
            ("daily", DAILY_REQUEST_LIMIT),
            ("monthly", MONTHLY_REQUEST_LIMIT),
        ):
            require(
                budgets[f"{period}_budgets"]["openaq_requests"]["limit"] == limit,
                "OpenAQ ledger limit mismatch.",
            )
        check_local_capacity(
            budgets,
            ledger="openaq",
            requirements={"openaq_requests": TOTAL_REQUEST_LIMIT},
        )
        metric = read_stored_observation(rm.Provider.OPENAQ, "openaq_quota")
        rc.validate_collected_metric(
            metric, provider=rm.Provider.OPENAQ, metric_name="openaq_quota"
        )
        now = rm.utc_now()
        require(
            metric.source is rm.EvidenceSource.PROVIDER_API,
            "Authenticated provider quota evidence required.",
        )
        decision = rm.evaluate_metric(metric, now=now)
        require(decision.new_operations_allowed is True, "Provider threshold blocked.")
        require(
            metric.billing_period_end is not None
            and rm.parse_utc_timestamp(metric.billing_period_end) > now,
            "Missing current provider validity window.",
        )
        require(
            rm.calculate_percentage(metric.used + TOTAL_REQUEST_LIMIT, metric.limit)
            < rm.BLOCK_THRESHOLD,
            "Projected provider threshold reached.",
        )
    except Exception:
        return {**outcome, "reason": "OPENAQ_CAPACITY_OR_EVIDENCE_BLOCKED"}
    return {
        **outcome,
        "eligible_for_further_checks": True,
        "reason": "CAPACITY_CHECK_PASSED",
    }
