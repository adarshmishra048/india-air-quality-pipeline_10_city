"""Integrated resource monitoring and alert delivery cycle."""

from __future__ import annotations

import os

from notifications import resource_monitor as rm
from notifications import resource_monitoring_coordinator as coordinator
from notifications import resource_alert_delivery as delivery

LIVE_MONITORING_CYCLE_READY = False

AUTHORIZATION_ENV = "PIPELINE_RESOURCE_MONITORING_CYCLE_ENABLED"


class ResourceMonitoringCycleError(RuntimeError):
    """Invalid resource monitoring cycle operation."""


def require(condition, message):
    if not condition:
        raise ResourceMonitoringCycleError(message)


def cycle_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_MONITORING_CYCLE_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and delivery.delivery_authorized(
            authorized=True,
        )
    )


def run_monitoring_cycle(
    *,
    persist_transitions=False,
    deliver_alerts=False,
    authorized=False,
):
    """Run resource monitoring independently of pipeline execution."""

    require(
        type(persist_transitions) is bool,
        "Invalid transition persistence option.",
    )

    require(
        type(deliver_alerts) is bool,
        "Invalid alert delivery option.",
    )

    require(
        not deliver_alerts or persist_transitions,
        "Alert delivery requires persistent transitions.",
    )

    if persist_transitions:

        require(
            authorized is True,
            "Explicit transition recording approval required.",
        )

    started = rm.utc_now()

    # Do not consume new transitions for an unauthorized
    # delivery cycle. Read-only monitoring remains available.
    if deliver_alerts and not cycle_authorized(
        authorized=authorized,
    ):

        monitoring = coordinator.run_resource_monitoring(
            persist_transitions=False,
        )

        return {
            "schema_version": 1,
            "status": "DELIVERY_BLOCKED",
            "started_at_utc": started.isoformat(),
            "completed_at_utc": rm.utc_now().isoformat(),
            "monitoring": monitoring,
            "alert_candidate_count": 0,
            "delivery": {
                "status": "BLOCKED",
                "request_attempted": False,
            },
            "execution_authorized": False,
            "automatic_retry_enabled": False,
            "automatic_resend_enabled": False,
            "automatic_resume_enabled": False,
            "provider_billing_verified": False,
        }

    # Monitoring does not depend on notification preferences
    # or the persistent pipeline pause state.
    monitoring = coordinator.run_resource_monitoring(
        persist_transitions=persist_transitions,
        authorized=authorized,
    )

    candidates = monitoring["alert_candidates"]

    transition_ids = tuple(candidate["transition_id"] for candidate in candidates)

    require(
        len(transition_ids) == len(set(transition_ids)),
        "Duplicate alert transition IDs.",
    )

    require(
        len(transition_ids) <= delivery.MAX_ALERTS_PER_MESSAGE,
        "Resource alert batch exceeds configured limit.",
    )

    delivery_result = {
        "status": "NOT_REQUESTED",
        "request_attempted": False,
    }

    if deliver_alerts:

        if not transition_ids:

            delivery_result["status"] = "NO_ALERTS"

        elif not cycle_authorized(
            authorized=authorized,
        ):

            delivery_result["status"] = "BLOCKED"

        else:

            try:

                delivery_result = delivery.deliver_resource_alerts(
                    transition_ids,
                    authorized=True,
                )

            except Exception:

                # An unexpected failure must not trigger
                # another delivery attempt.
                delivery_result = {
                    "status": "DELIVERY_UNCERTAIN",
                    "request_attempted": None,
                }

    completed = rm.utc_now()

    status = monitoring["status"]

    if completed < started:

        status = "CLOCK_REGRESSION"

    elif delivery_result["status"] in (
        "UNCERTAIN",
        "DELIVERY_UNCERTAIN",
        "OUTCOME_RECORDING_FAILED",
    ):

        status = "DELIVERY_REVIEW_REQUIRED"

    elif delivery_result["status"] in (
        "FAILED",
        "BLOCKED",
    ):

        status = "DELIVERY_INCOMPLETE"

    return {
        "schema_version": 1,
        "status": status,
        "started_at_utc": started.isoformat(),
        "completed_at_utc": completed.isoformat(),
        "monitoring": monitoring,
        "alert_candidate_count": len(transition_ids),
        "delivery": delivery_result,
        "live_cycle_ready": LIVE_MONITORING_CYCLE_READY,
        "resource_thresholds_satisfied": (monitoring["resource_thresholds_satisfied"]),
        "notification_delivery_attempted": (delivery_result["request_attempted"]),
        "provider_billing_verified": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resend_enabled": False,
        "automatic_resume_enabled": False,
    }
