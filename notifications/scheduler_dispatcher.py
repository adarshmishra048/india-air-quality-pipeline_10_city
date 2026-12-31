"""Controlled dispatch of scheduled pipeline operations."""

from __future__ import annotations

import os

from notifications import scheduler as s
from notifications import scheduler_ledger as ledger
from notifications import pipeline_control as pc
from notifications import heartbeat as hb
from notifications import resource_monitoring_cycle as rm
from notifications import provider_usage_refresh as refresh

from dataclasses import asdict

from notifications import telegram_polling as tp
from notifications import callback_receiver as cr
from notifications import preferences as prefs

from notifications import daily_report_selector as drs
from notifications import daily_report_delivery as drd

from notifications import scheduled_pipeline as sp

LIVE_DISPATCHER_READY = False

AUTHORIZATION_ENV = "PIPELINE_SCHEDULER_DISPATCHER_ENABLED"

SCHEMA_VERSION = 1


class SchedulerDispatcherError(RuntimeError):
    """Invalid scheduler dispatch operation."""


def require(condition, message):

    if not condition:
        raise SchedulerDispatcherError(message)


def dispatcher_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_DISPATCHER_READY is True
        and s.LIVE_SCHEDULER_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and ledger.ledger_authorized(
            authorized=True,
        )
    )


def read_pipeline_state():

    try:

        snapshot = pc.PipelineControlStore().snapshot()

        paused = snapshot.paused

        require(
            type(paused) is bool,
            "Invalid pipeline pause state.",
        )

        return {
            "status": "AVAILABLE",
            "paused": paused,
        }

    except Exception:

        return {
            "status": "UNAVAILABLE",
            "paused": True,
        }


def monitoring_authorized(*, authorized=False):
    """The monitoring cycle has a gate independent of alert delivery."""
    return (
        authorized is True
        and rm.LIVE_MONITORING_CYCLE_READY is True
        and os.environ.get(rm.AUTHORIZATION_ENV) == "true"
    )


def _record_operation_heartbeat(service, *, authorized):
    """A heartbeat is an observed check-in, not proof of billing or delivery."""
    if (
        not dispatcher_authorized(authorized=authorized)
        or hb.LIVE_HEARTBEAT_READY is not True
    ):
        return {"status": "BLOCKED", "heartbeat_recorded": False}
    try:
        result = hb.HeartbeatStore().record_heartbeat(service, authorized=True)
        require(
            type(result) is dict and result.get("status") in ("RECORDED", "NOT_DUE"),
            "Invalid heartbeat outcome.",
        )
        return result
    except Exception:
        # Failure to record a secondary heartbeat must not re-run a completed
        # provider fetch or Telegram command. No automatic heartbeat retry.
        return {"status": "UNAVAILABLE", "heartbeat_recorded": None}


def operation_ready(operation):

    require(
        type(operation) is s.ScheduledOperation,
        "Invalid scheduled operation.",
    )

    if operation is s.ScheduledOperation.SCHEDULER_HEARTBEAT:

        return hb.LIVE_HEARTBEAT_READY is True

    if operation is s.ScheduledOperation.RESOURCE_MONITORING:

        return monitoring_authorized(authorized=True)

    if operation is s.ScheduledOperation.TELEGRAM_POLLING:

        return tp.polling_authorized(
            authorized=True,
        )

    if operation is s.ScheduledOperation.DAILY_REPORT:

        return drs.LIVE_SELECTOR_READY is True and drd.delivery_authorized(
            authorized=True,
        )

    if operation is s.ScheduledOperation.DAILY_PIPELINE:

        return sp.scheduled_pipeline_authorized(
            authorized=True,
        )

    return False


def execute_operation(task, *, authorized=False):

    require(
        type(task) is s.ScheduledTask,
        "Invalid scheduled task.",
    )

    if not dispatcher_authorized(
        authorized=authorized,
    ):

        return {
            "status": "BLOCKED",
            "reason": "DISPATCH_NOT_AUTHORIZED",
        }

    if not operation_ready(task.operation):

        return {
            "status": "BLOCKED",
            "reason": "OPERATION_NOT_READY",
        }

    ledger.validate_task(
        task,
        now=s.utc_now(),
    )

    if task.requires_unpaused_pipeline:

        pc.require_pipeline_unpaused()

    if task.operation is s.ScheduledOperation.SCHEDULER_HEARTBEAT:

        result = hb.HeartbeatStore().record_heartbeat(
            "pipeline_scheduler",
            authorized=True,
        )

        return {
            "status": (
                "COMPLETED"
                if result["status"]
                in (
                    "RECORDED",
                    "NOT_DUE",
                )
                else "FAILED"
            ),
            "operation_result": result,
        }

    if task.operation is s.ScheduledOperation.RESOURCE_MONITORING:

        # A paused pipeline or notification preference must not stop collection.
        # Provider refresh retains its own independent readiness and journal.
        refresh_requested = refresh.refresh_authorized(authorized=authorized)
        delivery_requested = False
        delivery_mode = "NOT_AUTHORIZED"
        preference_error = False

        if rm.cycle_authorized(authorized=authorized):
            try:
                enabled = (
                    prefs.NotificationPreferenceStore().snapshot().notifications_enabled
                )
                require(type(enabled) is bool, "Invalid preference state.")
                delivery_requested = enabled
                delivery_mode = "ENABLED" if enabled else "SUPPRESSED"
            except Exception:
                preference_error = True
                delivery_mode = "PREFERENCES_UNAVAILABLE"

        # Recheck the base gate before any refresh/persistence.
        if not dispatcher_authorized(
            authorized=authorized
        ) or not monitoring_authorized(authorized=authorized):
            return {"status": "BLOCKED", "reason": "MONITORING_AUTHORIZATION_REVOKED"}

        ledger.validate_task(task, now=s.utc_now())
        result = rm.run_monitoring_cycle(
            persist_transitions=delivery_requested,
            deliver_alerts=delivery_requested,
            refresh_providers=refresh_requested,
            authorized=authorized,
        )

        monitoring = result["monitoring"]
        delivery = result["delivery"]
        cycle_status = result["status"]

        if (
            monitoring["status"] in ("COMPLETED", "PARTIAL")
            and cycle_status != "CLOCK_REGRESSION"
        ):
            heartbeat_result = _record_operation_heartbeat(
                "resource_monitor",
                authorized=authorized,
            )
        else:
            heartbeat_result = None

        review = (
            result.get("manual_review_required") is True
            or preference_error
            or cycle_status
            in ("DELIVERY_REVIEW_REQUIRED", "PROVIDER_REFRESH_REVIEW_REQUIRED")
            or delivery["status"]
            in ("UNCERTAIN", "DELIVERY_UNCERTAIN", "OUTCOME_RECORDING_FAILED")
            or (
                heartbeat_result is not None
                and heartbeat_result["status"] == "UNAVAILABLE"
            )
        )

        if cycle_status == "CLOCK_REGRESSION":
            status = "UNCERTAIN"
        elif review:
            # Structured provider and alert outcomes are already protected by
            # their own immutable reservations. Do not block unrelated *future*
            # monitoring slots just because one provider needs manual review.
            status = "FAILED"
        elif cycle_status == "COMPLETED":
            status = "COMPLETED"
        elif cycle_status in ("DELIVERY_BLOCKED", "DELIVERY_INCOMPLETE"):
            status = "BLOCKED"
        else:
            status = "FAILED"

        return {
            "status": status,
            "manual_review_required": review or status == "UNCERTAIN",
            "clock_regression": cycle_status == "CLOCK_REGRESSION",
            "provider_refresh_requested": refresh_requested,
            "alert_delivery_mode": delivery_mode,
            "operation_result": result,
            "heartbeat_result": heartbeat_result,
        }

    if task.operation is s.ScheduledOperation.TELEGRAM_POLLING:

        polling_result = tp.poll_once(
            state_store=tp.PollingStateStore(),
            replay_ledger=cr.CallbackReplayLedger(),
            preferences=prefs.NotificationPreferenceStore(),
            authorized=True,
        )

        heartbeat_result = None

        if polling_result.manual_review_required or polling_result.status in (
            "REQUEST_UNCERTAIN",
            "MANUAL_REVIEW_REQUIRED",
            "POLLING_ERROR",
        ):

            status = "UNCERTAIN"

        elif polling_result.status == "COMPLETED":

            status = "COMPLETED"

            heartbeat_result = _record_operation_heartbeat(
                "telegram_polling",
                authorized=authorized,
            )

        elif polling_result.status in (
            "BLOCKED",
            "RATE_LIMITED",
        ):

            status = "BLOCKED"

        else:

            status = "UNCERTAIN"

        return {
            "status": status,
            "operation_result": asdict(polling_result),
            "heartbeat_result": heartbeat_result,
            # On COMPLETED the poller has already finalized each update before
            # acknowledging it. Failed ACKs are not uncertain command outcomes.
            "manual_review_required": (
                status == "UNCERTAIN"
                or polling_result.acknowledgement_failures > 0
                or (
                    heartbeat_result is not None
                    and heartbeat_result["status"] == "UNAVAILABLE"
                )
            ),
        }

    if task.operation is s.ScheduledOperation.DAILY_REPORT:

        selection = drs.select_daily_report_artifacts(
            measurement_date=task.measurement_date,
        )

        if (
            selection["status"] != "SELECTED"
            or selection["relationship_verified"] is not True
        ):

            return {
                "status": "BLOCKED",
                "reason": "REPORT_EVIDENCE_NOT_AVAILABLE",
                "selection": selection,
            }

        if not dispatcher_authorized(
            authorized=authorized,
        ):

            return {
                "status": "BLOCKED",
                "reason": "AUTHORIZATION_REVOKED",
            }

        if not operation_ready(task.operation):

            return {
                "status": "BLOCKED",
                "reason": "REPORT_DELIVERY_NOT_READY",
            }

        ledger.validate_task(
            task,
            now=s.utc_now(),
        )

        delivery_result = drd.deliver_daily_report(
            measurement_date=task.measurement_date,
            daily_manifest_path=(selection["daily_manifest_path"]),
            execution_report_path=(selection["execution_report_path"]),
            delivery_mode="scheduled",
            authorized=True,
        )

        delivery_status = delivery_result["status"]

        if delivery_result.get("manual_review_required") or delivery_status in (
            "UNCERTAIN",
            "PARTIAL",
            "OUTCOME_RECORDING_FAILED",
        ):

            status = "UNCERTAIN"

        elif delivery_status == "SENT":

            status = "COMPLETED"

        elif delivery_status in (
            "BLOCKED",
            "SUPPRESSED",
            "DUPLICATE_BLOCKED",
        ):

            status = "BLOCKED"

        elif delivery_status in (
            "PREPARATION_FAILED",
            "NOT_DELIVERED",
        ):

            status = "FAILED"

        else:

            status = "UNCERTAIN"

        return {
            "status": status,
            "selection": selection,
            "operation_result": delivery_result,
        }

    if task.operation is s.ScheduledOperation.DAILY_PIPELINE:

        pipeline_result = sp.execute_scheduled_pipeline(
            task,
            authorized=authorized,
        )

        require(
            type(pipeline_result) is dict,
            "Invalid scheduled pipeline result.",
        )

        pipeline_status = pipeline_result.get("status")

        if pipeline_result.get("manual_review_required"):

            status = "UNCERTAIN"

        elif pipeline_status in ledger.ALLOWED_OUTCOMES:

            status = pipeline_status

        else:

            status = "UNCERTAIN"

        return {
            "status": status,
            "reason": pipeline_result.get("reason"),
            "operation_result": pipeline_result,
        }

    return {
        "status": "BLOCKED",
        "reason": "OPERATION_NOT_IMPLEMENTED",
    }


def dispatch_task(task, *, authorized=False):

    require(
        type(task) is s.ScheduledTask,
        "Invalid scheduled task.",
    )

    result = {
        "slot_id": task.slot_id,
        "operation": task.operation.value,
        "status": "BLOCKED",
        "reservation_created": False,
        "outcome_recorded": False,
        "operation_invoked": False,
        "manual_review_required": False,
        "automatic_retry_enabled": False,
        "automatic_resend_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_catchup_enabled": False,
    }

    if not dispatcher_authorized(
        authorized=authorized,
    ):

        result["reason"] = "DISPATCH_NOT_AUTHORIZED"

        return result

    if not operation_ready(task.operation):

        result["reason"] = "OPERATION_NOT_READY"

        return result

    store = ledger.SchedulerLedger()

    try:

        ledger.validate_task(
            task,
            now=s.utc_now(),
        )

        if task.requires_unpaused_pipeline:

            pc.require_pipeline_unpaused()

        reservation = store.reserve(
            task,
            authorized=True,
        )

    except Exception:

        result["status"] = "RESERVATION_FAILED"

        return result

    if not reservation["reserved"]:

        result["status"] = reservation["status"]

        result["manual_review_required"] = reservation["status"] == "UNRESOLVED_BLOCKED"

        return result

    result["reservation_created"] = True

    try:

        if not dispatcher_authorized(
            authorized=authorized,
        ):

            operation_result = {
                "status": "BLOCKED",
                "reason": "AUTHORIZATION_REVOKED",
            }

        else:

            ledger.validate_task(
                task,
                now=s.utc_now(),
            )

            if task.requires_unpaused_pipeline:

                pc.require_pipeline_unpaused()

            result["operation_invoked"] = True

            operation_result = execute_operation(
                task,
                authorized=True,
            )

        status = operation_result["status"]

        require(
            status in ledger.ALLOWED_OUTCOMES,
            "Invalid scheduled operation outcome.",
        )

    except Exception:

        status = "UNCERTAIN" if result["operation_invoked"] else "BLOCKED"

        operation_result = {
            "status": status,
            "reason": "DISPATCH_EXCEPTION",
        }

    result["operation_result"] = operation_result

    result["manual_review_required"] = (
        status == "UNCERTAIN" or operation_result.get("manual_review_required") is True
    )

    try:

        store.record_outcome(
            slot_id=task.slot_id,
            status=status,
            authorized=True,
        )

    except Exception:

        result["status"] = "OUTCOME_RECORDING_FAILED"
        result["manual_review_required"] = True

        return result

    result["status"] = status
    result["outcome_recorded"] = True

    return result


def run_scheduler_cycle(
    *,
    execute=False,
    authorized=False,
    stop_requested=None,
):

    require(
        type(execute) is bool,
        "Invalid scheduler execution option.",
    )

    require(
        stop_requested is None or callable(stop_requested),
        "Invalid scheduler shutdown guard.",
    )

    started = s.utc_now()

    pipeline_state = read_pipeline_state()

    schedule = s.build_schedule(
        now=started,
        pipeline_paused=pipeline_state["paused"],
    )

    result = {
        "schema_version": SCHEMA_VERSION,
        "status": "PLANNED",
        "started_at_utc": started.isoformat(),
        "pipeline_state": pipeline_state,
        "schedule": schedule,
        "dispatch_results": [],
        "reserved_operations": 0,
        "invoked_operations": 0,
        "manual_review_required": False,
        "live_dispatcher_ready": LIVE_DISPATCHER_READY,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resend_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_catchup_enabled": False,
    }

    if not execute:

        result["completed_at_utc"] = s.utc_now().isoformat()

        return result

    if not dispatcher_authorized(
        authorized=authorized,
    ):

        result["status"] = "EXECUTION_BLOCKED"

        result["completed_at_utc"] = s.utc_now().isoformat()

        return result

    result["execution_authorized"] = True

    # Prioritize heartbeat and polling before longer operations.
    priorities = {
        s.ScheduledOperation.SCHEDULER_HEARTBEAT: 0,
        s.ScheduledOperation.TELEGRAM_POLLING: 1,
        s.ScheduledOperation.RESOURCE_MONITORING: 2,
        s.ScheduledOperation.DAILY_REPORT: 3,
        s.ScheduledOperation.DAILY_PIPELINE: 4,
    }

    tasks = sorted(
        schedule["due_tasks"],
        key=lambda task: priorities[task.operation],
    )

    clock_regressed = False
    shutdown_requested = False
    last_observed = started

    for task in tasks:

        if stop_requested is not None and stop_requested():
            shutdown_requested = True
            break

        observed = s.utc_now()
        if observed < last_observed:
            clock_regressed = True
            break
        last_observed = observed

        if not dispatcher_authorized(authorized=authorized):
            break

        dispatched = dispatch_task(
            task,
            authorized=True,
        )

        result["dispatch_results"].append(dispatched)

        if dispatched["reservation_created"]:

            result["reserved_operations"] += 1

        if dispatched["operation_invoked"]:

            result["invoked_operations"] += 1

        if dispatched["manual_review_required"]:

            result["manual_review_required"] = True

        observed = s.utc_now()
        if (
            observed < last_observed
            or dispatched.get("operation_result", {}).get("clock_regression") is True
        ):
            clock_regressed = True
            break
        last_observed = observed

    completed = s.utc_now()

    statuses = {item["status"] for item in result["dispatch_results"]}

    if clock_regressed or completed < last_observed:

        result["status"] = "CLOCK_REGRESSION"
        result["manual_review_required"] = True

    elif result["manual_review_required"]:

        result["status"] = "REVIEW_REQUIRED"

    elif shutdown_requested:

        result["status"] = "SHUTDOWN_REQUESTED"

    elif len(result["dispatch_results"]) != len(tasks):

        result["status"] = "EXECUTION_BLOCKED"

    elif not tasks:

        result["status"] = "NO_TASKS_DUE"

    elif statuses <= {
        "COMPLETED",
        "DUPLICATE_BLOCKED",
    }:

        result["status"] = "COMPLETED"

    else:

        result["status"] = "INCOMPLETE"

    result["completed_at_utc"] = completed.isoformat()

    return result
