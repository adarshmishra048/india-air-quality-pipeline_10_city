"""Authenticated manual resource and daily report commands."""

from __future__ import annotations

import hashlib
import os

from datetime import datetime, timedelta, timezone

from notifications import controls as c
from notifications import telegram_transport as t
from notifications import telegram_budget as b
from notifications import preferences as p
from notifications import daily_report_selector as drs
from notifications import daily_report_delivery as drd
from notifications import resource_collector as rc

LIVE_MANUAL_COMMANDS_READY = False

AUTHORIZATION_ENV = "PIPELINE_MANUAL_COMMANDS_ENABLED"

MAX_MESSAGE_UNITS = 4096

MAX_UPDATE_ID = 2**63 - 2


class ManualCommandError(RuntimeError):
    """Invalid manual command execution."""


def require(condition, message):

    if not condition:
        raise ManualCommandError(message)


def manual_commands_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_MANUAL_COMMANDS_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and c.controls_authorized(authorized=True)
        and t.transport_authorized(authorized=True)
        and b.budget_authorized(authorized=True)
    )


def validate_update_id(update_id):

    require(
        type(update_id) is int and 0 <= update_id <= MAX_UPDATE_ID,
        "Invalid authenticated update identity.",
    )

    return update_id


def build_manual_request_id(
    *,
    update_id,
    user_id,
    chat_id,
):

    validate_update_id(update_id)

    require(
        type(user_id) is int and user_id > 0,
        "Invalid user identity.",
    )

    require(
        type(chat_id) is int and chat_id > 0,
        "Invalid chat identity.",
    )

    identity = f"daily-report:v1:" f"{user_id}:{chat_id}:{update_id}"

    return hashlib.sha256(identity.encode("utf-8")).hexdigest()[:32]


def completed_measurement_date():

    return (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()


def format_usage_value(value):

    if value is None:
        return "Unavailable"

    if type(value) in (int, float):
        return str(value)

    return "Unavailable"


def format_local_budget_section(resources, github_billing=None, supabase_usage=None):
    """Format bounded local accounting and stored billing evidence."""
    from notifications import daily_report as report

    require(type(resources) is dict, "Invalid local budget evidence.")
    lines = [
        "INDIA AIR QUALITY MONITOR",
        "MANUAL RESOURCE USAGE REFRESH",
        "Generated at: " + datetime.now(timezone.utc).isoformat(),
        "",
        "LOCAL REQUEST BUDGETS",
        "Reserved usage, not provider billing. Periods use UTC.",
    ]
    for period in ("daily", "monthly"):
        budgets = resources.get(f"{period}_budgets", {})
        require(type(budgets) is dict, "Invalid budget period evidence.")
        lines.extend(["", period.upper()])
        for key, label in report.LOCAL_BUDGETS:
            usage = budgets.get(key)
            try:
                if usage is None:
                    raise ValueError("Missing usage")
                report.format_usage(label, usage)
                if usage.get("status") != "AVAILABLE":
                    raise ValueError("Unavailable usage")
                used = report.format_usage_number(usage["used"])
                limit = report.format_usage_number(usage["limit"])
                lines.append(f"{label}: {used}/{limit} {usage['unit']}")
            except (ValueError, TypeError, KeyError, ArithmeticError):
                lines.append(f"{label}: Unavailable")
    if supabase_usage is not None:
        lines.extend(["", "SUPABASE MANAGEMENT API — STORED QUANTITIES"])
        if type(supabase_usage) is dict and supabase_usage.get("status") in (
            "AVAILABLE_UNVERIFIED", "PARTIAL_UNVERIFIED", "STALE_UNVERIFIED", "FAILED_UNVERIFIED",
        ):
            lines.append("Archive: " + supabase_usage["status"])
            lines.append("Window end: " + supabase_usage["window_end_at"])
            for name in sorted(supabase_usage["observations"]):
                entry = supabase_usage["observations"][name]
                value = entry["used"]
                if value is None:
                    lines.append(f"{name}: Unavailable")
                else:
                    lines.append(f"{name}: {report.format_usage_number(value)} {entry['unit']}")
            lines.append("No verified provider limits or percentages.")
        else:
            lines.append("Archived usage unavailable.")
    lines.extend(
        [
            "",
            report.build_github_billing_section(github_billing),
            "",
            "Stored evidence only; no live provider refresh performed.",
            "Compute and storage allowance consumption: not assessed here.",
            "Billing verification: NOT PERFORMED",
            "Automatic retry: Disabled",
            "Automatic resume: Disabled",
            "Pipeline execution: Not requested",
        ]
    )
    message = "\n".join(lines)
    if supabase_usage is not None and report.message_units(message) > MAX_MESSAGE_UNITS:
        # Preserve the original bounded report if the optional section is too long.
        return format_local_budget_section(resources, github_billing)
    require(
        report.message_units(message) <= MAX_MESSAGE_UNITS,
        "Usage response exceeds Telegram message limit.",
    )
    return message


def send_manual_message(
    *,
    action,
    message,
    preferences,
    user_id,
    chat_id,
    authorized=False,
):

    if not manual_commands_authorized(
        authorized=authorized,
    ) or not c.administrator_matches(
        user_id=user_id,
        chat_id=chat_id,
    ):

        return c.ControlResult(
            status="BLOCKED",
            message="Manual command authorization failed.",
            action=action,
        )

    request_started = False

    try:

        require(
            type(preferences) is p.NotificationPreferenceStore,
            "Invalid notification preference store.",
        )

        if not preferences.snapshot().notifications_enabled:

            return c.ControlResult(
                status="UNCHANGED",
                message="Notification delivery is paused.",
                action=action,
            )

        payload = t.build_message_payload(
            chat_id,
            message,
        )

        if not manual_commands_authorized(
            authorized=authorized,
        ) or not c.administrator_matches(
            user_id=user_id,
            chat_id=chat_id,
        ):

            return c.ControlResult(
                status="BLOCKED",
                message="Manual command authorization revoked.",
                action=action,
            )

        if not preferences.snapshot().notifications_enabled:

            return c.ControlResult(
                status="UNCHANGED",
                message="Notification delivery is paused.",
                action=action,
            )

        request_started = True

        response = t.execute_request(
            t.TelegramMethod.SEND_MESSAGE,
            payload,
            authorized=True,
        )

        if response.status == "SUCCESS" and response.request_attempted is True:

            return c.ControlResult(
                status="APPLIED",
                message="Requested information delivered.",
                action=action,
                cloud_operation_performed=True,
            )

        if response.request_attempted is True:

            return c.ControlResult(
                status="CONTROL_UNCERTAIN",
                message="Message delivery requires manual review.",
                action=action,
                cloud_operation_performed=True,
            )

        return c.ControlResult(
            status="UNCHANGED",
            message="Message was not delivered.",
            action=action,
        )

    except Exception:

        return c.ControlResult(
            status=("CONTROL_UNCERTAIN" if request_started else "UNCHANGED"),
            message=(
                "Manual message delivery could not be confirmed."
                if request_started
                else "Manual message preparation failed."
            ),
            action=action,
        )


def execute_refresh_usage(
    *,
    preferences,
    user_id,
    chat_id,
    authorized=False,
):

    action = c.ControlAction.REFRESH_USAGE

    if not manual_commands_authorized(
        authorized=authorized,
    ) or not c.administrator_matches(
        user_id=user_id,
        chat_id=chat_id,
    ):

        return c.ControlResult(
            status="BLOCKED",
            message="Resource refresh is disabled.",
            action=action,
        )

    try:

        resources = rc.collect_local_budget_resources()

        from notifications.provider_resource_adapters import (
            read_github_billing_summary,
            read_supabase_usage_summary,
        )

        try:
            github_billing = read_github_billing_summary(
                now=datetime.now(timezone.utc),
            )
        except Exception:
            github_billing = None

        supabase_usage = read_supabase_usage_summary()
        message = format_local_budget_section(resources, github_billing, supabase_usage)

    except Exception:

        return c.ControlResult(
            status="UNCHANGED",
            message="Resource evidence could not be collected.",
            action=action,
        )

    return send_manual_message(
        action=action,
        message=message,
        preferences=preferences,
        user_id=user_id,
        chat_id=chat_id,
        authorized=authorized,
    )


def execute_daily_report(
    *,
    update_id,
    preferences,
    user_id,
    chat_id,
    authorized=False,
):

    action = c.ControlAction.DAILY_REPORT

    if not manual_commands_authorized(
        authorized=authorized,
    ) or not c.administrator_matches(
        user_id=user_id,
        chat_id=chat_id,
    ):

        return c.ControlResult(
            status="BLOCKED",
            message="Manual report delivery is disabled.",
            action=action,
        )

    try:

        request_id = build_manual_request_id(
            update_id=update_id,
            user_id=user_id,
            chat_id=chat_id,
        )

        measurement_date = completed_measurement_date()

        selection = drs.select_daily_report_artifacts(
            measurement_date=measurement_date,
        )

    except Exception:

        return c.ControlResult(
            status="UNCHANGED",
            message="Report evidence selection failed.",
            action=action,
        )

    if (
        selection["status"] != "SELECTED"
        or selection["relationship_verified"] is not True
    ):

        message = "\n".join(
            [
                "INDIA AIR QUALITY MONITOR",
                "",
                "DAILY REPORT — EVIDENCE UNAVAILABLE",
                "",
                f"Measurement date: {measurement_date}",
                f"Evidence status: {selection['status']}",
                f"Reason: {selection.get('reason')}",
                "",
                "Complete execution evidence is unavailable.",
                "Pipeline success cannot be confirmed.",
                "",
                "No pipeline execution was requested.",
                "Automatic retry: Disabled",
                "Automatic resume: Disabled",
            ]
        )

        return send_manual_message(
            action=action,
            message=message,
            preferences=preferences,
            user_id=user_id,
            chat_id=chat_id,
            authorized=authorized,
        )

    if not manual_commands_authorized(
        authorized=authorized,
    ) or not c.administrator_matches(
        user_id=user_id,
        chat_id=chat_id,
    ):

        return c.ControlResult(
            status="BLOCKED",
            message="Manual report authorization revoked.",
            action=action,
        )

    try:

        require(
            type(preferences) is p.NotificationPreferenceStore,
            "Invalid notification preference store.",
        )

        if not preferences.snapshot().notifications_enabled:

            return c.ControlResult(
                status="UNCHANGED",
                message="Notification delivery is paused.",
                action=action,
            )

    except Exception:

        return c.ControlResult(
            status="UNCHANGED",
            message="Notification preferences unavailable.",
            action=action,
        )

    try:

        delivery = drd.deliver_daily_report(
            measurement_date=measurement_date,
            daily_manifest_path=(selection["daily_manifest_path"]),
            execution_report_path=(selection["execution_report_path"]),
            delivery_mode="manual",
            manual_request_id=request_id,
            authorized=True,
        )

        status = delivery["status"]

        if delivery.get("manual_review_required") or status in (
            "UNCERTAIN",
            "PARTIAL",
            "OUTCOME_RECORDING_FAILED",
        ):

            return c.ControlResult(
                status="CONTROL_UNCERTAIN",
                message="Report delivery requires manual review.",
                action=action,
            )

        if status == "SENT":

            return c.ControlResult(
                status="APPLIED",
                message="Daily report delivered.",
                action=action,
                cloud_operation_performed=True,
            )

        if (
            status
            in (
                "BLOCKED",
                "SUPPRESSED",
                "DUPLICATE_BLOCKED",
                "PREPARATION_FAILED",
                "NOT_DELIVERED",
            )
            and delivery.get("request_attempts") == 0
        ):

            return c.ControlResult(
                status="UNCHANGED",
                message="Daily report was not delivered.",
                action=action,
            )

        return c.ControlResult(
            status="CONTROL_UNCERTAIN",
            message="Report outcome requires manual review.",
            action=action,
        )

    except Exception:

        return c.ControlResult(
            status="CONTROL_UNCERTAIN",
            message="Report delivery could not be confirmed.",
            action=action,
        )


def execute_manual_command(
    action,
    *,
    update_id,
    preferences,
    user_id,
    chat_id,
    authorized=False,
):

    validate_update_id(update_id)

    if action is c.ControlAction.REFRESH_USAGE:

        return execute_refresh_usage(
            preferences=preferences,
            user_id=user_id,
            chat_id=chat_id,
            authorized=authorized,
        )

    if action is c.ControlAction.DAILY_REPORT:

        return execute_daily_report(
            update_id=update_id,
            preferences=preferences,
            user_id=user_id,
            chat_id=chat_id,
            authorized=authorized,
        )

    raise ManualCommandError("Unsupported manual command.")
