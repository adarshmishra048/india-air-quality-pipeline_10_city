"""Authorization and command routing for Telegram controls."""

from __future__ import annotations

import os

from dataclasses import dataclass
from enum import StrEnum

from notifications.preferences import (
    NotificationPreferenceStore,
)

from notifications import pipeline_control as pc

# ==================================================
# CONFIGURATION
# ==================================================


LIVE_CONTROLS_READY = False

AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_CONTROLS_ENABLED"

ADMIN_USER_ENV = "TELEGRAM_ADMIN_USER_ID"

ADMIN_CHAT_ENV = "TELEGRAM_CHAT_ID"

MAX_TELEGRAM_ID = 2**63 - 1


class TelegramControlError(RuntimeError):
    """Raised when control validation fails."""


# ==================================================
# SUPPORTED ACTIONS
# ==================================================


class ControlAction(StrEnum):

    STOP_NOTIFICATIONS = "stop_notifications"

    RESUME_NOTIFICATIONS = "resume_notifications"

    REFRESH_USAGE = "refresh_usage"

    PIPELINE_STATUS = "pipeline_status"

    PAUSE_PIPELINE = "pause_pipeline"

    RESUME_PIPELINE = "resume_pipeline"

    DAILY_REPORT = "daily_report"


CONTROL_LABELS = {
    ControlAction.STOP_NOTIFICATIONS: "🔕 Stop notifications",
    ControlAction.RESUME_NOTIFICATIONS: "🔔 Resume notifications",
    ControlAction.REFRESH_USAGE: "🔄 Refresh usage",
    ControlAction.PIPELINE_STATUS: "📊 Pipeline status",
    ControlAction.PAUSE_PIPELINE: "⏸ Pause pipeline",
    ControlAction.RESUME_PIPELINE: "▶️ Resume pipeline",
    ControlAction.DAILY_REPORT: "📋 Daily report",
}


COMMAND_ACTIONS = {
    "/stop_notifications": ControlAction.STOP_NOTIFICATIONS,
    "/resume_notifications": ControlAction.RESUME_NOTIFICATIONS,
    "/refresh_usage": ControlAction.REFRESH_USAGE,
    "/pipeline_status": ControlAction.PIPELINE_STATUS,
    "/pause_pipeline": ControlAction.PAUSE_PIPELINE,
    "/resume_pipeline": ControlAction.RESUME_PIPELINE,
    "/daily_report": ControlAction.DAILY_REPORT,
}


CALLBACK_PREFIX = "iaq:v1:"


# ==================================================
# CONTROL RESULTS
# ==================================================


@dataclass(frozen=True, slots=True)
class ControlResult:

    status: str

    message: str

    action: ControlAction | None = None

    state_changed: bool = False

    cloud_operation_performed: bool = False

    pipeline_started: bool = False

    automatic_retry_enabled: bool = False

    automatic_resume_enabled: bool = False

    automatic_resend_enabled: bool = False


# ==================================================
# VALIDATION
# ==================================================


def require(condition, message):

    if not condition:

        raise TelegramControlError(message)


def validate_telegram_id(
    value,
    *,
    allow_negative=False,
):

    require(
        type(value) is int,
        "Invalid Telegram identifier type.",
    )

    require(
        value != 0,
        "Telegram identifier cannot be zero.",
    )

    require(
        abs(value) <= MAX_TELEGRAM_ID,
        "Telegram identifier exceeds supported range.",
    )

    if not allow_negative:

        require(
            value > 0,
            "Telegram user identifier must be positive.",
        )

    return value


def parse_configured_id(
    value,
    *,
    allow_negative=False,
):

    require(
        type(value) is str and bool(value),
        "Telegram identifier is not configured.",
    )

    try:

        parsed = int(value)

    except (ValueError, OverflowError):

        raise TelegramControlError("Invalid configured Telegram identifier.") from None

    require(
        str(parsed) == value,
        "Noncanonical Telegram identifier.",
    )

    return validate_telegram_id(
        parsed,
        allow_negative=allow_negative,
    )


def validate_action(action):

    require(
        type(action) is ControlAction,
        "Unsupported Telegram control action.",
    )

    return action


# ==================================================
# AUTHORIZATION
# ==================================================


def controls_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_CONTROLS_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


def administrator_matches(
    *,
    user_id,
    chat_id,
):

    try:

        user_id = validate_telegram_id(user_id)

        chat_id = validate_telegram_id(
            chat_id,
            allow_negative=True,
        )

        configured_user = parse_configured_id(os.environ.get(ADMIN_USER_ENV))

        configured_chat = parse_configured_id(
            os.environ.get(ADMIN_CHAT_ENV),
            allow_negative=True,
        )

    except TelegramControlError:

        return False

    return user_id == configured_user and chat_id == configured_chat


# ==================================================
# COMMAND AND CALLBACK PARSING
# ==================================================


def parse_command(command):

    require(
        type(command) is str,
        "Invalid Telegram command.",
    )

    require(
        command in COMMAND_ACTIONS,
        "Unsupported Telegram command.",
    )

    return COMMAND_ACTIONS[command]


def build_callback_data(action):

    action = validate_action(action)

    value = CALLBACK_PREFIX + action.value

    require(
        1 <= len(value.encode("utf-8")) <= 64,
        "Invalid Telegram callback data length.",
    )

    return value


def parse_callback_data(value):

    require(
        type(value) is str,
        "Invalid Telegram callback data.",
    )

    require(
        1 <= len(value.encode("utf-8")) <= 64,
        "Invalid Telegram callback data length.",
    )

    require(
        value.startswith(CALLBACK_PREFIX),
        "Unsupported Telegram callback namespace.",
    )

    action_name = value[len(CALLBACK_PREFIX) :]

    try:

        action = ControlAction(action_name)

    except ValueError:

        raise TelegramControlError("Unsupported Telegram callback action.") from None

    require(
        build_callback_data(action) == value,
        "Noncanonical Telegram callback data.",
    )

    return action


# ==================================================
# INLINE KEYBOARD
# ==================================================


def build_control_keyboard():

    rows = (
        (
            ControlAction.STOP_NOTIFICATIONS,
            ControlAction.RESUME_NOTIFICATIONS,
        ),
        (
            ControlAction.REFRESH_USAGE,
            ControlAction.PIPELINE_STATUS,
        ),
        (
            ControlAction.PAUSE_PIPELINE,
            ControlAction.RESUME_PIPELINE,
        ),
        (ControlAction.DAILY_REPORT,),
    )

    return [
        [
            {
                "text": CONTROL_LABELS[action],
                "callback_data": build_callback_data(action),
            }
            for action in row
        ]
        for row in rows
    ]


# ==================================================
# OFFLINE CONTROL PREVIEW
# ==================================================


def preview_control(action):

    action = validate_action(action)

    messages = {
        ControlAction.STOP_NOTIFICATIONS: (
            "Disable future notification delivery. "
            "Resource monitoring and budget protection "
            "remain independent."
        ),
        ControlAction.RESUME_NOTIFICATIONS: (
            "Enable future notification delivery. "
            "Previously suppressed messages will not "
            "be automatically resent."
        ),
        ControlAction.REFRESH_USAGE: (
            "Request current resource usage evidence. "
            "Provider collection requires a separate "
            "authorized operation."
        ),
        ControlAction.PIPELINE_STATUS: ("Request the latest verified pipeline status."),
        ControlAction.PAUSE_PIPELINE: (
            "Block new pipeline executions. "
            "This does not cancel an active execution."
        ),
        ControlAction.RESUME_PIPELINE: (
            "Permit eligible future executions. "
            "Existing budget and execution safety "
            "restrictions remain applicable."
        ),
        ControlAction.DAILY_REPORT: (
            "Request the latest available daily report. "
            "This does not start a new extraction."
        ),
    }

    return ControlResult(
        status="PREVIEW",
        message=messages[action],
        action=action,
    )


# ==================================================
# NOTIFICATION PREFERENCE CONTROLS
# ==================================================


def execute_notification_control(
    action,
    *,
    preferences,
    user_id,
    chat_id,
    authorized=False,
):

    action = validate_action(action)

    if not controls_authorized(authorized=authorized):

        return ControlResult(
            status="BLOCKED",
            message="Live Telegram controls are disabled.",
            action=action,
        )

    if not administrator_matches(
        user_id=user_id,
        chat_id=chat_id,
    ):

        return ControlResult(
            status="UNAUTHORIZED",
            message="Control authorization failed.",
            action=action,
        )

    if action in (
        ControlAction.PAUSE_PIPELINE,
        ControlAction.RESUME_PIPELINE,
        ControlAction.PIPELINE_STATUS,
    ):

        return execute_pipeline_control(
            action,
            user_id=user_id,
            chat_id=chat_id,
            authorized=authorized,
        )

    if action not in (
        ControlAction.STOP_NOTIFICATIONS,
        ControlAction.RESUME_NOTIFICATIONS,
    ):

        return ControlResult(
            status="NOT_IMPLEMENTED",
            message="This control is not connected yet.",
            action=action,
        )

    if type(preferences) is not NotificationPreferenceStore:

        return ControlResult(
            status="PREFERENCE_ERROR",
            message="Invalid notification preference store.",
            action=action,
        )

    enabled = action is ControlAction.RESUME_NOTIFICATIONS

    try:

        before = preferences.snapshot()

        if not controls_authorized(authorized=authorized) or not administrator_matches(
            user_id=user_id,
            chat_id=chat_id,
        ):

            return ControlResult(
                status="BLOCKED",
                message="Control authorization was revoked.",
                action=action,
            )

        after = preferences.set_notifications(
            enabled,
            authorized=True,
        )

        require(
            after.notifications_enabled is enabled,
            "Notification preference mismatch.",
        )

        require(
            after.budget_protection_enabled is True,
            "Budget protection invariant failed.",
        )

        require(
            after.resource_monitoring_enabled is True,
            "Resource monitoring invariant failed.",
        )

        require(
            after.automatic_resend_enabled is False,
            "Automatic resend invariant failed.",
        )

    except Exception:

        return ControlResult(
            status="PREFERENCE_ERROR",
            message=(
                "Preference update could not be confirmed. "
                "Inspect the current preference state."
            ),
            action=action,
        )

    changed = after.revision != before.revision

    if enabled:

        message = (
            "Notifications enabled for future events. "
            "No automatic resend or pipeline restart."
        )

    else:

        message = (
            "Automatic notification delivery disabled. "
            "Resource monitoring and budget protection remain enabled. "
            "Authorized control confirmations may still be sent."
        )

    return ControlResult(
        status="APPLIED" if changed else "UNCHANGED",
        message=message,
        action=action,
        state_changed=changed,
    )


# ==================================================
# PERSISTENT PIPELINE EXECUTION CONTROLS
# ==================================================


def execute_pipeline_control(
    action,
    *,
    user_id,
    chat_id,
    authorized=False,
    store=None,
):

    action = validate_action(action)

    require(
        action
        in (
            ControlAction.PAUSE_PIPELINE,
            ControlAction.RESUME_PIPELINE,
            ControlAction.PIPELINE_STATUS,
        ),
        "Unsupported pipeline control action.",
    )

    def authorization_guard():

        return (
            controls_authorized(authorized=authorized)
            and pc.controls_authorized(authorized=authorized)
            and administrator_matches(
                user_id=user_id,
                chat_id=chat_id,
            )
        )

    if not controls_authorized(authorized=authorized):

        return ControlResult(
            status="BLOCKED",
            message="Live Telegram controls are disabled.",
            action=action,
        )

    if not administrator_matches(
        user_id=user_id,
        chat_id=chat_id,
    ):

        return ControlResult(
            status="UNAUTHORIZED",
            message="Control authorization failed.",
            action=action,
        )

    if not pc.controls_authorized(authorized=authorized):

        return ControlResult(
            status="NOT_IMPLEMENTED",
            message="Pipeline execution controls are disabled.",
            action=action,
        )

    if store is None:

        store = pc.PipelineControlStore()

    if type(store) is not pc.PipelineControlStore:

        return ControlResult(
            status="PIPELINE_CONTROL_ERROR",
            message="Invalid pipeline control store.",
            action=action,
        )

    try:

        if action is ControlAction.PIPELINE_STATUS:

            state = store.snapshot()

            if not authorization_guard():

                return ControlResult(
                    status="BLOCKED",
                    message="Control authorization was revoked.",
                    action=action,
                )

            label = "PAUSED" if state.paused else "UNPAUSED"

            return ControlResult(
                status="UNCHANGED",
                message=(
                    f"Pipeline control state: {label}. "
                    f"Revision: {state.revision}. "
                    "This does not confirm active job status."
                ),
                action=action,
            )

        paused = action is ControlAction.PAUSE_PIPELINE

        change = store.set_paused(
            paused,
            authorized=True,
            authorization_guard=authorization_guard,
        )

        require(
            change.after.paused is paused,
            "Pipeline pause state mismatch.",
        )

        require(
            change.after.automatic_resume_enabled is False,
            "Automatic resume invariant failed.",
        )

        require(
            change.after.automatic_cancellation_enabled is False,
            "Automatic cancellation invariant failed.",
        )

        require(
            change.after.budget_protection_enabled is True,
            "Budget protection invariant failed.",
        )

        require(
            change.after.resource_monitoring_enabled is True,
            "Resource monitoring invariant failed.",
        )

    except Exception:

        return ControlResult(
            status="PIPELINE_CONTROL_ERROR",
            message=(
                "Pipeline control outcome could not be confirmed. "
                "Inspect the persistent control state."
            ),
            action=action,
        )

    if paused:

        message = "Pipeline pause state enabled. " "No active job was cancelled."

    else:

        message = (
            "Pipeline pause state cleared. "
            "No execution was started. "
            "Existing safety restrictions remain applicable."
        )

    return ControlResult(
        status=("APPLIED" if change.state_changed else "UNCHANGED"),
        message=message,
        action=action,
        state_changed=change.state_changed,
    )
