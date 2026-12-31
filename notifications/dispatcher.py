"""Explicitly authorized, duplicate-protected Telegram delivery."""

import os

from dataclasses import dataclass

from notifications.events import format_event

from notifications.ledger import NotificationLedger

from telegram_notifier import TelegramNotifier

AUTHORIZATION_ENV = "PIPELINE_TELEGRAM_ENABLED"

LIVE_DELIVERY_READY = False


@dataclass(frozen=True)
class DispatchResult:
    """Credential-free notification delivery result."""

    status: str
    delivery_attempted: bool = False
    message_id: int | None = None
    automatic_retry_enabled: bool = False
    automatic_resend_enabled: bool = False


def notifications_authorized(*, authorized=False):
    """Require all notification delivery interlocks."""

    return (
        authorized is True
        and LIVE_DELIVERY_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


def dispatch_event(
    event,
    *,
    ledger,
    authorized=False,
    delivery_guard=None,
):
    """Attempt one notification without interrupting the pipeline."""

    # ==================================================
    # AUTHORIZATION
    # ==================================================

    if not notifications_authorized(authorized=authorized):
        return DispatchResult(status="DISABLED")

    if delivery_guard is not None:

        if not callable(delivery_guard):
            return DispatchResult(
                status="INVALID_DELIVERY_GUARD"
            )

        try:
            allowed = delivery_guard()

        except Exception:
            return DispatchResult(
                status="PREFERENCE_ERROR"
            )

        if allowed is not True:
            return DispatchResult(
                status="SUPPRESSED"
            )

    if type(ledger) is not NotificationLedger:
        return DispatchResult(status="INVALID_LEDGER")

    # ==================================================
    # LOCAL VALIDATION
    # ==================================================

    try:
        message = format_event(event)

        notifier = TelegramNotifier()

    except Exception:
        return DispatchResult(status="PREPARATION_FAILED")

    # ==================================================
    # PERSISTENT DELIVERY RESERVATION
    # ==================================================

    try:
        reserved = ledger.reserve(event)

    except Exception:
        return DispatchResult(status="LEDGER_ERROR")

    if reserved is not True:
        return DispatchResult(status="DUPLICATE_BLOCKED")

    # ==================================================
    # RECHECK AUTHORIZATION
    # ==================================================

    if not notifications_authorized(authorized=authorized):
        try:
            ledger.record_outcome(
                event,
                status="FAILED",
            )

        except Exception:
            return DispatchResult(status="OUTCOME_RECORDING_FAILED")

        return DispatchResult(status="AUTHORIZATION_REVOKED")

    # ==================================================
    # SINGLE DELIVERY ATTEMPT
    # ==================================================

    if delivery_guard is not None:

        try:
            allowed = delivery_guard()

            blocked_status = "SUPPRESSED"

        except Exception:
            allowed = False

            blocked_status = "PREFERENCE_ERROR"

        if allowed is not True:

            try:
                ledger.record_outcome(
                    event,
                    status="FAILED",
                )

            except Exception:
                return DispatchResult(
                    status="OUTCOME_RECORDING_FAILED"
                )

            return DispatchResult(
                status=blocked_status
            )

    if not notifications_authorized(
        authorized=authorized
    ):

        try:
            ledger.record_outcome(
                event,
                status="FAILED",
            )

        except Exception:
            return DispatchResult(
                status="OUTCOME_RECORDING_FAILED"
            )

        return DispatchResult(
            status="AUTHORIZATION_REVOKED"
        )

    try:
        message_id = notifier.send_message(message)

        if type(message_id) is not int or not 0 < message_id <= 2**63 - 1:
            raise ValueError("Invalid delivery message ID.")

    except Exception:
        # A transport failure does not prove that
        # Telegram rejected or never received the message.

        try:
            ledger.record_outcome(
                event,
                status="UNCERTAIN",
            )

        except Exception:
            return DispatchResult(
                status="OUTCOME_RECORDING_FAILED",
                delivery_attempted=True,
            )

        return DispatchResult(
            status="UNCERTAIN",
            delivery_attempted=True,
        )

    # ==================================================
    # PERSIST SUCCESSFUL DELIVERY EVIDENCE
    # ==================================================

    try:
        ledger.record_outcome(
            event,
            status="SENT",
            message_id=message_id,
        )

    except Exception:
        # Preserve the existing reservation.
        # Never automatically resend.

        return DispatchResult(
            status="OUTCOME_RECORDING_FAILED",
            delivery_attempted=True,
            message_id=message_id,
        )

    return DispatchResult(
        status="SENT",
        delivery_attempted=True,
        message_id=message_id,
    )
