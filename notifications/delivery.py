"""Preference-aware notification delivery."""

from notifications import dispatcher

from notifications.dispatcher import DispatchResult

from notifications.preferences import (
    NotificationPreferenceStore,
)

from notifications.ledger import (
    NotificationLedger,
)


def deliver_event(
    event,
    *,
    ledger,
    preferences,
    authorized=False,
):
    """Deliver a notification only when permitted."""

    if not dispatcher.notifications_authorized(authorized=authorized):
        return DispatchResult(status="DISABLED")

    if type(ledger) is not NotificationLedger:
        return DispatchResult(status="INVALID_LEDGER")

    if type(preferences) is not NotificationPreferenceStore:
        return DispatchResult(status="INVALID_PREFERENCES")

    try:
        current = preferences.snapshot()

    except Exception:
        return DispatchResult(status="PREFERENCE_ERROR")

    if current.notifications_enabled is not True:
        return DispatchResult(status="SUPPRESSED")

    def delivery_allowed():

        current = preferences.snapshot()

        return current.notifications_enabled is True

    return dispatcher.dispatch_event(
        event,
        ledger=ledger,
        authorized=authorized,
        delivery_guard=delivery_allowed,
    )
