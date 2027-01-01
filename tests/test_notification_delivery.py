"""Offline preference-aware delivery tests."""

import socket
import subprocess

from unittest.mock import Mock

import pytest
import requests

from notifications import dispatcher as d

from notifications.delivery import deliver_event

from notifications.events import (
    EventType,
    create_event,
)

from notifications.ledger import (
    NotificationLedger,
)

from notifications.preferences import (
    NotificationPreferenceStore,
)


@pytest.fixture(autouse=True)
def offline_guard(monkeypatch):

    def forbidden(*args, **kwargs):
        pytest.fail("External operation attempted.")

    monkeypatch.setattr(
        socket.socket,
        "connect",
        forbidden,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        forbidden,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        forbidden,
    )

    monkeypatch.setattr(
        subprocess,
        "Popen",
        forbidden,
    )

    monkeypatch.setattr(
        requests.Session,
        "request",
        forbidden,
    )


@pytest.fixture
def context(tmp_path, monkeypatch):

    ledger = NotificationLedger(tmp_path / "history.sqlite3")

    ledger.initialize()

    preferences = NotificationPreferenceStore(tmp_path / "preferences.sqlite3")

    preferences.initialize()

    notifier = Mock()

    notifier.send_message.return_value = 123

    factory = Mock(return_value=notifier)

    monkeypatch.setattr(
        d,
        "TelegramNotifier",
        factory,
    )

    monkeypatch.setattr(
        d,
        "LIVE_DELIVERY_READY",
        True,
    )

    monkeypatch.setenv(
        d.AUTHORIZATION_ENV,
        "true",
    )

    return ledger, preferences, factory, notifier


def test_enabled_delivery(context):

    ledger, preferences, factory, notifier = context

    event = create_event(EventType.PIPELINE_STARTED)

    result = deliver_event(
        event,
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert result.status == "SENT"

    notifier.send_message.assert_called_once()


@pytest.mark.parametrize(
    "event_type",
    list(EventType),
)
def test_paused_delivery(
    context,
    event_type,
):

    ledger, preferences, factory, notifier = context

    preferences.set_notifications(
        False,
        authorized=True,
    )

    result = deliver_event(
        create_event(event_type),
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert result.status == "SUPPRESSED"
    assert result.delivery_attempted is False

    factory.assert_not_called()

    notifier.send_message.assert_not_called()

    assert ledger.snapshot()["event_count"] == 0


def test_resume_delivers_new_event(context):

    ledger, preferences, factory, notifier = context

    preferences.set_notifications(
        False,
        authorized=True,
    )

    old_event = create_event(EventType.PIPELINE_STARTED)

    stopped = deliver_event(
        old_event,
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert stopped.status == "SUPPRESSED"

    preferences.set_notifications(
        True,
        authorized=True,
    )

    notifier.send_message.assert_not_called()

    new_event = create_event(EventType.PIPELINE_COMPLETED)

    resumed = deliver_event(
        new_event,
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert resumed.status == "SENT"

    notifier.send_message.assert_called_once()

    assert ledger.snapshot()["event_count"] == 1


def test_preference_failure_blocks_delivery(
    context,
    monkeypatch,
):

    ledger, preferences, factory, notifier = context

    def fail():
        raise RuntimeError("Synthetic preference failure.")

    monkeypatch.setattr(
        preferences,
        "snapshot",
        fail,
    )

    result = deliver_event(
        create_event(EventType.PIPELINE_STARTED),
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert result.status == "PREFERENCE_ERROR"

    factory.assert_not_called()

    notifier.send_message.assert_not_called()


def test_pause_after_reservation(
    context,
    monkeypatch,
):

    ledger, preferences, factory, notifier = context

    original_reserve = ledger.reserve

    def reserve(event):

        result = original_reserve(event)

        preferences.set_notifications(
            False,
            authorized=True,
        )

        return result

    monkeypatch.setattr(
        ledger,
        "reserve",
        reserve,
    )

    event = create_event(EventType.PIPELINE_STARTED)

    result = deliver_event(
        event,
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert result.status == "SUPPRESSED"
    assert result.delivery_attempted is False

    notifier.send_message.assert_not_called()

    assert ledger.snapshot()["counts"]["FAILED"] == 1

    preferences.set_notifications(
        True,
        authorized=True,
    )

    repeated = deliver_event(
        event,
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert repeated.status == "DUPLICATE_BLOCKED"

    notifier.send_message.assert_not_called()


def test_resume_cannot_bypass_interlock(
    context,
    monkeypatch,
):

    ledger, preferences, factory, notifier = context

    monkeypatch.setattr(
        d,
        "LIVE_DELIVERY_READY",
        False,
    )

    preferences.set_notifications(
        True,
        authorized=True,
    )

    result = deliver_event(
        create_event(EventType.PIPELINE_STARTED),
        ledger=ledger,
        preferences=preferences,
        authorized=True,
    )

    assert result.status == "DISABLED"

    factory.assert_not_called()


@pytest.mark.parametrize(
    "invalid",
    [None, True, 123, "", [], {}],
)
def test_invalid_preference_store(
    context,
    invalid,
):

    ledger, preferences, factory, notifier = context

    result = deliver_event(
        create_event(EventType.PIPELINE_STARTED),
        ledger=ledger,
        preferences=invalid,
        authorized=True,
    )

    assert result.status == "INVALID_PREFERENCES"

    factory.assert_not_called()
