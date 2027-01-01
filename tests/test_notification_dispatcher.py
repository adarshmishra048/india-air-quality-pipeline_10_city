"""Offline regression tests for notification dispatch."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError
from threading import Barrier
from unittest.mock import Mock

import pytest
import requests
import socket
import subprocess

from notifications import dispatcher as d

from notifications.events import (
    EventType,
    create_event,
)

from notifications.ledger import NotificationLedger

# ==================================================
# FIXTURES
# ==================================================


@pytest.fixture(autouse=True)
def offline_guard(monkeypatch):

    def forbidden(*args, **kwargs):
        pytest.fail("External operation attempted.")

    monkeypatch.setattr(socket.socket, "connect", forbidden)

    monkeypatch.setattr(socket.socket, "connect_ex", forbidden)

    monkeypatch.setattr(socket, "create_connection", forbidden)

    monkeypatch.setattr(subprocess, "Popen", forbidden)

    monkeypatch.setattr(requests.Session, "request", forbidden)


@pytest.fixture
def ledger(tmp_path):
    instance = NotificationLedger(tmp_path / "history.sqlite3")

    instance.initialize()

    return instance


@pytest.fixture
def event():
    return create_event(EventType.PIPELINE_STARTED)


@pytest.fixture
def enabled(monkeypatch):

    monkeypatch.setattr(
        d,
        "LIVE_DELIVERY_READY",
        True,
    )

    monkeypatch.setenv(
        d.AUTHORIZATION_ENV,
        "true",
    )


@pytest.fixture
def notifier(monkeypatch):
    instance = Mock()

    instance.send_message.return_value = 123456789

    factory = Mock(return_value=instance)

    monkeypatch.setattr(
        d,
        "TelegramNotifier",
        factory,
    )

    return factory, instance


# ==================================================
# AUTHORIZATION
# ==================================================


@pytest.mark.parametrize(
    "ready,environment,authorized,expected",
    [
        (False, "true", True, False),
        (True, "true", False, False),
        (True, "false", True, False),
        (True, "", True, False),
        (True, "TRUE", True, False),
        (True, "True", True, False),
        (True, "1", True, False),
        (True, "yes", True, False),
        (True, " true ", True, False),
        (True, "true", 1, False),
        (True, "true", "true", False),
        (True, "true", None, False),
        (True, "true", True, True),
    ],
)
def test_authorization_matrix(
    monkeypatch,
    ready,
    environment,
    authorized,
    expected,
):
    monkeypatch.setattr(d, "LIVE_DELIVERY_READY", ready)

    monkeypatch.setenv(d.AUTHORIZATION_ENV, environment)

    assert d.notifications_authorized(authorized=authorized) is expected


def test_missing_environment(
    monkeypatch,
):
    monkeypatch.setattr(d, "LIVE_DELIVERY_READY", True)

    monkeypatch.delenv(
        d.AUTHORIZATION_ENV,
        raising=False,
    )

    assert d.notifications_authorized(authorized=True) is False


def test_disabled_dispatch(
    ledger,
    event,
    notifier,
    monkeypatch,
):
    factory, client = notifier

    monkeypatch.setattr(d, "LIVE_DELIVERY_READY", False)

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "DISABLED"
    assert result.delivery_attempted is False

    factory.assert_not_called()
    client.send_message.assert_not_called()

    assert ledger.snapshot()["event_count"] == 0


# ==================================================
# SUCCESSFUL DELIVERY
# ==================================================


@pytest.mark.parametrize(
    "event_type",
    list(EventType),
)
def test_every_event_type(
    enabled,
    ledger,
    notifier,
    event_type,
):
    factory, client = notifier

    event = create_event(event_type)

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "SENT"
    assert result.delivery_attempted is True
    assert result.message_id == 123456789

    factory.assert_called_once()
    client.send_message.assert_called_once()

    snapshot = ledger.snapshot()

    assert snapshot["counts"]["SENT"] == 1
    assert snapshot["event_count"] == 1


def test_reservation_precedes_delivery(
    enabled,
    ledger,
    event,
    notifier,
):
    _, client = notifier

    def send(message):

        snapshot = ledger.snapshot()

        assert snapshot["counts"]["RESERVED"] == 1
        assert snapshot["counts"]["SENT"] == 0

        return 123

    client.send_message.side_effect = send

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "SENT"
    assert ledger.snapshot()["counts"]["SENT"] == 1


# ==================================================
# DUPLICATE PROTECTION
# ==================================================


def test_duplicate_delivery(
    enabled,
    ledger,
    event,
    notifier,
):
    _, client = notifier

    first = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert first.status == "SENT"

    for _ in range(10):

        result = d.dispatch_event(
            event,
            ledger=ledger,
            authorized=True,
        )

        assert result.status == "DUPLICATE_BLOCKED"
        assert result.delivery_attempted is False

    assert client.send_message.call_count == 1


def test_restart_duplicate_protection(
    enabled,
    ledger,
    event,
    notifier,
):
    _, client = notifier

    first = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert first.status == "SENT"

    reopened = NotificationLedger(ledger.path)

    result = d.dispatch_event(
        event,
        ledger=reopened,
        authorized=True,
    )

    assert result.status == "DUPLICATE_BLOCKED"
    assert client.send_message.call_count == 1


def test_existing_reservation_blocks_delivery(
    enabled,
    ledger,
    event,
    notifier,
):
    _, client = notifier

    assert ledger.reserve(event) is True

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "DUPLICATE_BLOCKED"

    client.send_message.assert_not_called()


# ==================================================
# INVALID INPUT
# ==================================================


@pytest.mark.parametrize(
    "invalid_ledger",
    [None, True, 123, "", [], {}],
)
def test_invalid_ledger(
    enabled,
    event,
    notifier,
    invalid_ledger,
):
    factory, client = notifier

    result = d.dispatch_event(
        event,
        ledger=invalid_ledger,
        authorized=True,
    )

    assert result.status == "INVALID_LEDGER"

    factory.assert_not_called()
    client.send_message.assert_not_called()


@pytest.mark.parametrize(
    "invalid_event",
    [None, True, 123, "", [], {}],
)
def test_invalid_event(
    enabled,
    ledger,
    notifier,
    invalid_event,
):
    factory, client = notifier

    result = d.dispatch_event(
        invalid_event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "PREPARATION_FAILED"

    factory.assert_not_called()
    client.send_message.assert_not_called()

    assert ledger.snapshot()["event_count"] == 0


# ==================================================
# PREPARATION AND LEDGER FAILURES
# ==================================================


def test_credential_failure(
    enabled,
    ledger,
    event,
    notifier,
):
    factory, client = notifier

    factory.side_effect = ValueError("Synthetic missing credentials.")

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "PREPARATION_FAILED"
    assert result.delivery_attempted is False

    client.send_message.assert_not_called()

    assert ledger.snapshot()["event_count"] == 0


def test_missing_ledger(
    enabled,
    tmp_path,
    event,
    notifier,
):
    _, client = notifier

    path = tmp_path / "missing.sqlite3"

    result = d.dispatch_event(
        event,
        ledger=NotificationLedger(path),
        authorized=True,
    )

    assert result.status == "LEDGER_ERROR"

    client.send_message.assert_not_called()

    assert not path.exists()


def test_reservation_failure(
    enabled,
    ledger,
    event,
    notifier,
    monkeypatch,
):
    _, client = notifier

    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic reservation failure.")

    monkeypatch.setattr(ledger, "reserve", fail)

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "LEDGER_ERROR"

    client.send_message.assert_not_called()


# ==================================================
# AUTHORIZATION REVOCATION
# ==================================================


def test_authorization_revoked_after_reservation(
    enabled,
    ledger,
    event,
    notifier,
    monkeypatch,
):
    _, client = notifier

    original_reserve = ledger.reserve

    def reserve_and_disable(event):

        result = original_reserve(event)

        monkeypatch.setenv(
            d.AUTHORIZATION_ENV,
            "false",
        )

        return result

    monkeypatch.setattr(
        ledger,
        "reserve",
        reserve_and_disable,
    )

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "AUTHORIZATION_REVOKED"
    assert result.delivery_attempted is False

    client.send_message.assert_not_called()

    assert ledger.snapshot()["counts"]["FAILED"] == 1


# ==================================================
# UNCERTAIN DELIVERY
# ==================================================


@pytest.mark.parametrize(
    "exception",
    [
        RuntimeError("Synthetic failure."),
        TimeoutError("Synthetic timeout."),
        requests.Timeout("Synthetic timeout."),
        requests.ConnectionError("Synthetic connection failure."),
    ],
)
def test_transport_failure(
    enabled,
    ledger,
    event,
    notifier,
    exception,
):
    _, client = notifier

    client.send_message.side_effect = exception

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "UNCERTAIN"
    assert result.delivery_attempted is True

    assert ledger.snapshot()["counts"]["UNCERTAIN"] == 1

    repeated = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert repeated.status == "DUPLICATE_BLOCKED"

    assert client.send_message.call_count == 1


@pytest.mark.parametrize(
    "message_id",
    [
        None,
        True,
        False,
        0,
        -1,
        1.5,
        "123",
        "",
        [],
        {},
        2**63,
    ],
)
def test_invalid_delivery_message_id(
    enabled,
    ledger,
    event,
    notifier,
    message_id,
):
    _, client = notifier

    client.send_message.return_value = message_id

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "UNCERTAIN"
    assert result.delivery_attempted is True

    assert ledger.snapshot()["counts"]["UNCERTAIN"] == 1

    assert client.send_message.call_count == 1


# ==================================================
# OUTCOME RECORDING FAILURE
# ==================================================


@pytest.mark.parametrize(
    "transport_failure",
    [False, True],
)
def test_outcome_recording_failure(
    enabled,
    ledger,
    event,
    notifier,
    monkeypatch,
    transport_failure,
):
    _, client = notifier

    if transport_failure:
        client.send_message.side_effect = RuntimeError("Synthetic transport failure.")

    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic outcome recording failure.")

    monkeypatch.setattr(
        ledger,
        "record_outcome",
        fail,
    )

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "OUTCOME_RECORDING_FAILED"
    assert result.delivery_attempted is True

    assert ledger.snapshot()["counts"]["RESERVED"] == 1

    repeated = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert repeated.status == "DUPLICATE_BLOCKED"

    assert client.send_message.call_count == 1


# ==================================================
# CONCURRENT DISPATCH
# ==================================================


def test_concurrent_duplicate_dispatch(
    enabled,
    ledger,
    event,
    notifier,
):
    _, client = notifier

    workers = 8
    barrier = Barrier(workers)

    def dispatch():

        barrier.wait(timeout=10)

        return d.dispatch_event(
            event,
            ledger=NotificationLedger(ledger.path),
            authorized=True,
        )

    with ThreadPoolExecutor(max_workers=workers) as executor:

        futures = [executor.submit(dispatch) for _ in range(workers)]

        results = [future.result(timeout=15) for future in futures]

    statuses = [result.status for result in results]

    assert statuses.count("SENT") == 1

    assert statuses.count("DUPLICATE_BLOCKED") == workers - 1

    assert client.send_message.call_count == 1

    assert ledger.snapshot()["event_count"] == 1


# ==================================================
# RESULT SAFETY
# ==================================================


def test_result_is_immutable():

    result = d.DispatchResult(status="DISABLED")

    with pytest.raises(FrozenInstanceError):
        result.status = "SENT"


def test_retry_and_resend_disabled():

    result = d.DispatchResult(status="UNCERTAIN")

    assert result.automatic_retry_enabled is False
    assert result.automatic_resend_enabled is False


def test_exception_secrets_not_exposed(
    enabled,
    ledger,
    event,
    notifier,
):
    _, client = notifier

    secret = "synthetic-private-token"

    client.send_message.side_effect = RuntimeError(secret)

    result = d.dispatch_event(
        event,
        ledger=ledger,
        authorized=True,
    )

    assert result.status == "UNCERTAIN"

    assert secret not in repr(result)
    assert secret not in str(ledger.snapshot())
    assert secret.encode() not in ledger.path.read_bytes()
