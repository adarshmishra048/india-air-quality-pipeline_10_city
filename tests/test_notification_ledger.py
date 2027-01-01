"""Offline validation tests for notification history."""

import sqlite3

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

import pytest

from notifications.events import (
    EventType,
    create_event,
)

from notifications.ledger import (
    NotificationLedger,
    NotificationLedgerError,
    event_checksum,
    event_payload,
)


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "history.sqlite3"

    instance = NotificationLedger(path)
    instance.initialize()

    return instance


@pytest.fixture
def event():
    return create_event(EventType.PIPELINE_STARTED)


# ==================================================
# INITIALIZATION
# ==================================================


def test_initialization(ledger):
    snapshot = ledger.snapshot()

    assert snapshot["schema_version"] == 1
    assert snapshot["event_count"] == 0
    assert snapshot["events"] == []

    assert snapshot["counts"] == {
        "RESERVED": 0,
        "SENT": 0,
        "FAILED": 0,
        "UNCERTAIN": 0,
    }


def test_repeated_initialization(ledger, event):
    ledger.reserve(event)

    before = ledger.snapshot()

    ledger.initialize()
    ledger.initialize()

    assert ledger.snapshot() == before


def test_missing_database(tmp_path, event):
    path = tmp_path / "missing.sqlite3"
    instance = NotificationLedger(path)

    with pytest.raises(NotificationLedgerError):
        instance.reserve(event)

    assert not path.exists()


def test_unsupported_schema(tmp_path):
    path = tmp_path / "history.sqlite3"

    with sqlite3.connect(path) as connection:
        connection.execute("PRAGMA user_version = 99")

    path.chmod(0o600)

    instance = NotificationLedger(path)

    with pytest.raises(NotificationLedgerError):
        instance.initialize()

    with pytest.raises(NotificationLedgerError):
        instance.snapshot()


def test_unexpected_existing_database(tmp_path):
    path = tmp_path / "history.sqlite3"

    with sqlite3.connect(path) as connection:
        connection.execute("CREATE TABLE unexpected (value TEXT)")

    path.chmod(0o600)

    instance = NotificationLedger(path)

    with pytest.raises(NotificationLedgerError):
        instance.initialize()


# ==================================================
# EVENT CHECKSUMS
# ==================================================


def test_checksum_is_deterministic(event):
    first = event_checksum(event)
    second = event_checksum(event)

    assert first == second
    assert len(first) == 64


def test_checksum_changes_with_event(event):
    updated = replace(
        event,
        stage="extraction",
    )

    assert event_checksum(event) != event_checksum(updated)


def test_event_payload_fields(event):
    payload = event_payload(event)

    assert set(payload) == {
        "event_id",
        "event_type",
        "occurred_at_utc",
        "stage",
        "reason_code",
    }


@pytest.mark.parametrize(
    "invalid_event",
    [None, True, 123, "", [], {}],
)
def test_invalid_event_payload(invalid_event):
    with pytest.raises(NotificationLedgerError):
        event_payload(invalid_event)


# ==================================================
# RESERVATION AND DEDUPLICATION
# ==================================================


def test_reserve_event(ledger, event):
    assert ledger.reserve(event) is True

    snapshot = ledger.snapshot()

    assert snapshot["event_count"] == 1
    assert snapshot["counts"]["RESERVED"] == 1

    stored = snapshot["events"][0]

    assert stored["event_id"] == event.event_id
    assert stored["event_sha256"] == event_checksum(event)
    assert stored["status"] == "RESERVED"
    assert stored["message_id"] is None
    assert stored["completed_at_utc"] is None


def test_duplicate_reservation(ledger, event):
    assert ledger.reserve(event) is True

    before = ledger.snapshot()

    for _ in range(10):
        assert ledger.reserve(event) is False

    assert ledger.snapshot() == before


def test_same_id_different_payload(ledger, event):
    ledger.reserve(event)

    modified = replace(
        event,
        stage="extraction",
    )

    before = ledger.snapshot()

    with pytest.raises(
        NotificationLedgerError,
        match="checksum mismatch",
    ):
        ledger.reserve(modified)

    assert ledger.snapshot() == before


@pytest.mark.parametrize("event_type", list(EventType))
def test_reserve_every_event_type(
    ledger,
    event_type,
):
    event = create_event(event_type)

    assert ledger.reserve(event) is True

    stored = ledger.snapshot()["events"][0]

    assert stored["event_type"] == event_type.value


# ==================================================
# DELIVERY OUTCOMES
# ==================================================


@pytest.mark.parametrize(
    "status,message_id",
    [
        ("SENT", 123456789),
        ("FAILED", None),
        ("UNCERTAIN", None),
    ],
)
def test_valid_outcomes(
    ledger,
    event,
    status,
    message_id,
):
    ledger.reserve(event)

    ledger.record_outcome(
        event,
        status=status,
        message_id=message_id,
    )

    snapshot = ledger.snapshot()

    assert snapshot["counts"][status] == 1
    assert snapshot["counts"]["RESERVED"] == 0

    stored = snapshot["events"][0]

    assert stored["status"] == status
    assert stored["message_id"] == message_id
    assert stored["completed_at_utc"] is not None


@pytest.mark.parametrize(
    "status",
    [
        None,
        True,
        123,
        "",
        "sent",
        "RESERVED",
        "UNKNOWN",
        [],
        {},
    ],
)
def test_invalid_outcome(ledger, event, status):
    ledger.reserve(event)

    before = ledger.snapshot()

    with pytest.raises(NotificationLedgerError):
        ledger.record_outcome(
            event,
            status=status,
        )

    assert ledger.snapshot() == before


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
def test_invalid_message_id(
    ledger,
    event,
    message_id,
):
    ledger.reserve(event)

    before = ledger.snapshot()

    with pytest.raises(NotificationLedgerError):
        ledger.record_outcome(
            event,
            status="SENT",
            message_id=message_id,
        )

    assert ledger.snapshot() == before


@pytest.mark.parametrize(
    "status",
    ["FAILED", "UNCERTAIN"],
)
def test_non_sent_outcome_rejects_message_id(
    ledger,
    event,
    status,
):
    ledger.reserve(event)

    with pytest.raises(NotificationLedgerError):
        ledger.record_outcome(
            event,
            status=status,
            message_id=123,
        )


def test_outcome_without_reservation(ledger, event):
    with pytest.raises(
        NotificationLedgerError,
        match="reservation not found",
    ):
        ledger.record_outcome(
            event,
            status="SENT",
            message_id=123,
        )

    assert ledger.snapshot()["event_count"] == 0


def test_outcome_checksum_mismatch(ledger, event):
    ledger.reserve(event)

    modified = replace(
        event,
        stage="extraction",
    )

    with pytest.raises(
        NotificationLedgerError,
        match="checksum mismatch",
    ):
        ledger.record_outcome(
            modified,
            status="FAILED",
        )

    assert ledger.snapshot()["counts"]["RESERVED"] == 1


@pytest.mark.parametrize(
    "status,message_id",
    [
        ("SENT", 123),
        ("FAILED", None),
        ("UNCERTAIN", None),
    ],
)
def test_duplicate_outcome(
    ledger,
    event,
    status,
    message_id,
):
    ledger.reserve(event)

    ledger.record_outcome(
        event,
        status=status,
        message_id=message_id,
    )

    before = ledger.snapshot()

    with pytest.raises(NotificationLedgerError):
        ledger.record_outcome(
            event,
            status=status,
            message_id=message_id,
        )

    assert ledger.snapshot() == before


# ==================================================
# PERSISTENCE
# ==================================================


@pytest.mark.parametrize(
    "status",
    [
        "RESERVED",
        "SENT",
        "FAILED",
        "UNCERTAIN",
    ],
)
def test_restart_duplicate_protection(
    ledger,
    event,
    status,
):
    ledger.reserve(event)

    if status != "RESERVED":
        ledger.record_outcome(
            event,
            status=status,
            message_id=123 if status == "SENT" else None,
        )

    before = ledger.snapshot()

    reopened = NotificationLedger(ledger.path)
    reopened.initialize()

    assert reopened.snapshot() == before
    assert reopened.reserve(event) is False


def test_retry_and_resend_disabled(ledger):
    snapshot = ledger.snapshot()

    assert snapshot["automatic_retry_enabled"] is False
    assert snapshot["automatic_resend_enabled"] is False


# ==================================================
# IMMUTABILITY
# ==================================================


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE notifications SET stage = 'extraction'",
        "DELETE FROM notifications",
        "UPDATE outcomes SET status = 'FAILED'",
        "DELETE FROM outcomes",
    ],
)
def test_history_is_immutable(
    ledger,
    event,
    statement,
):
    ledger.reserve(event)

    ledger.record_outcome(
        event,
        status="SENT",
        message_id=123,
    )

    before = ledger.snapshot()

    with pytest.raises(sqlite3.IntegrityError):
        with ledger.transaction() as connection:
            connection.execute(statement)

    assert ledger.snapshot() == before


def test_transaction_rollback(ledger, event):
    ledger.reserve(event)

    before = ledger.snapshot()

    with pytest.raises(RuntimeError):
        with ledger.transaction() as connection:

            connection.execute(
                """
                INSERT INTO outcomes (
                    event_id,
                    status,
                    message_id,
                    completed_at_utc
                )
                VALUES (?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    "SENT",
                    123,
                    event.occurred_at_utc,
                ),
            )

            raise RuntimeError("Synthetic transaction interruption.")

    assert ledger.snapshot() == before


# ==================================================
# CONCURRENT ACCESS
# ==================================================


def test_concurrent_duplicate_reservations(
    ledger,
    event,
):
    workers = 8
    barrier = Barrier(workers)

    def reserve():
        instance = NotificationLedger(ledger.path)

        barrier.wait(timeout=10)

        return instance.reserve(event)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(reserve) for _ in range(workers)]

        results = [future.result(timeout=15) for future in futures]

    assert results.count(True) == 1
    assert results.count(False) == workers - 1

    assert ledger.snapshot()["event_count"] == 1


def test_concurrent_distinct_reservations(ledger):
    workers = 8
    barrier = Barrier(workers)

    events = [create_event(EventType.PIPELINE_STARTED) for _ in range(workers)]

    def reserve(event):
        instance = NotificationLedger(ledger.path)

        barrier.wait(timeout=10)

        return instance.reserve(event)

    with ThreadPoolExecutor(max_workers=workers) as executor:
        results = list(executor.map(reserve, events))

    assert all(result is True for result in results)
    assert ledger.snapshot()["event_count"] == workers


def test_concurrent_outcome_recording(
    ledger,
    event,
):
    ledger.reserve(event)

    workers = 8
    barrier = Barrier(workers)

    def record():
        instance = NotificationLedger(ledger.path)

        barrier.wait(timeout=10)

        try:
            instance.record_outcome(
                event,
                status="SENT",
                message_id=123,
            )

            return True

        except NotificationLedgerError as error:
            assert "already recorded" in str(error)
            return False

    with ThreadPoolExecutor(max_workers=workers) as executor:
        futures = [executor.submit(record) for _ in range(workers)]

        results = [future.result(timeout=15) for future in futures]

    assert results.count(True) == 1
    assert results.count(False) == workers - 1

    assert ledger.snapshot()["counts"]["SENT"] == 1


# ==================================================
# CREDENTIAL PROTECTION
# ==================================================


def test_credentials_not_persisted(
    ledger,
    event,
    monkeypatch,
):
    credentials = {
        "TELEGRAM_BOT_TOKEN": "synthetic-secret-token",
        "TELEGRAM_CHAT_ID": "synthetic-secret-chat",
        "OPENAQ_API_KEY": "synthetic-secret-openaq",
        "DATABRICKS_TOKEN": "synthetic-secret-databricks",
        "SUPABASE_S3_SECRET_ACCESS_KEY": "synthetic-secret-supabase",
    }

    for name, value in credentials.items():
        monkeypatch.setenv(name, value)

    ledger.reserve(event)

    ledger.record_outcome(
        event,
        status="SENT",
        message_id=123,
    )

    database_bytes = ledger.path.read_bytes()
    snapshot = str(ledger.snapshot())

    for value in credentials.values():
        assert value.encode() not in database_bytes
        assert value not in snapshot


# ==================================================
# OFFLINE SAFETY
# ==================================================


def test_ledger_operations_are_offline(
    ledger,
    event,
    monkeypatch,
):
    import socket
    import subprocess
    import requests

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

    ledger.reserve(event)

    ledger.record_outcome(
        event,
        status="SENT",
        message_id=123,
    )

    assert ledger.snapshot()["counts"]["SENT"] == 1
