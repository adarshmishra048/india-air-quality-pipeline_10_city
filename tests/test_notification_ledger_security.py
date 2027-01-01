"""Security regression tests for notification history."""

import os
import sqlite3
import stat

import pytest

from notifications.events import (
    EventType,
    create_event,
)

from notifications.ledger import (
    NotificationLedger,
    NotificationLedgerError,
)

from notifications.ledger_security import (
    LedgerSecurityError,
)


@pytest.fixture
def ledger(tmp_path):
    instance = NotificationLedger(tmp_path / "history.sqlite3")
    instance.initialize()
    return instance


def test_private_permissions(ledger):
    assert stat.S_IMODE(ledger.path.stat().st_mode) == 0o600


@pytest.mark.parametrize(
    "permissions",
    [0o644, 0o666, 0o777, 0o400],
)
def test_unsafe_permissions(
    ledger,
    permissions,
):
    ledger.path.chmod(permissions)

    try:
        with pytest.raises(LedgerSecurityError):
            ledger.snapshot()

    finally:
        ledger.path.chmod(0o600)


def test_symlink_rejected(ledger, tmp_path):
    link = tmp_path / "linked.sqlite3"
    link.symlink_to(ledger.path)

    with pytest.raises(LedgerSecurityError):
        NotificationLedger(link).snapshot()


def test_hardlink_rejected(ledger, tmp_path):
    link = tmp_path / "hardlink.sqlite3"

    os.link(ledger.path, link)

    with pytest.raises(LedgerSecurityError):
        ledger.snapshot()


def test_symlink_directory_rejected(
    ledger,
    tmp_path,
):
    link = tmp_path / "linked_directory"
    link.symlink_to(tmp_path, target_is_directory=True)

    with pytest.raises(LedgerSecurityError):
        NotificationLedger(link / ledger.path.name).snapshot()


def test_recursive_triggers_enabled(ledger):
    with ledger.transaction() as connection:
        assert connection.execute("PRAGMA recursive_triggers").fetchone()[0] == 1


def test_foreign_keys_enabled(ledger):
    with ledger.transaction() as connection:
        assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1


def test_replace_bypass_rejected(ledger):
    event = create_event(EventType.PIPELINE_STARTED)

    ledger.reserve(event)

    ledger.record_outcome(
        event,
        status="SENT",
        message_id=123,
    )

    before = ledger.snapshot()

    with pytest.raises(sqlite3.IntegrityError):
        with ledger.transaction() as connection:
            connection.execute(
                """
                INSERT OR REPLACE INTO outcomes
                VALUES (?, ?, ?, ?)
                """,
                (
                    event.event_id,
                    "FAILED",
                    None,
                    event.occurred_at_utc,
                ),
            )

    assert ledger.snapshot() == before


@pytest.mark.parametrize(
    "trigger",
    [
        "prevent_notifications_update",
        "prevent_notifications_delete",
        "prevent_outcomes_update",
        "prevent_outcomes_delete",
    ],
)
def test_missing_trigger_rejected(
    ledger,
    trigger,
):
    with sqlite3.connect(ledger.path) as connection:
        connection.execute(f"DROP TRIGGER {trigger}")

    with pytest.raises(LedgerSecurityError):
        ledger.snapshot()

    with pytest.raises(LedgerSecurityError):
        ledger.initialize()


def test_modified_trigger_rejected(ledger):
    with sqlite3.connect(ledger.path) as connection:
        connection.execute("DROP TRIGGER prevent_outcomes_delete")

        connection.execute("""
            CREATE TRIGGER prevent_outcomes_delete
            BEFORE DELETE ON outcomes
            BEGIN
                SELECT 1;
            END
        """)

    with pytest.raises(
        LedgerSecurityError,
        match="definition mismatch",
    ):
        ledger.snapshot()


def test_unexpected_table_rejected(ledger):
    with sqlite3.connect(ledger.path) as connection:
        connection.execute("CREATE TABLE unexpected (value TEXT)")

    with pytest.raises(LedgerSecurityError):
        ledger.snapshot()


def modify_stored_event(ledger, statement, parameters):
    """Simulate database tampering in an isolated fixture."""

    with sqlite3.connect(ledger.path) as connection:
        trigger_sql = connection.execute("""
            SELECT sql
            FROM sqlite_master
            WHERE name = 'prevent_notifications_update'
            """).fetchone()[0]

        connection.execute("DROP TRIGGER prevent_notifications_update")

        connection.execute(
            statement,
            parameters,
        )

        connection.execute(trigger_sql)


def test_corrupted_checksum_rejected(ledger):
    event = create_event(EventType.PIPELINE_STARTED)

    ledger.reserve(event)

    modify_stored_event(
        ledger,
        "UPDATE notifications SET event_sha256 = ?",
        ("0" * 64,),
    )

    with pytest.raises(
        NotificationLedgerError,
        match="checksum mismatch",
    ):
        ledger.snapshot()

    with pytest.raises(NotificationLedgerError):
        ledger.initialize()


def test_modified_event_payload_rejected(ledger):
    event = create_event(EventType.PIPELINE_STARTED)

    ledger.reserve(event)

    modify_stored_event(
        ledger,
        "UPDATE notifications SET stage = ?",
        ("extraction",),
    )

    with pytest.raises(
        NotificationLedgerError,
        match="checksum mismatch",
    ):
        ledger.snapshot()


def test_invalid_stored_event_type_rejected(ledger):
    event = create_event(EventType.PIPELINE_STARTED)

    ledger.reserve(event)

    modify_stored_event(
        ledger,
        "UPDATE notifications SET event_type = ?",
        ("invalid_event",),
    )

    with pytest.raises(
        NotificationLedgerError,
        match="Invalid stored notification event",
    ):
        ledger.snapshot()


def test_invalid_reservation_timestamp_rejected(
    ledger,
):
    event = create_event(EventType.PIPELINE_STARTED)

    ledger.reserve(event)

    modify_stored_event(
        ledger,
        "UPDATE notifications SET reserved_at_utc = ?",
        ("invalid-timestamp",),
    )

    with pytest.raises(NotificationLedgerError):
        ledger.snapshot()


def test_corruption_blocks_new_reservations(ledger):
    event = create_event(EventType.PIPELINE_STARTED)

    ledger.reserve(event)

    modify_stored_event(
        ledger,
        "UPDATE notifications SET event_sha256 = ?",
        ("0" * 64,),
    )

    new_event = create_event(EventType.PIPELINE_COMPLETED)

    with pytest.raises(NotificationLedgerError):
        ledger.reserve(new_event)


def test_valid_history_remains_readable(ledger):
    for event_type in EventType:
        event = create_event(event_type)

        assert ledger.reserve(event) is True

    assert ledger.snapshot()["event_count"] == len(EventType)
