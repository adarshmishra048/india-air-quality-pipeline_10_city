"""Offline tests for persistent notification preferences."""

import sqlite3
import stat

from concurrent.futures import ThreadPoolExecutor
from dataclasses import FrozenInstanceError

import pytest

from notifications.preferences import (
    NotificationPreferenceStore,
    NotificationPreferenceError,
)

from notifications.ledger_security import (
    LedgerSecurityError,
)


@pytest.fixture
def store(tmp_path):

    instance = NotificationPreferenceStore(tmp_path / "preferences.sqlite3")

    instance.initialize()

    return instance


def test_defaults(store):

    result = store.snapshot()

    assert result.notifications_enabled is True
    assert result.revision == 0


def test_private_permissions(store):

    assert stat.S_IMODE(store.path.stat().st_mode) == 0o600


def test_stop_and_resume(store):

    stopped = store.set_notifications(
        False,
        authorized=True,
    )

    assert stopped.notifications_enabled is False
    assert stopped.revision == 1

    resumed = store.set_notifications(
        True,
        authorized=True,
    )

    assert resumed.notifications_enabled is True
    assert resumed.revision == 2


def test_restart_persistence(store):

    stopped = store.set_notifications(
        False,
        authorized=True,
    )

    reopened = NotificationPreferenceStore(store.path)

    assert reopened.snapshot() == stopped
    assert reopened.initialize() == stopped


@pytest.mark.parametrize(
    "authorization",
    [False, None, 1, "true", [], {}],
)
def test_unauthorized_changes(
    store,
    authorization,
):

    before = store.snapshot()

    with pytest.raises(NotificationPreferenceError):

        store.set_notifications(
            False,
            authorized=authorization,
        )

    assert store.snapshot() == before


@pytest.mark.parametrize(
    "value",
    [None, 0, 1, "", "true", "false", [], {}],
)
def test_invalid_values(store, value):

    before = store.snapshot()

    with pytest.raises(NotificationPreferenceError):

        store.set_notifications(
            value,
            authorized=True,
        )

    assert store.snapshot() == before


def test_idempotent_stop(store):

    first = store.set_notifications(
        False,
        authorized=True,
    )

    second = store.set_notifications(
        False,
        authorized=True,
    )

    assert first == second
    assert second.revision == 1


def test_idempotent_resume(store):

    store.set_notifications(
        False,
        authorized=True,
    )

    first = store.set_notifications(
        True,
        authorized=True,
    )

    second = store.set_notifications(
        True,
        authorized=True,
    )

    assert first == second
    assert second.revision == 2


def test_safety_policy_unchanged(store):

    result = store.set_notifications(
        False,
        authorized=True,
    )

    assert result.resource_monitoring_enabled is True
    assert result.budget_protection_enabled is True
    assert result.automatic_resend_enabled is False


def test_immutable_snapshot(store):

    result = store.snapshot()

    with pytest.raises(FrozenInstanceError):
        result.notifications_enabled = False


def test_missing_database(tmp_path):

    path = tmp_path / "missing.sqlite3"

    instance = NotificationPreferenceStore(path)

    with pytest.raises(LedgerSecurityError):
        instance.snapshot()

    assert not path.exists()


def test_unsafe_permissions(store):

    store.path.chmod(0o644)

    try:

        with pytest.raises(LedgerSecurityError):
            store.snapshot()

    finally:

        store.path.chmod(0o600)


def test_invalid_schema_version(store):

    with sqlite3.connect(store.path) as connection:

        connection.execute("PRAGMA user_version = 99")

    with pytest.raises(NotificationPreferenceError):
        store.snapshot()


def test_missing_record(store):

    with sqlite3.connect(store.path) as connection:

        connection.execute("DELETE FROM preferences")

    with pytest.raises(NotificationPreferenceError):
        store.snapshot()


def test_concurrent_stop_commands(store):

    def stop():

        instance = NotificationPreferenceStore(store.path)

        return instance.set_notifications(
            False,
            authorized=True,
        )

    with ThreadPoolExecutor(max_workers=8) as executor:

        results = list(
            executor.map(
                lambda _: stop(),
                range(8),
            )
        )

    assert all(result.notifications_enabled is False for result in results)

    assert all(result.revision == 1 for result in results)

    assert store.snapshot().revision == 1
