"""Essential offline integration tests for Telegram polling."""

import socket
import subprocess

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import requests

from notifications import telegram_polling as p
from notifications import telegram_transport as t
from notifications import telegram_budget as b
from notifications import callback_receiver as r
from notifications import controls as c

from notifications.preferences import (
    NotificationPreferenceStore,
)

ADMIN_ID = 123456789

TEST_TOKEN = "123456789:" + "offline_test_only_" * 3

NOW = 1800000000


# ==================================================
# OFFLINE SAFETY AND FIXTURES
# ==================================================


@pytest.fixture(autouse=True)
def offline_safety(monkeypatch):

    def blocked(*args, **kwargs):

        pytest.fail("Unexpected external operation.")

    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)
    monkeypatch.setattr(subprocess, "Popen", blocked)
    monkeypatch.setattr(requests.Session, "send", blocked)

    gates = (
        (p, "LIVE_POLLING_READY"),
        (t, "LIVE_TRANSPORT_READY"),
        (b, "LIVE_BUDGET_READY"),
        (r, "LIVE_RECEIVER_READY"),
        (c, "LIVE_CONTROLS_READY"),
    )

    for module, attribute in gates:

        monkeypatch.setattr(
            module,
            attribute,
            False,
        )

        monkeypatch.delenv(
            module.AUTHORIZATION_ENV,
            raising=False,
        )

    for variable in (
        t.TOKEN_ENV,
        c.ADMIN_USER_ENV,
        c.ADMIN_CHAT_ENV,
    ):

        monkeypatch.delenv(
            variable,
            raising=False,
        )

    monkeypatch.setattr(
        p,
        "now_seconds",
        lambda: NOW,
    )


@pytest.fixture
def authorized_environment(monkeypatch):

    gates = (
        (p, "LIVE_POLLING_READY"),
        (t, "LIVE_TRANSPORT_READY"),
        (b, "LIVE_BUDGET_READY"),
        (r, "LIVE_RECEIVER_READY"),
        (c, "LIVE_CONTROLS_READY"),
    )

    for module, attribute in gates:

        monkeypatch.setattr(
            module,
            attribute,
            True,
        )

        monkeypatch.setenv(
            module.AUTHORIZATION_ENV,
            "true",
        )

    monkeypatch.setenv(
        t.TOKEN_ENV,
        TEST_TOKEN,
    )

    monkeypatch.setenv(
        c.ADMIN_USER_ENV,
        str(ADMIN_ID),
    )

    monkeypatch.setenv(
        c.ADMIN_CHAT_ENV,
        str(ADMIN_ID),
    )


@pytest.fixture
def stores(
    authorized_environment,
    tmp_path,
):

    state = p.PollingStateStore(tmp_path / "polling" / "state.sqlite3")

    replay = r.CallbackReplayLedger(tmp_path / "replay" / "updates.sqlite3")

    preferences = NotificationPreferenceStore(
        tmp_path / "preferences" / "preferences.sqlite3"
    )

    state.initialize()

    replay.initialize()

    preferences.initialize()

    return SimpleNamespace(
        state=state,
        replay=replay,
        preferences=preferences,
    )


def command(
    update_id=1001,
    *,
    text="/stop_notifications",
    timestamp=NOW,
    user_id=ADMIN_ID,
):

    return {
        "update_id": update_id,
        "message": {
            "message_id": update_id,
            "date": timestamp,
            "from": {
                "id": user_id,
                "is_bot": False,
            },
            "chat": {
                "id": user_id,
                "type": "private",
            },
            "text": text,
        },
    }


def callback(
    update_id=1002,
    *,
    action=c.ControlAction.RESUME_NOTIFICATIONS,
    timestamp=NOW,
):

    return {
        "update_id": update_id,
        "callback_query": {
            "id": f"callback_{update_id}",
            "from": {
                "id": ADMIN_ID,
                "is_bot": False,
            },
            "message": {
                "message_id": update_id,
                "date": timestamp,
                "chat": {
                    "id": ADMIN_ID,
                    "type": "private",
                },
            },
            "data": c.build_callback_data(action),
        },
    }


def mock_updates(
    monkeypatch,
    updates,
    *,
    acknowledgement_success=True,
):

    def execute(
        method,
        payload,
        *,
        authorized=False,
    ):

        assert authorized is True

        if method is t.TelegramMethod.GET_UPDATES:

            return t.TransportResult(
                status="SUCCESS",
                request_attempted=True,
                result=updates,
            )

        assert method is (t.TelegramMethod.ANSWER_CALLBACK)

        return t.TransportResult(
            status=("SUCCESS" if acknowledgement_success else "REQUEST_UNCERTAIN"),
            request_attempted=True,
            result=(True if acknowledgement_success else None),
        )

    mock = MagicMock(side_effect=execute)

    monkeypatch.setattr(
        t,
        "execute_request",
        mock,
    )

    return mock


def poll(stores, *, authorized=True):

    return p.poll_once(
        state_store=stores.state,
        replay_ledger=stores.replay,
        preferences=stores.preferences,
        authorized=authorized,
    )


# ==================================================
# AUTHORIZATION AND EXCLUSIVE POLLING
# ==================================================


def test_disabled_polling_does_not_contact_transport(
    stores,
    monkeypatch,
):

    monkeypatch.setattr(
        p,
        "LIVE_POLLING_READY",
        False,
    )

    execute = mock_updates(
        monkeypatch,
        [command()],
    )

    result = poll(stores)

    assert result.status == "BLOCKED"

    execute.assert_not_called()

    assert stores.preferences.snapshot().notifications_enabled

    assert stores.state.snapshot()["next_offset"] is None


def test_overlapping_poller_is_blocked(
    stores,
    monkeypatch,
):

    execute = mock_updates(
        monkeypatch,
        [command()],
    )

    with stores.state.exclusive_poll():

        result = poll(stores)

    assert result.status == "POLLING_ERROR"

    execute.assert_not_called()


def test_polling_interval_survives_reopening(
    stores,
    monkeypatch,
):

    execute = mock_updates(
        monkeypatch,
        [],
    )

    assert poll(stores).status == "COMPLETED"

    stores.state = p.PollingStateStore(stores.state.path)

    monkeypatch.setattr(
        p,
        "now_seconds",
        lambda: NOW + 44,
    )

    assert poll(stores).status == "RATE_LIMITED"

    assert execute.call_count == 1

    monkeypatch.setattr(
        p,
        "now_seconds",
        lambda: NOW + 45,
    )

    assert poll(stores).status == "COMPLETED"

    assert execute.call_count == 2


# ==================================================
# PERSISTENT OFFSETS AND CONTROL EXECUTION
# ==================================================


def test_command_execution_and_persistent_offset(
    stores,
    monkeypatch,
):

    mock_updates(
        monkeypatch,
        [command()],
    )

    result = poll(stores)

    assert result.status == "COMPLETED"

    assert result.processed_updates == 1

    assert result.next_offset == 1002

    preferences = stores.preferences.snapshot()

    assert preferences.notifications_enabled is False

    assert preferences.revision == 1

    reopened = p.PollingStateStore(stores.state.path)

    snapshot = reopened.snapshot()

    assert snapshot["next_offset"] == 1002

    assert snapshot["pending_update_id"] is None


def test_next_poll_uses_persisted_offset(
    stores,
    monkeypatch,
):

    mock_updates(
        monkeypatch,
        [command()],
    )

    assert poll(stores).next_offset == 1002

    monkeypatch.setattr(
        p,
        "now_seconds",
        lambda: NOW + 45,
    )

    execute = mock_updates(
        monkeypatch,
        [],
    )

    assert poll(stores).status == "COMPLETED"

    args, kwargs = execute.call_args

    assert args[0] is t.TelegramMethod.GET_UPDATES

    assert args[1]["offset"] == 1002


def test_duplicate_update_cannot_repeat_control(
    stores,
    monkeypatch,
):

    update = command()

    mock_updates(
        monkeypatch,
        [update],
    )

    assert poll(stores).processed_updates == 1

    monkeypatch.setattr(
        p,
        "now_seconds",
        lambda: NOW + 45,
    )

    mock_updates(
        monkeypatch,
        [update],
    )

    result = poll(stores)

    assert result.status == "POLLING_ERROR"

    assert stores.preferences.snapshot().revision == 1

    assert stores.state.snapshot()["next_offset"] == 1002


# ==================================================
# STALE AND UNAUTHORIZED UPDATES
# ==================================================


@pytest.mark.parametrize(
    "update",
    [
        command(timestamp=NOW - 301),
        command(timestamp=NOW + 31),
        command(user_id=ADMIN_ID + 1),
        command(text="/unsupported_command"),
        callback(timestamp=NOW - 901),
    ],
)
def test_rejected_update_does_not_change_preferences(
    stores,
    monkeypatch,
    update,
):

    mock_updates(
        monkeypatch,
        [update],
    )

    result = poll(stores)

    assert result.status == "COMPLETED"

    assert result.processed_updates == 0

    assert result.rejected_updates == 1

    assert result.next_offset == (update["update_id"] + 1)

    snapshot = stores.preferences.snapshot()

    assert snapshot.notifications_enabled is True

    assert snapshot.revision == 0


# ==================================================
# CALLBACK ACKNOWLEDGEMENTS
# ==================================================


def test_callback_acknowledged_after_control_commit(
    stores,
    monkeypatch,
):

    stores.preferences.set_notifications(
        False,
        authorized=True,
    )

    update = callback()

    def execute(
        method,
        payload,
        *,
        authorized=False,
    ):

        if method is t.TelegramMethod.GET_UPDATES:

            return t.TransportResult(
                status="SUCCESS",
                request_attempted=True,
                result=[update],
            )

        assert method is (t.TelegramMethod.ANSWER_CALLBACK)

        assert stores.preferences.snapshot().notifications_enabled

        assert stores.state.snapshot()["next_offset"] == 1003

        assert stores.state.snapshot()["pending_update_id"] is None

        return t.TransportResult(
            status="SUCCESS",
            request_attempted=True,
            result=True,
        )

    monkeypatch.setattr(
        t,
        "execute_request",
        execute,
    )

    result = poll(stores)

    assert result.status == "COMPLETED"

    assert result.processed_updates == 1

    assert result.acknowledged_callbacks == 1

    assert result.acknowledgement_failures == 0


def test_acknowledgement_failure_does_not_replay_control(
    stores,
    monkeypatch,
):

    stores.preferences.set_notifications(
        False,
        authorized=True,
    )

    execute = mock_updates(
        monkeypatch,
        [callback()],
        acknowledgement_success=False,
    )

    result = poll(stores)

    assert result.status == "COMPLETED"

    assert result.processed_updates == 1

    assert result.acknowledgement_failures == 1

    assert result.acknowledged_callbacks == 0

    assert result.next_offset == 1003

    assert execute.call_count == 2

    assert stores.preferences.snapshot().revision == 2


# ==================================================
# INTERRUPTION AND UNCERTAIN OUTCOMES
# ==================================================


def test_uncertain_control_blocks_following_updates(
    stores,
    monkeypatch,
):

    execute = mock_updates(
        monkeypatch,
        [
            command(1001),
            command(
                1002,
                text="/resume_notifications",
            ),
        ],
    )

    receive = MagicMock(return_value=SimpleNamespace(status="CONTROL_UNCERTAIN"))

    monkeypatch.setattr(
        r,
        "receive_update",
        receive,
    )

    result = poll(stores)

    assert result.status == "MANUAL_REVIEW_REQUIRED"

    assert result.manual_review_required is True

    assert result.next_offset is None

    assert stores.state.snapshot()["pending_update_id"] == 1001

    receive.assert_called_once()

    stores.state = p.PollingStateStore(stores.state.path)

    execute.reset_mock()

    result = poll(stores)

    assert result.status == "MANUAL_REVIEW_REQUIRED"

    execute.assert_not_called()


def test_interruption_preserves_pending_update(
    stores,
    monkeypatch,
):

    mock_updates(
        monkeypatch,
        [command()],
    )

    def interrupt(*args, **kwargs):

        raise KeyboardInterrupt

    monkeypatch.setattr(
        r,
        "receive_update",
        interrupt,
    )

    with pytest.raises(KeyboardInterrupt):

        poll(stores)

    snapshot = stores.state.snapshot()

    assert snapshot["pending_update_id"] == 1001

    assert snapshot["next_offset"] is None

    assert poll(stores).status == ("MANUAL_REVIEW_REQUIRED")


def test_outcome_persistence_failure_prevents_replay(
    stores,
    monkeypatch,
):

    execute = mock_updates(
        monkeypatch,
        [command()],
    )

    def fail(*args, **kwargs):

        raise RuntimeError("Synthetic outcome persistence failure.")

    monkeypatch.setattr(
        stores.state,
        "complete_update",
        fail,
    )

    result = poll(stores)

    assert result.status == "MANUAL_REVIEW_REQUIRED"

    assert result.manual_review_required is True

    assert stores.preferences.snapshot().notifications_enabled is False

    assert stores.preferences.snapshot().revision == 1

    assert stores.state.snapshot()["pending_update_id"] == 1001

    execute.reset_mock()

    result = poll(stores)

    assert result.status == "MANUAL_REVIEW_REQUIRED"

    execute.assert_not_called()

    assert stores.preferences.snapshot().revision == 1


# ==================================================
# BOT IDENTITY AND OFFSET INTEGRITY
# ==================================================


def test_bot_identity_change_blocks_polling(
    stores,
    monkeypatch,
):

    monkeypatch.setenv(
        t.TOKEN_ENV,
        "987654321:" + "offline_test_only_" * 3,
    )

    execute = mock_updates(
        monkeypatch,
        [command()],
    )

    result = poll(stores)

    assert result.status == "POLLING_ERROR"

    execute.assert_not_called()


def test_offset_without_outcome_evidence_is_rejected(
    stores,
    monkeypatch,
):

    import sqlite3

    with sqlite3.connect(stores.state.path) as connection:

        connection.execute("""
            UPDATE polling_state
            SET next_offset = 9999
            WHERE singleton = 1
            """)

    execute = mock_updates(
        monkeypatch,
        [command()],
    )

    result = poll(stores)

    assert result.status == "POLLING_ERROR"

    execute.assert_not_called()
