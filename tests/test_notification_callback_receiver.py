"""Offline regression tests for the Telegram callback receiver."""

import copy
import socket
import sqlite3
import subprocess

from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace

import pytest

from notifications import callback_receiver as r
from notifications import controls as c

from notifications.preferences import (
    NotificationPreferenceStore,
)

ADMIN_ID = 123456789


# ==================================================
# OFFLINE SAFETY AND FIXTURES
# ==================================================


@pytest.fixture(autouse=True)
def offline_safety(monkeypatch):

    def blocked(*args, **kwargs):

        pytest.fail("External operation attempted.")

    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)
    monkeypatch.setattr(subprocess, "Popen", blocked)

    monkeypatch.setattr(r, "LIVE_RECEIVER_READY", False)
    monkeypatch.setattr(c, "LIVE_CONTROLS_READY", False)

    for variable in (
        r.AUTHORIZATION_ENV,
        c.AUTHORIZATION_ENV,
        c.ADMIN_USER_ENV,
        c.ADMIN_CHAT_ENV,
    ):

        monkeypatch.delenv(variable, raising=False)


@pytest.fixture
def command():

    return {
        "update_id": 1001,
        "message": {
            "message_id": 501,
            "from": {
                "id": ADMIN_ID,
                "is_bot": False,
            },
            "chat": {
                "id": ADMIN_ID,
                "type": "private",
            },
            "text": "/stop_notifications",
        },
    }


@pytest.fixture
def callback():

    return {
        "update_id": 1002,
        "callback_query": {
            "id": "callback_1002",
            "from": {
                "id": ADMIN_ID,
                "is_bot": False,
            },
            "message": {
                "message_id": 502,
                "date": 1700000000,
                "chat": {
                    "id": ADMIN_ID,
                    "type": "private",
                },
            },
            "data": c.build_callback_data(c.ControlAction.RESUME_NOTIFICATIONS),
        },
    }


@pytest.fixture
def ledger(tmp_path):

    store = r.CallbackReplayLedger(tmp_path / "updates.sqlite3")

    store.initialize()

    return store


@pytest.fixture
def preferences(tmp_path):

    store = NotificationPreferenceStore(tmp_path / "preferences.sqlite3")

    store.initialize()

    return store


@pytest.fixture
def authorized_environment(monkeypatch):

    monkeypatch.setattr(
        r,
        "LIVE_RECEIVER_READY",
        True,
    )

    monkeypatch.setattr(
        c,
        "LIVE_CONTROLS_READY",
        True,
    )

    monkeypatch.setenv(
        r.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setenv(
        c.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setenv(
        c.ADMIN_USER_ENV,
        str(ADMIN_ID),
    )

    monkeypatch.setenv(
        c.ADMIN_CHAT_ENV,
        str(ADMIN_ID),
    )


def receive(
    update,
    ledger,
    preferences,
    *,
    authorized=True,
    transport_authenticated=True,
):

    return r.receive_update(
        update,
        replay_ledger=ledger,
        preferences=preferences,
        authorized=authorized,
        transport_authenticated=transport_authenticated,
    )


def reservation_count(ledger):

    with sqlite3.connect(
        ledger.path.as_uri() + "?mode=ro",
        uri=True,
    ) as connection:

        return connection.execute("SELECT COUNT(*) FROM telegram_updates").fetchone()[0]


# ==================================================
# VALID UPDATE PARSING
# ==================================================


def test_parse_command(command):

    result = r.parse_update(command)

    assert result.update_id == 1001

    assert result.user_id == ADMIN_ID

    assert result.chat_id == ADMIN_ID

    assert result.message_id == 501

    assert result.callback_id is None

    assert result.action is (c.ControlAction.STOP_NOTIFICATIONS)


def test_parse_callback(callback):

    result = r.parse_update(callback)

    assert result.update_id == 1002

    assert result.callback_id == "callback_1002"

    assert result.message_id == 502

    assert result.action is (c.ControlAction.RESUME_NOTIFICATIONS)


@pytest.mark.parametrize(
    "text,action",
    list(c.COMMAND_ACTIONS.items()),
)
def test_all_command_actions(command, text, action):

    command["message"]["text"] = text

    assert r.parse_update(command).action is action


@pytest.mark.parametrize(
    "action",
    list(c.ControlAction),
)
def test_all_callback_actions(callback, action):

    callback["callback_query"]["data"] = c.build_callback_data(action)

    assert r.parse_update(callback).action is action


# ==================================================
# MALFORMED UPDATE VALIDATION
# ==================================================


@pytest.mark.parametrize(
    "update",
    [
        None,
        True,
        123,
        "",
        [],
        {},
        {"update_id": 1},
        {
            "update_id": 1,
            "edited_message": {},
        },
        {
            "update_id": 1,
            "message": {},
            "callback_query": {},
        },
    ],
)
def test_invalid_update(update):

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(update)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        -1,
        "1001",
        1.0,
        [],
        {},
        r.MAX_UPDATE_ID + 1,
    ],
)
def test_invalid_update_identifier(command, value):

    command["update_id"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        0,
        -1,
        "501",
        1.0,
        r.MAX_UPDATE_ID + 1,
    ],
)
def test_invalid_message_identifier(command, value):

    command["message"]["message_id"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        "",
        "invalid callback",
        "callback\n",
        "😀",
        "x" * 129,
    ],
)
def test_invalid_callback_identifier(callback, value):

    callback["callback_query"]["id"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(callback)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        "",
        "/unknown",
        "/stop_notifications extra",
        "/stop_notifications\n",
    ],
)
def test_invalid_command_text(command, value):

    command["message"]["text"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        "",
        "unknown",
        "iaq:v2:stop_notifications",
        "iaq:v1:unknown",
        "x" * 65,
    ],
)
def test_invalid_callback_data(callback, value):

    callback["callback_query"]["data"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(callback)


# ==================================================
# IDENTITY VALIDATION
# ==================================================


@pytest.mark.parametrize(
    "value",
    [
        True,
        None,
        0,
        "false",
    ],
)
def test_bot_identity_rejected(command, value):

    command["message"]["from"]["is_bot"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


@pytest.mark.parametrize(
    "chat_type",
    [
        "group",
        "supergroup",
        "channel",
        None,
        "",
    ],
)
def test_nonprivate_chat_rejected(command, chat_type):

    command["message"]["chat"]["type"] = chat_type

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


def test_private_chat_identity_mismatch(command):

    command["message"]["chat"]["id"] += 1

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -1,
        "123456789",
    ],
)
def test_invalid_sender_identifier(command, value):

    command["message"]["from"]["id"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


@pytest.mark.parametrize(
    "field",
    [
        "sender_chat",
        "forward_origin",
        "forward_date",
    ],
)
def test_unsupported_sender_origin(command, field):

    command["message"][field] = {}

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(command)


def test_inline_callback_rejected(callback):

    callback["callback_query"]["inline_message_id"] = "inline_message"

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(callback)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        0,
        -1,
        "1700000000",
    ],
)
def test_inaccessible_callback_message(callback, value):

    callback["callback_query"]["message"]["date"] = value

    with pytest.raises(r.CallbackReceiverError):

        r.parse_update(callback)


# ==================================================
# CANONICAL FINGERPRINTS
# ==================================================


def test_stable_fingerprint(command):

    first = r.parse_update(command)

    second = r.parse_update(copy.deepcopy(command))

    assert r.update_fingerprint(first) == (r.update_fingerprint(second))

    assert len(r.update_fingerprint(first)) == 64


def test_action_changes_fingerprint(command):

    original = r.parse_update(command)

    command["message"]["text"] = "/resume_notifications"

    modified = r.parse_update(command)

    assert r.update_fingerprint(original) != (r.update_fingerprint(modified))


def test_update_id_changes_fingerprint(command):

    original = r.parse_update(command)

    modified = replace(
        original,
        update_id=original.update_id + 1,
    )

    assert r.update_fingerprint(original) != (r.update_fingerprint(modified))


def test_callback_id_changes_fingerprint(callback):

    original = r.parse_update(callback)

    modified = replace(
        original,
        callback_id="different_callback",
    )

    assert r.update_fingerprint(original) != (r.update_fingerprint(modified))


# ==================================================
# PERSISTENT REPLAY PROTECTION
# ==================================================


def test_new_update_reservation(command, ledger):

    parsed = r.parse_update(command)

    assert ledger.reserve(parsed) is True

    assert reservation_count(ledger) == 1


def test_duplicate_update_reservation(command, ledger):

    parsed = r.parse_update(command)

    assert ledger.reserve(parsed) is True

    assert ledger.reserve(parsed) is False

    assert reservation_count(ledger) == 1


def test_replay_after_reopening(command, ledger):

    parsed = r.parse_update(command)

    assert ledger.reserve(parsed) is True

    reopened = r.CallbackReplayLedger(ledger.path)

    assert reopened.reserve(parsed) is False

    assert reservation_count(reopened) == 1


def test_conflicting_update_id(command, ledger):

    original = r.parse_update(command)

    assert ledger.reserve(original) is True

    modified = replace(
        original,
        action=c.ControlAction.RESUME_NOTIFICATIONS,
    )

    with pytest.raises(r.CallbackReceiverError):

        ledger.reserve(modified)

    assert reservation_count(ledger) == 1


def test_conflicting_callback_id(callback, ledger):

    original = r.parse_update(callback)

    assert ledger.reserve(original) is True

    modified = replace(
        original,
        update_id=original.update_id + 1,
    )

    with pytest.raises(r.CallbackReceiverError):

        ledger.reserve(modified)

    assert reservation_count(ledger) == 1


def test_distinct_updates(command, callback, ledger):

    assert ledger.reserve(r.parse_update(command)) is True

    assert ledger.reserve(r.parse_update(callback)) is True

    assert reservation_count(ledger) == 2


# ==================================================
# CONCURRENT RESERVATIONS
# ==================================================


def test_concurrent_duplicate_reservations(
    command,
    ledger,
):

    parsed = r.parse_update(command)

    def reserve_once(_):

        instance = r.CallbackReplayLedger(ledger.path)

        return instance.reserve(parsed)

    with ThreadPoolExecutor(max_workers=8) as pool:

        results = list(pool.map(reserve_once, range(24)))

    assert results.count(True) == 1

    assert results.count(False) == 23

    assert reservation_count(ledger) == 1


def test_concurrent_distinct_reservations(
    command,
    ledger,
):

    parsed = r.parse_update(command)

    def reserve_once(index):

        instance = r.CallbackReplayLedger(ledger.path)

        update = replace(
            parsed,
            update_id=2000 + index,
        )

        return instance.reserve(update)

    with ThreadPoolExecutor(max_workers=8) as pool:

        results = list(pool.map(reserve_once, range(24)))

    assert all(result is True for result in results)

    assert reservation_count(ledger) == 24


# ==================================================
# LEDGER INTEGRITY
# ==================================================


@pytest.mark.parametrize(
    "statement",
    [
        """
        UPDATE telegram_updates
        SET update_sha256 = 'modified'
        """,
        "DELETE FROM telegram_updates",
    ],
)
def test_immutable_reservations(
    command,
    ledger,
    statement,
):

    ledger.reserve(r.parse_update(command))

    with sqlite3.connect(ledger.path) as connection:

        with pytest.raises(sqlite3.IntegrityError):

            connection.execute(statement)

    assert reservation_count(ledger) == 1


def test_missing_trigger_rejected(command, ledger):

    with sqlite3.connect(ledger.path) as connection:

        connection.execute("DROP TRIGGER telegram_updates_no_delete")

    with pytest.raises(r.CallbackReceiverError):

        ledger.reserve(r.parse_update(command))


def test_invalid_schema_version(command, ledger):

    with sqlite3.connect(ledger.path) as connection:

        connection.execute("PRAGMA user_version=999")

    with pytest.raises(r.CallbackReceiverError):

        ledger.reserve(r.parse_update(command))


def test_unexpected_schema_object(command, ledger):

    with sqlite3.connect(ledger.path) as connection:

        connection.execute("CREATE TABLE unexpected (value TEXT)")

    with pytest.raises(r.CallbackReceiverError):

        ledger.reserve(r.parse_update(command))


def test_ledger_reinitialization_preserves_updates(
    command,
    ledger,
):

    ledger.reserve(r.parse_update(command))

    ledger.initialize()

    assert reservation_count(ledger) == 1


# ==================================================
# RECEIVER AUTHORIZATION
# ==================================================


def test_receiver_disabled_by_default():

    assert (
        r.receiver_authorized(
            authorized=True,
            transport_authenticated=True,
        )
        is False
    )


@pytest.mark.parametrize(
    "value",
    [
        False,
        None,
        1,
        "true",
        [],
    ],
)
def test_transport_authentication_required(
    authorized_environment,
    value,
):

    assert (
        r.receiver_authorized(
            authorized=True,
            transport_authenticated=value,
        )
        is False
    )


@pytest.mark.parametrize(
    "value",
    [
        False,
        None,
        1,
        "true",
        [],
    ],
)
def test_explicit_receiver_authorization_required(
    authorized_environment,
    value,
):

    assert (
        r.receiver_authorized(
            authorized=value,
            transport_authenticated=True,
        )
        is False
    )


def test_all_receiver_authorization_gates(
    authorized_environment,
):

    assert (
        r.receiver_authorized(
            authorized=True,
            transport_authenticated=True,
        )
        is True
    )


def test_missing_receiver_environment(
    authorized_environment,
    monkeypatch,
):

    monkeypatch.delenv(r.AUTHORIZATION_ENV)

    assert (
        r.receiver_authorized(
            authorized=True,
            transport_authenticated=True,
        )
        is False
    )


def test_disabled_control_gate_blocks_receiver(
    authorized_environment,
    monkeypatch,
):

    monkeypatch.setattr(
        c,
        "LIVE_CONTROLS_READY",
        False,
    )

    assert (
        r.receiver_authorized(
            authorized=True,
            transport_authenticated=True,
        )
        is False
    )


# ==================================================
# GUARDED CONTROL EXECUTION
# ==================================================


def test_disabled_receiver_changes_nothing(
    command,
    ledger,
    preferences,
):

    before = preferences.snapshot()

    result = receive(
        command,
        ledger,
        preferences,
    )

    assert result.status == "BLOCKED"

    assert reservation_count(ledger) == 0

    assert preferences.snapshot() == before


def test_invalid_update_not_reserved(
    authorized_environment,
    ledger,
    preferences,
):

    result = receive(
        {"update_id": 1},
        ledger,
        preferences,
    )

    assert result.status == "INVALID_UPDATE"

    assert reservation_count(ledger) == 0


def test_unauthorized_update_not_reserved(
    authorized_environment,
    command,
    ledger,
    preferences,
):

    command["message"]["from"]["id"] += 1

    command["message"]["chat"]["id"] += 1

    before = preferences.snapshot()

    result = receive(
        command,
        ledger,
        preferences,
    )

    assert result.status == "UNAUTHORIZED"

    assert reservation_count(ledger) == 0

    assert preferences.snapshot() == before


def test_authorized_stop_notifications(
    authorized_environment,
    command,
    ledger,
    preferences,
):

    result = receive(
        command,
        ledger,
        preferences,
    )

    assert result.status == "APPLIED"

    assert result.control_result.state_changed is True

    assert preferences.snapshot().notifications_enabled is False

    assert reservation_count(ledger) == 1

    assert result.automatic_retry_enabled is False

    assert result.automatic_resume_enabled is False


def test_authorized_resume_notifications(
    authorized_environment,
    callback,
    ledger,
    preferences,
):

    preferences.set_notifications(
        False,
        authorized=True,
    )

    result = receive(
        callback,
        ledger,
        preferences,
    )

    assert result.status == "APPLIED"

    assert preferences.snapshot().notifications_enabled is True

    assert reservation_count(ledger) == 1


def test_replayed_command_cannot_change_preferences(
    authorized_environment,
    command,
    ledger,
    preferences,
):

    first = receive(
        command,
        ledger,
        preferences,
    )

    assert first.status == "APPLIED"

    preferences.set_notifications(
        True,
        authorized=True,
    )

    before = preferences.snapshot()

    second = receive(
        command,
        ledger,
        preferences,
    )

    assert second.status == "DUPLICATE_BLOCKED"

    assert preferences.snapshot() == before

    assert reservation_count(ledger) == 1


def test_replayed_callback_blocked(
    authorized_environment,
    callback,
    ledger,
    preferences,
):

    first = receive(
        callback,
        ledger,
        preferences,
    )

    assert first.status == "UNCHANGED"

    second = receive(
        callback,
        ledger,
        preferences,
    )

    assert second.status == "DUPLICATE_BLOCKED"

    assert reservation_count(ledger) == 1


def test_invalid_ledger_blocks_control(
    authorized_environment,
    command,
    preferences,
):

    before = preferences.snapshot()

    result = receive(
        command,
        None,
        preferences,
    )

    assert result.status == "LEDGER_ERROR"

    assert preferences.snapshot() == before


# ==================================================
# AUTHORIZATION REVOCATION
# ==================================================


def test_revocation_after_reservation(
    authorized_environment,
    command,
    ledger,
    preferences,
    monkeypatch,
):

    original_reserve = r.CallbackReplayLedger.reserve

    before = preferences.snapshot()

    def reserve_and_revoke(self, update):

        result = original_reserve(self, update)

        monkeypatch.setenv(
            r.AUTHORIZATION_ENV,
            "false",
        )

        return result

    monkeypatch.setattr(
        r.CallbackReplayLedger,
        "reserve",
        reserve_and_revoke,
    )

    result = receive(
        command,
        ledger,
        preferences,
    )

    assert result.status == "BLOCKED"

    assert preferences.snapshot() == before

    assert reservation_count(ledger) == 1


# ==================================================
# FAILURE AND UNCERTAIN OUTCOMES
# ==================================================


def test_reservation_failure_blocks_control(
    authorized_environment,
    command,
    ledger,
    preferences,
    monkeypatch,
):

    before = preferences.snapshot()

    def fail(self, update):

        raise RuntimeError("Synthetic ledger failure.")

    monkeypatch.setattr(
        r.CallbackReplayLedger,
        "reserve",
        fail,
    )

    result = receive(
        command,
        ledger,
        preferences,
    )

    assert result.status == "LEDGER_ERROR"

    assert preferences.snapshot() == before

    assert "Synthetic ledger failure" not in result.message


def test_uncertain_control_is_not_replayed(
    authorized_environment,
    command,
    ledger,
    preferences,
    monkeypatch,
):

    calls = []

    def fail(*args, **kwargs):

        calls.append(True)

        raise RuntimeError("Synthetic control failure.")

    monkeypatch.setattr(
        c,
        "execute_notification_control",
        fail,
    )

    first = receive(
        command,
        ledger,
        preferences,
    )

    assert first.status == "CONTROL_UNCERTAIN"

    assert first.automatic_retry_enabled is False

    second = receive(
        command,
        ledger,
        preferences,
    )

    assert second.status == "DUPLICATE_BLOCKED"

    assert len(calls) == 1

    assert reservation_count(ledger) == 1


@pytest.mark.parametrize(
    "action",
    [
        c.ControlAction.REFRESH_USAGE,
        c.ControlAction.PIPELINE_STATUS,
        c.ControlAction.PAUSE_PIPELINE,
        c.ControlAction.RESUME_PIPELINE,
        c.ControlAction.DAILY_REPORT,
    ],
)
def test_disabled_callback_does_not_execute(
    authorized_environment,
    callback,
    ledger,
    preferences,
    action,
):

    callback["callback_query"]["data"] = c.build_callback_data(action)

    before = preferences.snapshot()

    result = receive(
        callback,
        ledger,
        preferences,
    )

    expected_status = (
        "BLOCKED"
        if action in (
            c.ControlAction.REFRESH_USAGE,
            c.ControlAction.DAILY_REPORT,
        )
        else "NOT_IMPLEMENTED"
    )

    assert result.status == expected_status

    assert preferences.snapshot() == before

    assert result.control_result.pipeline_started is False

    assert result.control_result.cloud_operation_performed is False

    assert reservation_count(ledger) == 1
