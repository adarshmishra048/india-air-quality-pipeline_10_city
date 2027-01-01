"""Offline regression tests for Telegram controls."""

import socket
import subprocess

import pytest

from notifications import controls as c

from notifications.preferences import (
    NotificationPreferenceStore,
)

ADMIN_USER = 123456789

ADMIN_CHAT = -1001234567890


# ==================================================
# TEST FIXTURES
# ==================================================


@pytest.fixture(autouse=True)
def offline_safety(monkeypatch):

    def blocked(*args, **kwargs):

        pytest.fail("External operation attempted.")

    monkeypatch.setattr(socket.socket, "connect", blocked)
    monkeypatch.setattr(socket.socket, "connect_ex", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)
    monkeypatch.setattr(subprocess, "Popen", blocked)

    monkeypatch.setattr(c, "LIVE_CONTROLS_READY", False)

    for name in (
        c.AUTHORIZATION_ENV,
        c.ADMIN_USER_ENV,
        c.ADMIN_CHAT_ENV,
    ):

        monkeypatch.delenv(name, raising=False)


@pytest.fixture
def preferences(tmp_path):

    store = NotificationPreferenceStore(tmp_path / "preferences.sqlite3")

    store.initialize()

    return store


@pytest.fixture
def authorized_environment(monkeypatch):

    monkeypatch.setattr(c, "LIVE_CONTROLS_READY", True)

    monkeypatch.setenv(c.AUTHORIZATION_ENV, "true")

    monkeypatch.setenv(c.ADMIN_USER_ENV, str(ADMIN_USER))

    monkeypatch.setenv(c.ADMIN_CHAT_ENV, str(ADMIN_CHAT))


def execute(
    action,
    preferences,
    *,
    user_id=ADMIN_USER,
    chat_id=ADMIN_CHAT,
    authorized=True,
):

    return c.execute_notification_control(
        action,
        preferences=preferences,
        user_id=user_id,
        chat_id=chat_id,
        authorized=authorized,
    )


def assert_safe_result(result):

    assert result.cloud_operation_performed is False

    assert result.pipeline_started is False

    assert result.automatic_retry_enabled is False

    assert result.automatic_resume_enabled is False

    assert result.automatic_resend_enabled is False


# ==================================================
# ACTION VALIDATION
# ==================================================


def test_supported_actions():

    assert len(c.ControlAction) == 7

    assert set(c.CONTROL_LABELS) == set(c.ControlAction)

    assert set(c.COMMAND_ACTIONS.values()) == set(c.ControlAction)


@pytest.mark.parametrize("action", list(c.ControlAction))
def test_valid_action(action):

    assert c.validate_action(action) is action


@pytest.mark.parametrize(
    "action",
    [
        None,
        True,
        False,
        1,
        "",
        "stop_notifications",
        "unknown",
        [],
        {},
    ],
)
def test_invalid_action(action):

    with pytest.raises(c.TelegramControlError):

        c.validate_action(action)


# ==================================================
# COMMAND PARSING
# ==================================================


@pytest.mark.parametrize(
    "command,action",
    list(c.COMMAND_ACTIONS.items()),
)
def test_valid_command(command, action):

    assert c.parse_command(command) is action


@pytest.mark.parametrize(
    "command",
    [
        None,
        True,
        123,
        [],
        {},
        "",
        "/unknown",
        "stop_notifications",
        "/STOP_NOTIFICATIONS",
        " /stop_notifications",
        "/stop_notifications ",
        "/stop_notifications extra",
        "/stop_notifications\n",
        "/stop_notifications@OtherBot",
    ],
)
def test_invalid_command(command):

    with pytest.raises(c.TelegramControlError):

        c.parse_command(command)


# ==================================================
# CALLBACK DATA
# ==================================================


@pytest.mark.parametrize("action", list(c.ControlAction))
def test_callback_round_trip(action):

    value = c.build_callback_data(action)

    assert value.startswith(c.CALLBACK_PREFIX)

    assert 1 <= len(value.encode("utf-8")) <= 64

    assert c.parse_callback_data(value) is action


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        [],
        {},
        "",
        "stop_notifications",
        "iaq:v2:stop_notifications",
        "iaq:v1:",
        "iaq:v1:unknown",
        "iaq:v1:STOP_NOTIFICATIONS",
        "iaq:v1:stop_notifications ",
        "iaq:v1:stop_notifications\n",
        "iaq:v1:" + "x" * 100,
        "iaq:v1:" + "😀" * 20,
    ],
)
def test_invalid_callback_data(value):

    with pytest.raises(c.TelegramControlError):

        c.parse_callback_data(value)


# ==================================================
# KEYBOARD VALIDATION
# ==================================================


def test_control_keyboard():

    keyboard = c.build_control_keyboard()

    assert len(keyboard) == 4

    assert [len(row) for row in keyboard] == [2, 2, 2, 1]

    buttons = [button for row in keyboard for button in row]

    assert len(buttons) == 7

    actions = set()

    for button in buttons:

        assert set(button) == {
            "text",
            "callback_data",
        }

        action = c.parse_callback_data(button["callback_data"])

        assert button["text"] == c.CONTROL_LABELS[action]

        actions.add(action)

    assert actions == set(c.ControlAction)


def test_keyboard_is_not_shared_mutable_state():

    first = c.build_control_keyboard()

    first[0][0]["text"] = "Modified"

    second = c.build_control_keyboard()

    assert second[0][0]["text"] != "Modified"


# ==================================================
# TELEGRAM IDENTIFIER VALIDATION
# ==================================================


@pytest.mark.parametrize(
    "value",
    [
        1,
        ADMIN_USER,
        c.MAX_TELEGRAM_ID,
    ],
)
def test_valid_user_identifier(value):

    assert c.validate_telegram_id(value) == value


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        0,
        -1,
        1.0,
        "123",
        [],
        {},
        c.MAX_TELEGRAM_ID + 1,
    ],
)
def test_invalid_user_identifier(value):

    with pytest.raises(c.TelegramControlError):

        c.validate_telegram_id(value)


@pytest.mark.parametrize(
    "value",
    [
        1,
        -1,
        ADMIN_CHAT,
        c.MAX_TELEGRAM_ID,
        -c.MAX_TELEGRAM_ID,
    ],
)
def test_valid_chat_identifier(value):

    assert (
        c.validate_telegram_id(
            value,
            allow_negative=True,
        )
        == value
    )


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "0",
        "-0",
        "+123",
        "0123",
        " 123",
        "123 ",
        "123\n",
        "1.0",
        "1e3",
        "abc",
        True,
        123,
        str(c.MAX_TELEGRAM_ID + 1),
    ],
)
def test_invalid_configured_identifier(value):

    with pytest.raises(c.TelegramControlError):

        c.parse_configured_id(
            value,
            allow_negative=True,
        )


def test_configured_negative_chat_identifier():

    assert (
        c.parse_configured_id(
            str(ADMIN_CHAT),
            allow_negative=True,
        )
        == ADMIN_CHAT
    )


def test_negative_configured_user_rejected():

    with pytest.raises(c.TelegramControlError):

        c.parse_configured_id("-123")


# ==================================================
# LIVE AUTHORIZATION
# ==================================================


def test_live_controls_disabled_by_default():

    assert c.LIVE_CONTROLS_READY is False

    assert c.controls_authorized(authorized=True) is False


@pytest.mark.parametrize(
    "authorized",
    [
        False,
        None,
        1,
        "true",
        "True",
        [],
        {},
    ],
)
def test_explicit_authorization_required(
    authorized_environment,
    authorized,
):

    assert c.controls_authorized(authorized=authorized) is False


@pytest.mark.parametrize(
    "value",
    [
        "",
        "false",
        "True",
        "TRUE",
        "1",
        " true",
        "true ",
    ],
)
def test_invalid_environment_authorization(
    authorized_environment,
    monkeypatch,
    value,
):

    monkeypatch.setenv(
        c.AUTHORIZATION_ENV,
        value,
    )

    assert c.controls_authorized(authorized=True) is False


def test_missing_environment_authorization(
    authorized_environment,
    monkeypatch,
):

    monkeypatch.delenv(c.AUTHORIZATION_ENV)

    assert c.controls_authorized(authorized=True) is False


def test_all_authorization_gates(
    authorized_environment,
):

    assert c.controls_authorized(authorized=True) is True


def test_administrator_identity_matches(
    authorized_environment,
):

    assert (
        c.administrator_matches(
            user_id=ADMIN_USER,
            chat_id=ADMIN_CHAT,
        )
        is True
    )


@pytest.mark.parametrize(
    "user_id,chat_id",
    [
        (ADMIN_USER + 1, ADMIN_CHAT),
        (ADMIN_USER, ADMIN_CHAT + 1),
        (ADMIN_USER + 1, ADMIN_CHAT + 1),
        (None, ADMIN_CHAT),
        (ADMIN_USER, None),
        (True, ADMIN_CHAT),
        (ADMIN_USER, False),
        (str(ADMIN_USER), ADMIN_CHAT),
        (ADMIN_USER, str(ADMIN_CHAT)),
    ],
)
def test_administrator_identity_mismatch(
    authorized_environment,
    user_id,
    chat_id,
):

    assert (
        c.administrator_matches(
            user_id=user_id,
            chat_id=chat_id,
        )
        is False
    )


@pytest.mark.parametrize(
    "variable",
    [
        c.ADMIN_USER_ENV,
        c.ADMIN_CHAT_ENV,
    ],
)
def test_missing_administrator_configuration(
    authorized_environment,
    monkeypatch,
    variable,
):

    monkeypatch.delenv(variable)

    assert (
        c.administrator_matches(
            user_id=ADMIN_USER,
            chat_id=ADMIN_CHAT,
        )
        is False
    )


# ==================================================
# OFFLINE PREVIEWS
# ==================================================


@pytest.mark.parametrize("action", list(c.ControlAction))
def test_control_preview(action):

    result = c.preview_control(action)

    assert result.status == "PREVIEW"

    assert result.action is action

    assert result.message

    assert result.state_changed is False

    assert_safe_result(result)


# ==================================================
# BLOCKED CONTROL EXECUTION
# ==================================================


@pytest.mark.parametrize("action", list(c.ControlAction))
def test_disabled_live_control(action, preferences):

    before = preferences.snapshot()

    result = execute(action, preferences)

    assert result.status == "BLOCKED"

    assert result.state_changed is False

    assert preferences.snapshot() == before

    assert_safe_result(result)


@pytest.mark.parametrize(
    "action",
    [
        c.ControlAction.STOP_NOTIFICATIONS,
        c.ControlAction.RESUME_NOTIFICATIONS,
    ],
)
def test_unauthorized_user_cannot_change_preferences(
    authorized_environment,
    preferences,
    action,
):

    before = preferences.snapshot()

    result = execute(
        action,
        preferences,
        user_id=ADMIN_USER + 1,
    )

    assert result.status == "UNAUTHORIZED"

    assert result.state_changed is False

    assert preferences.snapshot() == before

    assert_safe_result(result)


def test_unauthorized_chat_cannot_change_preferences(
    authorized_environment,
    preferences,
):

    before = preferences.snapshot()

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        preferences,
        chat_id=ADMIN_CHAT + 1,
    )

    assert result.status == "UNAUTHORIZED"

    assert preferences.snapshot() == before


def test_invalid_preference_store(
    authorized_environment,
):

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        None,
    )

    assert result.status == "PREFERENCE_ERROR"

    assert result.state_changed is False

    assert_safe_result(result)


# ==================================================
# STOP AND RESUME NOTIFICATIONS
# ==================================================


def test_stop_notifications(
    authorized_environment,
    preferences,
):

    before = preferences.snapshot()

    assert before.notifications_enabled is True

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        preferences,
    )

    after = preferences.snapshot()

    assert result.status == "APPLIED"

    assert result.state_changed is True

    assert after.notifications_enabled is False

    assert after.revision == before.revision + 1

    assert after.resource_monitoring_enabled is True

    assert after.budget_protection_enabled is True

    assert after.automatic_resend_enabled is False

    assert_safe_result(result)


def test_resume_notifications(
    authorized_environment,
    preferences,
):

    preferences.set_notifications(
        False,
        authorized=True,
    )

    before = preferences.snapshot()

    result = execute(
        c.ControlAction.RESUME_NOTIFICATIONS,
        preferences,
    )

    after = preferences.snapshot()

    assert result.status == "APPLIED"

    assert result.state_changed is True

    assert after.notifications_enabled is True

    assert after.revision == before.revision + 1

    assert after.resource_monitoring_enabled is True

    assert after.budget_protection_enabled is True

    assert after.automatic_resend_enabled is False

    assert_safe_result(result)


@pytest.mark.parametrize(
    "action,enabled",
    [
        (
            c.ControlAction.STOP_NOTIFICATIONS,
            False,
        ),
        (
            c.ControlAction.RESUME_NOTIFICATIONS,
            True,
        ),
    ],
)
def test_repeated_control_is_idempotent(
    authorized_environment,
    preferences,
    action,
    enabled,
):

    preferences.set_notifications(
        enabled,
        authorized=True,
    )

    before = preferences.snapshot()

    result = execute(action, preferences)

    after = preferences.snapshot()

    assert result.status == "UNCHANGED"

    assert result.state_changed is False

    assert before == after

    assert_safe_result(result)


def test_stop_resume_sequence(
    authorized_environment,
    preferences,
):

    initial = preferences.snapshot()

    actions = (
        c.ControlAction.STOP_NOTIFICATIONS,
        c.ControlAction.RESUME_NOTIFICATIONS,
        c.ControlAction.STOP_NOTIFICATIONS,
        c.ControlAction.RESUME_NOTIFICATIONS,
    )

    for action in actions:

        result = execute(action, preferences)

        assert result.status == "APPLIED"

        assert_safe_result(result)

    final = preferences.snapshot()

    assert final.notifications_enabled is True

    assert final.revision == initial.revision + 4

    assert final.budget_protection_enabled is True

    assert final.resource_monitoring_enabled is True

    assert final.automatic_resend_enabled is False


# ==================================================
# AUTHORIZATION REVOCATION
# ==================================================


def test_authorization_revoked_before_update(
    authorized_environment,
    preferences,
    monkeypatch,
):

    original_snapshot = NotificationPreferenceStore.snapshot

    before = original_snapshot(preferences)

    def snapshot_and_revoke(self):

        result = original_snapshot(self)

        monkeypatch.setenv(
            c.AUTHORIZATION_ENV,
            "false",
        )

        return result

    monkeypatch.setattr(
        NotificationPreferenceStore,
        "snapshot",
        snapshot_and_revoke,
    )

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        preferences,
    )

    assert result.status == "BLOCKED"

    assert result.state_changed is False

    assert original_snapshot(preferences) == before

    assert_safe_result(result)


def test_administrator_revoked_before_update(
    authorized_environment,
    preferences,
    monkeypatch,
):

    original_snapshot = NotificationPreferenceStore.snapshot

    before = original_snapshot(preferences)

    def snapshot_and_revoke(self):

        result = original_snapshot(self)

        monkeypatch.setenv(
            c.ADMIN_USER_ENV,
            str(ADMIN_USER + 1),
        )

        return result

    monkeypatch.setattr(
        NotificationPreferenceStore,
        "snapshot",
        snapshot_and_revoke,
    )

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        preferences,
    )

    assert result.status == "BLOCKED"

    assert original_snapshot(preferences) == before

    assert_safe_result(result)


# ==================================================
# PREFERENCE FAILURE HANDLING
# ==================================================


def test_preference_snapshot_failure(
    authorized_environment,
    preferences,
    monkeypatch,
):

    def fail(self):

        raise RuntimeError("Synthetic snapshot failure.")

    monkeypatch.setattr(
        NotificationPreferenceStore,
        "snapshot",
        fail,
    )

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        preferences,
    )

    assert result.status == "PREFERENCE_ERROR"

    assert "Synthetic snapshot failure" not in result.message

    assert_safe_result(result)


def test_preference_update_failure(
    authorized_environment,
    preferences,
    monkeypatch,
):

    before = preferences.snapshot()

    def fail(self, *args, **kwargs):

        raise RuntimeError("Synthetic update failure.")

    monkeypatch.setattr(
        NotificationPreferenceStore,
        "set_notifications",
        fail,
    )

    result = execute(
        c.ControlAction.STOP_NOTIFICATIONS,
        preferences,
    )

    assert result.status == "PREFERENCE_ERROR"

    assert preferences.snapshot() == before

    assert "Synthetic update failure" not in result.message

    assert_safe_result(result)


# ==================================================
# UNIMPLEMENTED OPERATIONS
# ==================================================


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
def test_unimplemented_controls_do_not_execute(
    authorized_environment,
    preferences,
    action,
):

    before = preferences.snapshot()

    result = execute(action, preferences)

    assert result.status == "NOT_IMPLEMENTED"

    assert result.state_changed is False

    assert preferences.snapshot() == before

    assert_safe_result(result)
