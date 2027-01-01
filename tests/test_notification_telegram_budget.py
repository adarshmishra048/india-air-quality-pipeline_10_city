"""Essential offline tests for persistent Telegram request budgets."""

import socket
import sqlite3
import subprocess

from concurrent.futures import ThreadPoolExecutor
from unittest.mock import MagicMock

import pytest
import requests

from notifications import telegram_budget as b
from notifications import telegram_transport as t

POLL = t.TelegramMethod.GET_UPDATES

CALLBACK = t.TelegramMethod.ANSWER_CALLBACK

SEND = t.TelegramMethod.SEND_MESSAGE


# ==================================================
# OFFLINE SAFETY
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

    monkeypatch.setattr(b, "LIVE_BUDGET_READY", False)

    monkeypatch.setattr(t, "LIVE_TRANSPORT_READY", False)

    for variable in (
        b.AUTHORIZATION_ENV,
        t.AUTHORIZATION_ENV,
        t.TOKEN_ENV,
    ):

        monkeypatch.delenv(
            variable,
            raising=False,
        )


@pytest.fixture
def authorized_environment(monkeypatch):

    monkeypatch.setattr(
        b,
        "LIVE_BUDGET_READY",
        True,
    )

    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        True,
    )

    monkeypatch.setenv(
        b.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setenv(
        t.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setenv(
        t.TOKEN_ENV,
        "123456789:" + "offline_test_only_" * 3,
    )


@pytest.fixture
def small_limits(monkeypatch):

    daily = {
        POLL: 3,
        CALLBACK: 2,
        SEND: 2,
    }

    monthly = {
        POLL: 6,
        CALLBACK: 4,
        SEND: 4,
    }

    monkeypatch.setattr(
        b,
        "DAILY_LIMITS",
        daily,
    )

    monkeypatch.setattr(
        b,
        "MONTHLY_LIMITS",
        monthly,
    )

    monkeypatch.setattr(
        t,
        "DAILY_REQUEST_LIMIT",
        sum(daily.values()),
    )

    monkeypatch.setattr(
        t,
        "MONTHLY_REQUEST_LIMIT",
        sum(monthly.values()),
    )


@pytest.fixture
def ledger(tmp_path):

    path = tmp_path / "telegram" / "usage.sqlite3"

    instance = b.TelegramRequestLedger(path)

    instance.initialize()

    return instance


# ==================================================
# PERSISTENCE AND READ-ONLY SNAPSHOTS
# ==================================================


def test_persistent_reservations(
    authorized_environment,
    ledger,
):

    assert (
        ledger.reserve(
            POLL,
            authorized=True,
        )
        is True
    )

    assert (
        ledger.reserve(
            SEND,
            authorized=True,
        )
        is True
    )

    reopened = b.TelegramRequestLedger(ledger.path)

    snapshot = reopened.snapshot()

    assert snapshot["daily_reserved"] == 2

    assert snapshot["monthly_reserved"] == 2

    assert snapshot["categories"][POLL.value]["daily_reserved"] == 1

    assert snapshot["categories"][SEND.value]["daily_reserved"] == 1

    assert snapshot["automatic_refund_enabled"] is False

    assert snapshot["provider_billing_verified"] is False


def test_initialization_does_not_reset_usage(
    authorized_environment,
    ledger,
):

    ledger.reserve(
        POLL,
        authorized=True,
    )

    ledger.initialize()

    assert ledger.snapshot()["daily_reserved"] == 1


def test_snapshot_is_read_only(ledger):

    with ledger._transaction() as connection:

        assert connection.execute("PRAGMA query_only").fetchone()[0] == 1

        with pytest.raises(sqlite3.OperationalError):

            connection.execute("""
                DELETE FROM telegram_request_reservations
                """)


# ==================================================
# AUTHORIZATION AND FAIL-CLOSED BEHAVIOUR
# ==================================================


def test_disabled_budget_cannot_reserve(ledger):

    with pytest.raises(b.TelegramBudgetError):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    assert ledger.snapshot()["daily_reserved"] == 0


@pytest.mark.parametrize(
    "variable",
    [
        b.AUTHORIZATION_ENV,
        t.AUTHORIZATION_ENV,
    ],
)
def test_missing_authorization_blocks_reservation(
    authorized_environment,
    ledger,
    monkeypatch,
    variable,
):

    monkeypatch.delenv(variable)

    with pytest.raises(b.TelegramBudgetError):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    assert ledger.snapshot()["daily_reserved"] == 0


def test_explicit_authorization_required(
    authorized_environment,
    ledger,
):

    with pytest.raises(b.TelegramBudgetError):

        ledger.reserve(
            POLL,
            authorized=False,
        )

    assert ledger.snapshot()["daily_reserved"] == 0


def test_missing_ledger_is_not_created(
    authorized_environment,
    tmp_path,
):

    path = tmp_path / "missing.sqlite3"

    instance = b.TelegramRequestLedger(path)

    with pytest.raises(Exception):

        instance.reserve(
            POLL,
            authorized=True,
        )

    assert not path.exists()


# ==================================================
# DAILY AND MONTHLY BUDGET ENFORCEMENT
# ==================================================


@pytest.mark.parametrize(
    "method",
    [POLL, CALLBACK, SEND],
)
def test_daily_category_exhaustion(
    authorized_environment,
    small_limits,
    ledger,
    method,
):

    limit = b.DAILY_LIMITS[method]

    for _ in range(limit):

        assert (
            ledger.reserve(
                method,
                authorized=True,
            )
            is True
        )

    with pytest.raises(
        b.TelegramBudgetError,
        match="Daily Telegram category budget exhausted",
    ):

        ledger.reserve(
            method,
            authorized=True,
        )

    snapshot = ledger.snapshot()

    assert snapshot["daily_reserved"] == limit

    assert snapshot["categories"][method.value]["daily_remaining"] == 0


def test_polling_cannot_consume_delivery_budget(
    authorized_environment,
    small_limits,
    ledger,
):

    for _ in range(b.DAILY_LIMITS[POLL]):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    with pytest.raises(b.TelegramBudgetError):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    assert (
        ledger.reserve(
            SEND,
            authorized=True,
        )
        is True
    )

    assert (
        ledger.reserve(
            CALLBACK,
            authorized=True,
        )
        is True
    )

    snapshot = ledger.snapshot()

    assert snapshot["daily_reserved"] == 5

    assert snapshot["categories"][SEND.value]["daily_remaining"] == 1

    assert snapshot["categories"][CALLBACK.value]["daily_remaining"] == 1


def set_period(monkeypatch, day):

    monkeypatch.setattr(
        b,
        "current_period",
        lambda: (
            day,
            day[:7],
            day + "T12:00:00+00:00",
        ),
    )


def test_daily_and_monthly_rollover(
    authorized_environment,
    small_limits,
    ledger,
    monkeypatch,
):

    set_period(
        monkeypatch,
        "2026-01-01",
    )

    for _ in range(3):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    set_period(
        monkeypatch,
        "2026-01-02",
    )

    snapshot = ledger.snapshot()

    assert snapshot["daily_reserved"] == 0

    assert snapshot["monthly_reserved"] == 3

    for _ in range(3):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    set_period(
        monkeypatch,
        "2026-01-03",
    )

    with pytest.raises(
        b.TelegramBudgetError,
        match="Monthly Telegram category budget exhausted",
    ):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    snapshot = ledger.snapshot()

    assert snapshot["daily_reserved"] == 0

    assert snapshot["monthly_reserved"] == 6

    set_period(
        monkeypatch,
        "2026-02-01",
    )

    snapshot = ledger.snapshot()

    assert snapshot["daily_reserved"] == 0

    assert snapshot["monthly_reserved"] == 0

    assert (
        ledger.reserve(
            POLL,
            authorized=True,
        )
        is True
    )


# ==================================================
# CONCURRENT RESERVATIONS
# ==================================================


def test_concurrent_reservations_cannot_exceed_limit(
    authorized_environment,
    small_limits,
    ledger,
):

    def reserve(_):

        instance = b.TelegramRequestLedger(ledger.path)

        try:

            return instance.reserve(
                POLL,
                authorized=True,
            )

        except b.TelegramBudgetError as error:

            assert "budget exhausted" in str(error)

            return False

    with ThreadPoolExecutor(max_workers=8) as executor:

        results = list(
            executor.map(
                reserve,
                range(24),
            )
        )

    assert results.count(True) == 3

    assert results.count(False) == 21

    assert ledger.snapshot()["daily_reserved"] == 3


# ==================================================
# LEDGER INTEGRITY
# ==================================================


@pytest.mark.parametrize(
    "statement",
    [
        """
        UPDATE telegram_request_reservations
        SET method = 'sendMessage'
        """,
        """
        DELETE FROM telegram_request_reservations
        """,
    ],
)
def test_reservations_are_immutable(
    authorized_environment,
    ledger,
    statement,
):

    ledger.reserve(
        POLL,
        authorized=True,
    )

    with sqlite3.connect(ledger.path) as connection:

        with pytest.raises(
            sqlite3.IntegrityError,
            match="Immutable request reservation",
        ):

            connection.execute(statement)

    assert ledger.snapshot()["daily_reserved"] == 1


def test_modified_schema_blocks_reservations(
    authorized_environment,
    ledger,
):

    with sqlite3.connect(ledger.path) as connection:

        connection.execute("""
            DROP TRIGGER telegram_reservations_no_delete
            """)

    with pytest.raises(
        b.TelegramBudgetError,
        match="Unexpected Telegram ledger schema",
    ):

        ledger.reserve(
            POLL,
            authorized=True,
        )


def test_future_reservation_blocks_execution(
    authorized_environment,
    ledger,
):

    with sqlite3.connect(ledger.path) as connection:

        connection.execute(
            """
            INSERT INTO telegram_request_reservations (
                method,
                utc_day,
                utc_month,
                reserved_at_utc
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                POLL.value,
                "2099-01-01",
                "2099-01",
                "2099-01-01T12:00:00+00:00",
            ),
        )

    with pytest.raises(
        b.TelegramBudgetError,
        match="Invalid stored Telegram reservation period",
    ):

        ledger.reserve(
            POLL,
            authorized=True,
        )


# ==================================================
# REAL LEDGER / MOCKED TRANSPORT INTEGRATION
# ==================================================


def test_transport_reserves_before_request_and_never_refunds(
    authorized_environment,
    small_limits,
    ledger,
    monkeypatch,
):

    monkeypatch.setattr(
        b,
        "TelegramRequestLedger",
        lambda: ledger,
    )

    session = MagicMock()

    session.__enter__.return_value = session

    def simulated_request(*args, **kwargs):

        snapshot = ledger.snapshot()

        assert snapshot["daily_reserved"] == 1

        raise requests.Timeout("Synthetic request timeout.")

    session.post.side_effect = simulated_request

    monkeypatch.setattr(
        t,
        "build_session",
        lambda: session,
    )

    result = t.execute_request(
        POLL,
        t.build_poll_payload(),
        authorized=True,
    )

    assert result.status == "REQUEST_UNCERTAIN"

    assert result.request_attempted is True

    assert result.automatic_retry_enabled is False

    session.post.assert_called_once()

    assert ledger.snapshot()["daily_reserved"] == 1


def test_transport_blocks_when_budget_exhausted(
    authorized_environment,
    small_limits,
    ledger,
    monkeypatch,
):

    for _ in range(b.DAILY_LIMITS[POLL]):

        ledger.reserve(
            POLL,
            authorized=True,
        )

    monkeypatch.setattr(
        b,
        "TelegramRequestLedger",
        lambda: ledger,
    )

    factory = MagicMock()

    monkeypatch.setattr(
        t,
        "build_session",
        factory,
    )

    result = t.execute_request(
        POLL,
        t.build_poll_payload(),
        authorized=True,
    )

    assert result.status == "BUDGET_BLOCKED"

    assert result.request_attempted is False

    factory.assert_not_called()

    assert ledger.snapshot()["daily_reserved"] == 3
