"""Offline tests for persistent OpenAQ request accounting."""

import sqlite3

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from unittest.mock import patch

import pytest

from openaq_request_budget import (
    METADATA_STAGE,
    MEASUREMENT_STAGE,
    RequestAuthorizationError,
    RequestBudgetExceeded,
)

from openaq_request_ledger import (
    OpenAQRequestLedger,
    RequestLedgerError,
    DAILY_REQUEST_LIMIT,
    MONTHLY_REQUEST_LIMIT,
)

# ============================================================
# FIXTURES
# ============================================================


@pytest.fixture
def ledger_path(tmp_path):
    return tmp_path / "ledger" / "usage.sqlite3"


@pytest.fixture
def ledger(ledger_path):
    OpenAQRequestLedger.initialize(ledger_path)

    return OpenAQRequestLedger(
        ledger_path,
        authorized=True,
    )


@pytest.fixture(autouse=True)
def fixed_utc_clock():
    with patch.object(
        OpenAQRequestLedger,
        "_utc_now",
        return_value=datetime(
            2026,
            12,
            29,
            12,
            0,
            tzinfo=timezone.utc,
        ),
    ):
        yield


# ============================================================
# CONFIGURATION
# ============================================================


def test_approved_limits():
    assert DAILY_REQUEST_LIMIT == 50
    assert MONTHLY_REQUEST_LIMIT == 1550


def test_explicit_initialization(ledger_path):
    ledger = OpenAQRequestLedger.initialize(ledger_path)

    assert ledger_path.is_file()
    assert ledger.snapshot()["authorized"] is False
    assert ledger.snapshot()["daily_reserved"] == 0


def test_missing_ledger_not_created(ledger_path):
    with pytest.raises(RequestLedgerError):
        OpenAQRequestLedger(ledger_path)

    assert not ledger_path.exists()


def test_existing_ledger_not_overwritten(ledger, ledger_path):
    ledger.reserve(METADATA_STAGE)

    with pytest.raises(RequestLedgerError):
        OpenAQRequestLedger.initialize(ledger_path)

    assert ledger.snapshot()["daily_reserved"] == 1


@pytest.mark.parametrize(
    "authorization",
    [None, 0, 1, "true", [], {}],
)
def test_invalid_authorization(ledger, ledger_path, authorization):
    with pytest.raises(ValueError):
        OpenAQRequestLedger(
            ledger_path,
            authorized=authorization,
        )


def test_default_authorization_disabled(ledger, ledger_path):
    unauthorized = OpenAQRequestLedger(ledger_path)

    with pytest.raises(RequestAuthorizationError):
        unauthorized.reserve(METADATA_STAGE)

    assert ledger.snapshot()["daily_reserved"] == 0


# ============================================================
# REQUEST RESERVATIONS
# ============================================================


@pytest.mark.parametrize(
    "stage",
    [METADATA_STAGE, MEASUREMENT_STAGE],
)
def test_valid_reservation(ledger, stage):
    result = ledger.reserve(stage)

    assert result["stage"] == stage
    assert result["daily_reserved"] == 1
    assert result["monthly_reserved"] == 1
    assert result["daily_remaining"] == 49
    assert result["monthly_remaining"] == 1549
    assert result["effective_remaining"] == 49
    assert len(result["reservation_id"]) == 32


@pytest.mark.parametrize(
    "stage",
    [None, "", "invalid", "Metadata", 1, True, []],
)
def test_invalid_stage(ledger, stage):
    with pytest.raises(ValueError):
        ledger.reserve(stage)

    assert ledger.snapshot()["daily_reserved"] == 0


def test_unique_reservation_ids(ledger):
    first = ledger.reserve(METADATA_STAGE)
    second = ledger.reserve(MEASUREMENT_STAGE)

    assert first["reservation_id"] != second["reservation_id"]


def test_shared_stage_accounting(ledger):
    ledger.reserve(METADATA_STAGE)
    ledger.reserve(MEASUREMENT_STAGE)

    result = ledger.snapshot()

    assert result["daily_reserved"] == 2
    assert result["monthly_reserved"] == 2


def test_snapshot_independence(ledger):
    result = ledger.snapshot()
    result["daily_reserved"] = 999

    assert ledger.snapshot()["daily_reserved"] == 0


def test_snapshot_does_not_reserve(ledger):
    for _ in range(5):
        ledger.snapshot()

    assert ledger.snapshot()["daily_reserved"] == 0


# ============================================================
# PERSISTENCE
# ============================================================


def test_reservations_survive_reopening(ledger, ledger_path):
    ledger.reserve(METADATA_STAGE)
    ledger.reserve(MEASUREMENT_STAGE)

    reopened = OpenAQRequestLedger(
        ledger_path,
        authorized=True,
    )

    assert reopened.snapshot()["daily_reserved"] == 2
    assert reopened.snapshot()["monthly_reserved"] == 2


def test_committed_before_return(ledger, ledger_path):
    result = ledger.reserve(METADATA_STAGE)

    with sqlite3.connect(ledger_path) as connection:
        row = connection.execute(
            """
            SELECT stage
            FROM request_reservations
            WHERE reservation_id = ?
            """,
            (result["reservation_id"],),
        ).fetchone()

    assert row == (METADATA_STAGE,)


def test_failed_operation_not_refunded(ledger):
    with pytest.raises(RuntimeError):
        ledger.reserve(METADATA_STAGE)
        raise RuntimeError("Synthetic HTTP failure")

    assert ledger.snapshot()["daily_reserved"] == 1


def test_reservation_update_blocked(ledger, ledger_path):
    ledger.reserve(METADATA_STAGE)

    with sqlite3.connect(ledger_path) as connection:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("""
                UPDATE request_reservations
                SET stage = 'measurements'
                """)

    assert ledger.snapshot()["daily_reserved"] == 1


def test_reservation_delete_blocked(ledger, ledger_path):
    ledger.reserve(METADATA_STAGE)

    with sqlite3.connect(ledger_path) as connection:
        with pytest.raises(sqlite3.IntegrityError):
            connection.execute("DELETE FROM request_reservations")

    assert ledger.snapshot()["daily_reserved"] == 1


# ============================================================
# CUMULATIVE LIMITS
# ============================================================


def test_daily_budget_exhaustion(ledger):
    for _ in range(DAILY_REQUEST_LIMIT):
        ledger.reserve(METADATA_STAGE)

    with pytest.raises(
        RequestBudgetExceeded,
        match="daily",
    ):
        ledger.reserve(MEASUREMENT_STAGE)

    result = ledger.snapshot()

    assert result["daily_reserved"] == 50
    assert result["daily_remaining"] == 0
    assert result["effective_remaining"] == 0


def test_reopening_does_not_reset_daily_budget(
    ledger,
    ledger_path,
):
    for _ in range(DAILY_REQUEST_LIMIT):
        ledger.reserve(MEASUREMENT_STAGE)

    reopened = OpenAQRequestLedger(
        ledger_path,
        authorized=True,
    )

    with pytest.raises(RequestBudgetExceeded):
        reopened.reserve(METADATA_STAGE)


def test_utc_day_rollover(ledger):
    ledger.reserve(METADATA_STAGE)

    next_day = datetime(
        2026,
        12,
        30,
        0,
        0,
        tzinfo=timezone.utc,
    )

    with patch.object(
        OpenAQRequestLedger,
        "_utc_now",
        return_value=next_day,
    ):
        result = ledger.snapshot()

        assert result["daily_reserved"] == 0
        assert result["monthly_reserved"] == 1

        result = ledger.reserve(MEASUREMENT_STAGE)

        assert result["daily_reserved"] == 1
        assert result["monthly_reserved"] == 2


def test_utc_month_rollover(ledger):
    ledger.reserve(METADATA_STAGE)

    next_month = datetime(
        2027,
        1,
        1,
        0,
        0,
        tzinfo=timezone.utc,
    )

    with patch.object(
        OpenAQRequestLedger,
        "_utc_now",
        return_value=next_month,
    ):
        result = ledger.snapshot()

        assert result["daily_reserved"] == 0
        assert result["monthly_reserved"] == 0
        assert result["daily_remaining"] == 50
        assert result["monthly_remaining"] == 1550


def test_monthly_budget_exhaustion(ledger, ledger_path):
    # Seed synthetic historical reservations directly to
    # avoid performing 1,550 separate disk transactions.
    start = datetime(
        2026,
        12,
        1,
        tzinfo=timezone.utc,
    )

    rows = []

    for day in range(31):
        current = start + timedelta(days=day)

        for index in range(50):
            rows.append(
                (
                    f"synthetic-{day}-{index}",
                    current.isoformat(),
                    current.date().isoformat(),
                    current.strftime("%Y-%m"),
                    METADATA_STAGE,
                )
            )

    with sqlite3.connect(ledger_path) as connection:
        connection.executemany(
            """
            INSERT INTO request_reservations
            VALUES (?, ?, ?, ?, ?)
            """,
            rows,
        )

    # On December 31 both limits are exhausted.
    with patch.object(
        OpenAQRequestLedger,
        "_utc_now",
        return_value=datetime(
            2026,
            12,
            31,
            12,
            tzinfo=timezone.utc,
        ),
    ):
        result = ledger.snapshot()

        assert result["monthly_reserved"] == 1550
        assert result["monthly_remaining"] == 0
        assert result["effective_remaining"] == 0

        with pytest.raises(RequestBudgetExceeded):
            ledger.reserve(MEASUREMENT_STAGE)


# ============================================================
# DATABASE FAILURE PROTECTION
# ============================================================


def test_deleted_database_fails_closed(ledger, ledger_path):
    ledger_path.unlink()

    with pytest.raises(RequestLedgerError):
        ledger.reserve(METADATA_STAGE)

    assert not ledger_path.exists()


def test_corrupt_database_rejected(ledger_path):
    ledger_path.parent.mkdir(parents=True)
    ledger_path.write_bytes(b"not a SQLite database")

    with pytest.raises(RequestLedgerError):
        OpenAQRequestLedger(ledger_path)


def test_configuration_mismatch_rejected(
    ledger,
    ledger_path,
):
    with sqlite3.connect(ledger_path) as connection:
        connection.execute("""
            UPDATE ledger_config
            SET daily_limit = 100
            """)

    with pytest.raises(RequestLedgerError):
        ledger.reserve(METADATA_STAGE)


def test_missing_trigger_rejected(ledger, ledger_path):
    with sqlite3.connect(ledger_path) as connection:
        connection.execute("DROP TRIGGER prevent_reservation_delete")

    with pytest.raises(RequestLedgerError):
        ledger.reserve(METADATA_STAGE)


def test_missing_reservation_table_rejected(
    ledger,
    ledger_path,
):
    with sqlite3.connect(ledger_path) as connection:
        connection.execute("DROP TABLE request_reservations")

    with pytest.raises(RequestLedgerError):
        ledger.snapshot()


# ============================================================
# CONCURRENT RESERVATIONS
# ============================================================


def test_concurrent_independent_instances(ledger, ledger_path):

    def reserve_one(_):
        instance = OpenAQRequestLedger(
            ledger_path,
            authorized=True,
        )

        try:
            instance.reserve(METADATA_STAGE)
            return True

        except RequestBudgetExceeded:
            return False

    with ThreadPoolExecutor(max_workers=8) as executor:
        results = list(executor.map(reserve_one, range(80)))

    assert results.count(True) == 50
    assert results.count(False) == 30
    assert ledger.snapshot()["daily_reserved"] == 50
    assert ledger.snapshot()["monthly_reserved"] == 50
