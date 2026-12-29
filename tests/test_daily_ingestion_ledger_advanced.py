"""Offline boundary and concurrency tests; never use the real ledger."""

from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from datetime import datetime, timezone
import pytest
from supabase_integration import daily_ingestion_ledger as l
from tests.test_daily_ingestion_ledger import candidate, claim, put, verify, ledger


def clock(monkeypatch, stamp):
    monkeypatch.setattr(l, "now", lambda: stamp)


def finish(instance, plan):
    claim(instance, plan)
    for obj in plan["objects"]:
        verify(instance, obj)
    instance.complete()


def test_monthly_cap_independent(ledger, monkeypatch):
    # Reduced test-only ceiling isolates monthly enforcement from daily limits.
    monkeypatch.setattr(l, "MONTH_LIMITS", l.LIMITS)
    clock(monkeypatch, "2025-01-01T12:00:00+00:00")
    finish(ledger, candidate("2024-12-29"))
    clock(monkeypatch, "2025-01-02T12:00:00+00:00")
    other = l.DailyIngestionLedger(ledger.path)
    plan = candidate("2024-12-30")
    claim(other, plan)
    with pytest.raises(l.DailyLedgerError, match="budget exceeded"):
        put(other, plan["objects"][0])
    assert other.snapshot()["usage"] == {
        "2025-01-01": [10, 10, 20, 500, 510],
        "2025-01": [10, 10, 20, 500, 510],
    }


@pytest.mark.parametrize(
    "first,second,same_month",
    [
        ("2025-01-01", "2025-01-02", True),
        ("2025-01-31", "2025-02-01", False),
    ],
)
def test_utc_rollover(ledger, monkeypatch, first, second, same_month):
    clock(monkeypatch, first + "T23:59:59+00:00")
    finish(ledger, candidate("2024-12-29"))
    clock(monkeypatch, second + "T00:00:00+00:00")
    other = l.DailyIngestionLedger(ledger.path)
    finish(other, candidate("2024-12-30"))
    usage = other.snapshot()["usage"]
    assert usage[first] == usage[second] == [10, 10, 20, 500, 510]
    assert usage[first[:7]] == (
        [20, 20, 40, 1000, 1020] if same_month else [10, 10, 20, 500, 510]
    )
    if not same_month:
        assert usage[second[:7]] == [10, 10, 20, 500, 510]


@pytest.mark.parametrize("different_dates", [False, True])
def test_concurrent_claims(ledger, different_dates):
    plans = [
        candidate("2024-12-29"),
        candidate("2024-12-30" if different_dates else "2024-12-29"),
    ]
    hashes = {
        p["date_scope"]: ledger.register(p, authorized=True)
        for p in plans[: 2 if different_dates else 1]
    }
    barrier = Barrier(2)

    def attempt(plan):
        instance = l.DailyIngestionLedger(ledger.path)
        barrier.wait(timeout=5)
        try:
            instance.claim(
                plan["date_scope"],
                expected_plan_sha256=hashes[plan["date_scope"]],
                authorized=True,
            )
            return True
        except l.DailyLedgerError:
            return False

    with ThreadPoolExecutor(max_workers=2) as pool:
        assert sorted(pool.map(attempt, plans)) == [False, True]
    assert (
        sum(b["status"] == "IN_PROGRESS" for b in ledger.snapshot()["batches"].values())
        == 1
    )


def test_missing_database(tmp_path):
    path = tmp_path / "missing.sqlite3"
    with pytest.raises(l.DailyLedgerError):
        l.DailyIngestionLedger(path).snapshot()
    assert not path.exists()


def test_corrupt_database(tmp_path):
    path = tmp_path / "corrupt.sqlite3"
    data = b"not a sqlite database"
    path.write_bytes(data)
    with pytest.raises(l.DailyLedgerError):
        l.DailyIngestionLedger(path).snapshot()
    assert path.read_bytes() == data


def test_interrupted_reservation_and_takeover(ledger):
    plan = candidate("2024-12-29")
    claim(ledger, plan)
    put(ledger, plan["objects"][0])
    before = ledger.snapshot()
    other = l.DailyIngestionLedger(ledger.path)
    with pytest.raises(l.DailyLedgerError):
        other.claim(
            plan["date_scope"],
            expected_plan_sha256=before["batches"][plan["date_scope"]]["plan_sha256"],
            authorized=True,
        )
    with pytest.raises(l.DailyLedgerError):
        other.confirm_upload(plan["objects"][0]["key"])
    assert other.snapshot() == before
    assert (
        before["batches"][plan["date_scope"]]["object_states"][
            plan["objects"][0]["key"]
        ]
        == "PUT_RESERVED"
    )
