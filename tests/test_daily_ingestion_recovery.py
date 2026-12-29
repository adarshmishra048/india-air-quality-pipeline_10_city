"""Offline tests for daily ingestion recovery diagnosis."""

import hashlib
from unittest.mock import Mock

import pytest

from supabase_integration import daily_ingestion_recovery as r
from supabase_integration import daily_ingestion_ledger as l

from tests.test_daily_ingestion_ledger import (
    candidate,
    claim,
    put,
    verify,
)


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "usage.sqlite3"

    l.initialize_daily_ledger(
        path,
        authorized=True,
    )

    return l.DailyIngestionLedger(path)


def inspect(ledger):
    return r.inspect_recovery(ledger.path)


def test_empty_ledger(ledger):
    report = inspect(ledger)

    assert report["batch_count"] == 0
    assert report["unresolved_count"] == 0
    assert report["unclaimed_count"] == 0
    assert report["completed_count"] == 0
    assert report["recovery_review_required"] is False
    assert report["cloud_requests_made"] == 0
    assert report["ledger_modified"] is False


def test_unclaimed_plan(ledger):
    plan = candidate()

    ledger.register(plan, authorized=True)

    report = inspect(ledger)

    assert report["unclaimed_count"] == 1
    assert report["unresolved_count"] == 0

    batch = report["batches"][0]

    assert batch["status"] == "AVAILABLE"
    assert batch["object_state_counts"]["AVAILABLE"] == 10
    assert batch["recovery_action"] == ("VALIDATE_AND_EXPLICITLY_CLAIM")


def test_claimed_execution(ledger):
    plan = candidate()

    claim(ledger, plan)

    report = inspect(ledger)

    assert report["unresolved_count"] == 1
    assert report["unresolved_execution_blocks_registration"] is True

    batch = report["batches"][0]

    assert batch["status"] == "IN_PROGRESS"
    assert batch["recovery_action"] == ("BLOCK_AND_INVESTIGATE")


def test_uncertain_upload(ledger):
    plan = candidate()

    claim(ledger, plan)

    obj = plan["objects"][0]

    put(ledger, obj)

    report = inspect(ledger)
    batch = report["batches"][0]

    assert batch["uncertain_upload_keys"] == [obj["key"]]

    assert batch["object_state_counts"]["PUT_RESERVED"] == 1
    assert batch["object_state_counts"]["AVAILABLE"] == 9
    assert report["budget"]["daily_used"][:3] == [1, 0, 1]


def test_confirmed_upload(ledger):
    plan = candidate()

    claim(ledger, plan)

    obj = plan["objects"][0]

    put(ledger, obj)
    ledger.confirm_upload(obj["key"])

    batch = inspect(ledger)["batches"][0]

    assert batch["confirmed_upload_keys"] == [obj["key"]]

    assert batch["uncertain_upload_keys"] == []
    assert batch["verified_object_keys"] == []


def test_unverified_download(ledger):
    plan = candidate()

    claim(ledger, plan)

    obj = plan["objects"][0]

    put(ledger, obj)
    ledger.confirm_upload(obj["key"])
    ledger.reserve_download(obj["key"])

    report = inspect(ledger)
    batch = report["batches"][0]

    assert batch["unverified_download_keys"] == [obj["key"]]

    assert batch["confirmed_upload_keys"] == [obj["key"]]

    assert batch["verified_object_keys"] == []
    assert report["budget"]["daily_used"][:3] == [1, 1, 2]


def test_verified_object(ledger):
    plan = candidate()

    claim(ledger, plan)

    obj = plan["objects"][0]

    verify(ledger, obj)

    batch = inspect(ledger)["batches"][0]

    assert batch["verified_object_keys"] == [obj["key"]]

    assert batch["unverified_download_keys"] == []
    assert batch["object_state_counts"]["VERIFIED"] == 1


def test_failed_execution(ledger):
    plan = candidate()

    claim(ledger, plan)
    put(ledger, plan["objects"][0])

    ledger.fail()

    report = inspect(ledger)

    assert report["unresolved_count"] == 1
    assert report["batches"][0]["status"] == "FAILED"
    assert report["budget"]["daily_used"][:3] == [1, 0, 1]

    assert report["automatic_resume_enabled"] is False


def test_completed_execution(ledger):
    plan = candidate()

    claim(ledger, plan)

    for obj in plan["objects"]:
        verify(ledger, obj)

    ledger.complete()

    report = inspect(ledger)
    batch = report["batches"][0]

    assert report["completed_count"] == 1
    assert report["unresolved_count"] == 0
    assert batch["status"] == "COMPLETED"
    assert batch["object_state_counts"]["VERIFIED"] == 10

    assert batch["recovery_action"] == ("VALIDATE_EXECUTION_REPORT")

    assert report["databricks_ingestion_authorized"] is False


def test_exhausted_daily_budget(ledger):
    plan = candidate()

    claim(ledger, plan)

    for obj in plan["objects"]:
        verify(ledger, obj)

    ledger.complete()

    budget = inspect(ledger)["budget"]

    assert budget["daily_used"][:3] == [10, 10, 20]

    assert budget["effective_remaining"][:3] == [0, 0, 0]


def test_missing_ledger(tmp_path):
    path = tmp_path / "missing.sqlite3"

    with pytest.raises(r.DailyRecoveryError):
        r.inspect_recovery(path)

    assert not path.exists()


def test_corrupted_ledger(tmp_path):
    path = tmp_path / "corrupted.sqlite3"

    original = b"invalid SQLite database"

    path.write_bytes(original)

    with pytest.raises(r.DailyRecoveryError):
        r.inspect_recovery(path)

    assert path.read_bytes() == original


def test_inspection_preserves_ledger(ledger):
    plan = candidate()

    claim(ledger, plan)
    put(ledger, plan["objects"][0])

    def fingerprint():
        return {
            "size": ledger.path.stat().st_size,
            "mtime": ledger.path.stat().st_mtime_ns,
            "sha256": hashlib.sha256(ledger.path.read_bytes()).hexdigest(),
        }

    before = fingerprint()

    inspect(ledger)
    inspect(ledger)

    assert fingerprint() == before


@pytest.mark.parametrize(
    "status",
    ["AVAILABLE", "IN_PROGRESS", "FAILED", "COMPLETED"],
)
def test_inspection_never_authorizes_execution(
    monkeypatch,
    status,
):
    snapshot = {
        "batches": {
            "pm25:2026-12-27": {
                "status": status,
                "plan_sha256": "a" * 64,
                "object_states": {
                    "object": ("VERIFIED" if status == "COMPLETED" else "AVAILABLE")
                },
            }
        },
        "usage": {},
        "daily_limits": l.LIMITS,
        "monthly_limits": l.MONTH_LIMITS,
    }

    factory = Mock()
    factory.return_value.snapshot.return_value = snapshot

    monkeypatch.setattr(
        r,
        "DailyIngestionLedger",
        factory,
    )

    report = r.inspect_recovery("unused.sqlite3")

    assert report["execution_authorized"] is False
    assert report["automatic_retry_enabled"] is False
    assert report["automatic_resume_enabled"] is False
    assert report["databricks_ingestion_authorized"] is False


def test_unknown_batch_status(monkeypatch):
    factory = Mock()

    factory.return_value.snapshot.return_value = {
        "batches": {"scope": {"status": "UNKNOWN"}}
    }

    monkeypatch.setattr(
        r,
        "DailyIngestionLedger",
        factory,
    )

    with pytest.raises(r.DailyRecoveryError):
        r.inspect_recovery("unused.sqlite3")


def test_unknown_object_state(monkeypatch):
    factory = Mock()

    factory.return_value.snapshot.return_value = {
        "batches": {
            "scope": {
                "status": "AVAILABLE",
                "object_states": {"object": "UNKNOWN"},
            }
        }
    }

    monkeypatch.setattr(
        r,
        "DailyIngestionLedger",
        factory,
    )

    with pytest.raises(r.DailyRecoveryError):
        r.inspect_recovery("unused.sqlite3")
