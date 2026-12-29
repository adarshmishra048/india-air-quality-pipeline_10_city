"""Offline integration tests for completed report recovery."""

import hashlib
import json

from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest

from supabase_integration import daily_ingestion_recovery as r
from supabase_integration import daily_transport as t
from supabase_integration import daily_ingestion as p

from tests.test_daily_transport_advanced import (
    environment,
    execute,
    snapshot,
    batch_status,
)


def recover(env, *, authorized=True, checksum=None, ledger_path=None):
    return r.recover_completed_report(
        "offline-manifest.json",
        expected_plan_sha256=(
            p.plan_sha256(env["plan"]) if checksum is None else checksum
        ),
        authorized=authorized,
        ledger_path=(env["ledger"]().path if ledger_path is None else ledger_path),
    )


def report_path(env):
    return t.REPORT_DIR / (env["plan"]["measurement_date_utc"] + ".json")


def fingerprint(path):
    return {
        "size": path.stat().st_size,
        "mtime": path.stat().st_mtime_ns,
        "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
    }


def assert_no_requests(env):
    env["client"].put_object.assert_not_called()
    env["client"].get_object.assert_not_called()


def assert_no_additional_requests(env):
    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10


@pytest.fixture
def completed(environment, monkeypatch):
    """Simulate completion followed by report persistence failure."""

    env = environment

    with monkeypatch.context() as patch:
        patch.setattr(
            t,
            "persist_report",
            Mock(side_effect=OSError("Simulated disk failure")),
        )

        with pytest.raises(
            t.DailyTransportError,
            match="Report persistence failed",
        ):
            execute(env)

    assert batch_status(env) == "COMPLETED"
    assert not report_path(env).exists()

    assert_no_additional_requests(env)

    return env


def test_successful_report_recovery(completed):
    env = completed

    result = recover(env)

    assert result["status"] == "success"
    assert result["report_reconstructed"] is True

    assert result["execution_mode"] == ("reconstructed_completed_ledger_evidence")

    assert result["plan_sha256"] == p.plan_sha256(env["plan"])
    assert result["date_scope"] == env["plan"]["date_scope"]

    assert result["extraction_run_id"] == (env["plan"]["extraction_run_id"])

    assert result["live_run_id"] == env["plan"]["live_run_id"]

    path = Path(result["report_path"])

    assert path == report_path(env)
    assert path.is_file()

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored["report_reconstructed"] is True
    assert stored["status"] == "success"
    assert (
        stored["ledger"]["batches"][env["plan"]["date_scope"]]["status"] == "COMPLETED"
    )

    assert_no_additional_requests(env)


def test_recovery_preserves_ledger(completed):
    env = completed

    path = env["ledger"]().path

    before = fingerprint(path)
    before_snapshot = snapshot(env)

    recover(env)

    assert fingerprint(path) == before
    assert snapshot(env) == before_snapshot

    assert_no_additional_requests(env)


def test_recovery_preserves_budget(completed):
    env = completed

    before = snapshot(env)["usage"]

    result = recover(env)

    assert snapshot(env)["usage"] == before
    assert result["ledger"]["usage"] == before

    assert result["cloud_requests_made"] == 0
    assert result["ledger_modified"] is False

    assert_no_additional_requests(env)


def test_no_fabricated_execution_timestamps(completed):
    env = completed

    before = datetime.now(timezone.utc)

    result = recover(env)

    after = datetime.now(timezone.utc)

    assert result["started_at_utc"] is None
    assert result["completed_at_utc"] is None

    recovered_at = datetime.fromisoformat(result["reconstructed_at_utc"])

    assert recovered_at.utcoffset() == (timezone.utc.utcoffset(None))

    assert before <= recovered_at <= after


def test_recovery_does_not_authorize_downstream(completed):
    result = recover(completed)

    assert result["databricks_ingestion_eligible"] is False
    assert result["databricks_ingestion_authorized"] is False
    assert result["execution_authorized"] is False
    assert result["production_enabled"] is False
    assert result["automatic_retry_enabled"] is False


@pytest.mark.parametrize(
    "authorization",
    [False, None, 0, 1, "true", "false"],
)
def test_explicit_authorization_required(
    completed,
    authorization,
):
    env = completed

    before = snapshot(env)

    with pytest.raises(r.DailyRecoveryError):
        recover(env, authorized=authorization)

    assert not report_path(env).exists()
    assert snapshot(env) == before

    assert_no_additional_requests(env)


def test_wrong_approved_checksum(completed):
    env = completed

    before = snapshot(env)

    with pytest.raises(
        r.DailyRecoveryError,
        match="Approved plan checksum mismatch",
    ):
        recover(env, checksum="0" * 64)

    assert not report_path(env).exists()
    assert snapshot(env) == before

    assert_no_additional_requests(env)


def test_changed_registered_plan(completed):
    env = completed

    before = snapshot(env)

    original = env["plan"]["live_manifest_sha256"]

    env["plan"]["live_manifest_sha256"] = "b" * 64 if original != "b" * 64 else "c" * 64

    with pytest.raises(
        r.DailyRecoveryError,
        match="Stored plan checksum mismatch",
    ):
        recover(env)

    assert not report_path(env).exists()
    assert snapshot(env) == before

    assert_no_additional_requests(env)


def test_unregistered_plan(environment):
    env = environment

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert snapshot(env)["batches"] == {}
    assert snapshot(env)["usage"] == {}

    assert not report_path(env).exists()

    assert_no_requests(env)


@pytest.mark.parametrize(
    "status",
    ["AVAILABLE", "IN_PROGRESS", "FAILED"],
)
def test_incomplete_batch_blocked(environment, status):
    env = environment

    ledger = env["ledger"]()

    checksum = ledger.register(
        env["plan"],
        authorized=True,
    )

    if status in ("IN_PROGRESS", "FAILED"):
        ledger.claim(
            env["plan"]["date_scope"],
            expected_plan_sha256=checksum,
            authorized=True,
        )

    if status == "FAILED":
        ledger.fail()

    assert batch_status(env) == status

    before = snapshot(env)

    with pytest.raises(
        r.DailyRecoveryError,
        match="Only completed batches",
    ):
        recover(env)

    assert snapshot(env) == before
    assert not report_path(env).exists()

    assert_no_requests(env)


def test_existing_valid_report_blocked(environment):
    env = environment

    execute(env)

    path = report_path(env)

    before = fingerprint(path)

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert fingerprint(path) == before

    assert_no_additional_requests(env)


def test_existing_corrupted_report_blocked(completed):
    env = completed

    path = report_path(env)

    original = b"{invalid JSON"

    path.write_bytes(original)

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert path.read_bytes() == original

    assert_no_additional_requests(env)


def test_report_symlink_blocked(completed, tmp_path):
    env = completed

    target = tmp_path / "protected.json"

    original = b"protected evidence"

    target.write_bytes(original)

    path = report_path(env)
    path.symlink_to(target)

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert path.is_symlink()
    assert target.read_bytes() == original

    assert_no_additional_requests(env)


def test_missing_ledger_blocked(completed, tmp_path):
    env = completed

    missing = tmp_path / "missing.sqlite3"

    with pytest.raises(r.DailyRecoveryError):
        recover(env, ledger_path=missing)

    assert not missing.exists()
    assert not report_path(env).exists()

    assert_no_additional_requests(env)


def test_corrupted_ledger_blocked(completed, tmp_path):
    env = completed

    corrupted = tmp_path / "corrupted.sqlite3"

    original = b"invalid SQLite database"

    corrupted.write_bytes(original)

    with pytest.raises(r.DailyRecoveryError):
        recover(env, ledger_path=corrupted)

    assert corrupted.read_bytes() == original
    assert not report_path(env).exists()

    assert_no_additional_requests(env)


def test_report_persistence_failure(completed, monkeypatch):
    env = completed

    before = snapshot(env)

    monkeypatch.setattr(
        t,
        "persist_report",
        Mock(side_effect=OSError("Simulated disk failure")),
    )

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert snapshot(env) == before
    assert batch_status(env) == "COMPLETED"
    assert not report_path(env).exists()

    assert_no_additional_requests(env)


def test_duplicate_report_recovery_blocked(completed):
    env = completed

    recover(env)

    path = report_path(env)

    before = fingerprint(path)

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert fingerprint(path) == before

    assert_no_additional_requests(env)


def test_verified_inventory_mismatch(completed, monkeypatch):
    env = completed

    altered = snapshot(env)

    batch = altered["batches"][env["plan"]["date_scope"]]

    key = next(iter(batch["object_states"]))

    batch["object_states"][key] = "GET_RESERVED"

    factory = Mock()
    factory.return_value.snapshot.return_value = altered

    monkeypatch.setattr(r, "DailyIngestionLedger", factory)

    with pytest.raises(
        r.DailyRecoveryError,
        match="Verified object inventory mismatch",
    ):
        recover(env)

    assert not report_path(env).exists()

    assert_no_additional_requests(env)


def test_original_artifact_validation_failure(
    completed,
    monkeypatch,
):
    env = completed

    before = snapshot(env)

    monkeypatch.setattr(
        r.planner,
        "prepare_daily_batch",
        Mock(side_effect=ValueError("Invalid original artifact")),
    )

    with pytest.raises(r.DailyRecoveryError):
        recover(env)

    assert snapshot(env) == before
    assert not report_path(env).exists()

    assert_no_additional_requests(env)
