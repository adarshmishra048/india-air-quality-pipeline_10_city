"""Offline integration tests for controlled unclaimed-plan recovery."""

from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from supabase_integration import daily_transport as t
from supabase_integration import daily_ingestion as p
from supabase_integration import daily_ingestion_ledger as l

from tests.test_daily_transport_advanced import (
    environment,
    execute,
    snapshot,
    batch_status,
    usage,
)


def recover(env, *, authorized=True, checksum=None):
    return t.execute_daily(
        "offline-manifest.json",
        expected_plan_sha256=(
            p.plan_sha256(env["plan"]) if checksum is None else checksum
        ),
        authorized=authorized,
        recover_unclaimed=True,
    )


def register(env):
    ledger = env["ledger"]()

    checksum = ledger.register(
        env["plan"],
        authorized=True,
    )

    assert checksum == p.plan_sha256(env["plan"])
    assert batch_status(env) == "AVAILABLE"

    return ledger


def claim_registered(env):
    ledger = register(env)

    ledger.claim(
        env["plan"]["date_scope"],
        expected_plan_sha256=p.plan_sha256(env["plan"]),
        authorized=True,
    )

    return ledger


def assert_no_requests(env):
    env["client"].put_object.assert_not_called()
    env["client"].get_object.assert_not_called()


def test_successful_unclaimed_recovery(environment):
    env = environment

    register(env)

    assert snapshot(env)["usage"] == {}

    result = recover(env)

    assert result["status"] == "success"
    assert batch_status(env) == "COMPLETED"

    assert result["databricks_ingestion_eligible"] is True

    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10

    assert usage(env) == [
        10,
        10,
        20,
        env["plan"]["total_compressed_bytes"],
        env["plan"]["max_download_read_bytes"],
    ]

    assert len(snapshot(env)["batches"]) == 1
    assert len(env["stored"]) == 10
    assert all(stream.closed for stream in env["streams"])


def test_recovery_requires_authorization(environment):
    env = environment

    register(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env, authorized=False)

    assert snapshot(env) == before

    assert_no_requests(env)


def test_recovery_requires_environment_authorization(
    environment,
    monkeypatch,
):
    env = environment

    register(env)

    monkeypatch.delenv(t.AUTHORIZATION_ENV)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before

    assert_no_requests(env)


def test_recovery_without_registered_plan(environment):
    env = environment

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env)["batches"] == {}
    assert snapshot(env)["usage"] == {}

    assert_no_requests(env)


def test_normal_execution_cannot_recover_plan(environment):
    env = environment

    register(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert snapshot(env) == before

    assert_no_requests(env)


def test_wrong_approved_checksum(environment):
    env = environment

    register(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env, checksum="0" * 64)

    assert snapshot(env) == before

    assert_no_requests(env)


def test_changed_registered_plan(environment):
    env = environment

    register(env)

    before = snapshot(env)

    # Change a valid manifest checksum while preserving
    # the payload inventory and measurement date.
    original = env["plan"]["live_manifest_sha256"]

    env["plan"]["live_manifest_sha256"] = "b" * 64 if original != "b" * 64 else "c" * 64

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before

    assert_no_requests(env)


def test_in_progress_recovery_blocked(environment):
    env = environment

    claim_registered(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before
    assert batch_status(env) == "IN_PROGRESS"

    assert_no_requests(env)


def test_failed_recovery_blocked(environment):
    env = environment

    ledger = claim_registered(env)

    ledger.fail()

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before
    assert batch_status(env) == "FAILED"

    assert_no_requests(env)


def test_completed_recovery_blocked(environment):
    env = environment

    execute(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before
    assert batch_status(env) == "COMPLETED"

    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10


def test_insufficient_daily_budget(
    environment,
    monkeypatch,
):
    env = environment

    register(env)

    before = snapshot(env)

    # Reduce the test-only daily PUT ceiling.
    monkeypatch.setattr(
        l,
        "LIMITS",
        (9, 10, 20, 100000, 100010),
    )

    with pytest.raises(t.DailyTransportError):
        recover(env)

    after = snapshot(env)

    assert after["batches"] == before["batches"]
    assert after["usage"] == before["usage"]
    assert batch_status(env) == "AVAILABLE"

    assert_no_requests(env)


def test_insufficient_monthly_budget(
    environment,
    monkeypatch,
):
    env = environment

    register(env)

    before = snapshot(env)

    # Reduce the test-only monthly GET ceiling.
    monkeypatch.setattr(
        l,
        "MONTH_LIMITS",
        (310, 9, 620, 3100000, 3100310),
    )

    with pytest.raises(t.DailyTransportError):
        recover(env)

    after = snapshot(env)

    assert after["batches"] == before["batches"]
    assert after["usage"] == before["usage"]
    assert batch_status(env) == "AVAILABLE"

    assert_no_requests(env)


def test_existing_report_blocks_recovery(environment):
    env = environment

    register(env)

    path = t.report_path_for(env["plan"])

    original = b'{"status":"existing"}'

    path.write_bytes(original)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert path.read_bytes() == original
    assert snapshot(env) == before

    assert_no_requests(env)


def test_duplicate_recovery_blocked(environment):
    env = environment

    register(env)

    recover(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before

    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10


@pytest.mark.parametrize(
    "invalid",
    [None, 0, 1, "true", "false"],
)
def test_invalid_recovery_flag(environment, invalid):
    env = environment

    register(env)

    before = snapshot(env)

    with pytest.raises(t.DailyTransportError):
        t.execute_daily(
            "offline-manifest.json",
            expected_plan_sha256=p.plan_sha256(env["plan"]),
            authorized=True,
            recover_unclaimed=invalid,
        )

    assert snapshot(env) == before

    assert_no_requests(env)


def test_recovery_claim_failure(
    environment,
    monkeypatch,
):
    env = environment

    register(env)

    before = snapshot(env)

    monkeypatch.setattr(
        l.DailyIngestionLedger,
        "claim",
        Mock(side_effect=RuntimeError("Simulated claim failure")),
    )

    with pytest.raises(t.DailyTransportError):
        recover(env)

    assert snapshot(env) == before
    assert batch_status(env) == "AVAILABLE"

    assert_no_requests(env)
