
"""Essential offline Supabase usage integration tests."""

from __future__ import annotations

import hashlib
import sqlite3

from datetime import timedelta

import pytest

from notifications import supabase_usage_collector as uc
from notifications import supabase_usage_budget as ub
from notifications import supabase_usage_catalog_cache as cc
from notifications import supabase_usage_coordinator as co
from notifications import supabase_usage_evidence as ue


# ==================================================
# FIXTURES
# ==================================================


@pytest.fixture(autouse=True)
def block_network(monkeypatch):

    def forbidden(*args, **kwargs):

        pytest.fail(
            "Network access is forbidden in offline tests."
        )

    monkeypatch.setattr(
        uc.requests.sessions.Session,
        "request",
        forbidden,
    )


@pytest.fixture
def usage_window():

    end = uc.utc_now().replace(
        minute=0,
        second=0,
        microsecond=0,
    )

    start = end - timedelta(hours=1)

    return {
        "start_at": start.isoformat(),
        "end_at": end.isoformat(),
    }


@pytest.fixture
def authorized_evidence(monkeypatch):

    monkeypatch.setattr(
        ue,
        "LIVE_USAGE_EVIDENCE_READY",
        True,
    )

    monkeypatch.setenv(
        ue.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setattr(
        uc,
        "collection_authorized",
        lambda **kwargs: (
            kwargs.get("authorized") is True
        ),
    )


@pytest.fixture
def evidence_store(tmp_path):

    store = ue.SupabaseUsageEvidenceStore(
        tmp_path / "evidence.sqlite3"
    )

    assert store.initialize() is True

    return store


@pytest.fixture
def failed_collection(usage_window):

    plan = co.build_collection_plan(
        **usage_window
    )

    result = co.build_collection_result(plan)

    result["status"] = "FAILED"

    result["failure_code"] = (
        "COLLECTION_STOPPED"
    )

    return result


# ==================================================
# COLLECTION PLAN AND AUTHORIZATION
# ==================================================


def test_collection_plan_deduplicates_meters(
    usage_window,
):

    plan = co.build_collection_plan(
        **usage_window
    )

    assert len(uc.SUPPORTED_METRICS) == 11

    assert len(
        set(uc.SUPPORTED_METRICS.values())
    ) == 9

    assert plan["execution_authorized"] is False

    assert plan["automatic_retry_enabled"] is False


def test_invalid_usage_window_is_rejected(
    usage_window,
):

    with pytest.raises(Exception):

        co.build_collection_plan(
            start_at=usage_window["end_at"],
            end_at=usage_window["start_at"],
        )


def test_collection_requires_authorization(
    usage_window,
):

    result = co.collect_supabase_usage(
        **usage_window,
        authorized=False,
    )

    assert result["status"] == "BLOCKED"

    assert result["catalog_fetch_invoked"] is False

    assert result["usage_fetch_invocation_count"] == 0

    assert result["execution_authorized"] is False


def test_persistent_collection_requires_authorization(
    usage_window,
    monkeypatch,
):

    def forbidden(*args, **kwargs):

        pytest.fail(
            "Unauthorized collection accessed evidence storage."
        )

    monkeypatch.setattr(
        ue.SupabaseUsageEvidenceStore,
        "snapshot",
        forbidden,
    )

    result = co.collect_and_record_supabase_usage(
        **usage_window,
        authorized=False,
    )

    assert result["status"] == "BLOCKED"

    assert result["evidence_persisted"] is False

    assert result["usage_fetch_invocation_count"] == 0


def test_live_interlocks_remain_disabled():

    assert uc.LIVE_SUPABASE_USAGE_COLLECTION_READY is False

    assert ub.LIVE_BUDGET_READY is False

    assert cc.LIVE_CATALOG_CACHE_READY is False

    assert co.LIVE_COORDINATOR_READY is False

    assert ue.LIVE_USAGE_EVIDENCE_READY is False


# ==================================================
# CATALOG CACHE INTEGRATION
# ==================================================


def test_cache_hit_does_not_fetch_catalog(
    monkeypatch,
):

    cache = cc.SupabaseUsageCatalogCache()

    monkeypatch.setattr(
        cc,
        "cache_authorized",
        lambda **kwargs: True,
    )

    cached = {
        "provider": "supabase",
        "catalog": {"test_meter": {}},
        "catalog_meter_count": 1,
        "expired": False,
        "execution_authorized": False,
    }

    monkeypatch.setattr(
        cache,
        "read_current",
        lambda: cached,
    )

    def forbidden(*args, **kwargs):

        pytest.fail(
            "Cache hit attempted a cloud request."
        )

    monkeypatch.setattr(
        uc,
        "execute_management_request",
        forbidden,
    )

    result = cc.get_or_fetch_catalog(
        authorized=True,
        cache=cache,
    )

    assert result["status"] == "CACHE_HIT"

    assert result["additional_cloud_requests"] == 0

    assert result["catalog"] == cached["catalog"]

    assert result["automatic_retry_enabled"] is False


def test_catalog_requires_authorization():

    with pytest.raises(
        cc.SupabaseCatalogCacheError
    ):

        cc.get_or_fetch_catalog(
            authorized=False
        )


# ==================================================
# EVIDENCE STORE INTEGRATION
# ==================================================


def test_empty_evidence_store(evidence_store):

    assert evidence_store.latest() is None

    snapshot = evidence_store.snapshot()

    assert snapshot["evidence_count"] == 0

    assert snapshot["execution_authorized"] is False


def test_evidence_requires_authorization(
    evidence_store,
    failed_collection,
):

    with pytest.raises(
        ue.SupabaseUsageEvidenceError
    ):

        evidence_store.record(
            failed_collection,
            authorized=False,
        )

    assert (
        evidence_store.snapshot()["evidence_count"]
        == 0
    )


def test_evidence_record_and_reopen(
    evidence_store,
    failed_collection,
    authorized_evidence,
):

    result = evidence_store.record(
        failed_collection,
        authorized=True,
    )

    assert result["status"] == "RECORDED"

    assert result["evidence_persisted"] is True

    assert result["execution_authorized"] is False

    reopened = ue.SupabaseUsageEvidenceStore(
        evidence_store.path
    )

    latest = reopened.latest()

    assert (
        latest["evidence_id"]
        == result["evidence_id"]
    )

    assert (
        latest["collection_result"]
        == failed_collection
    )

    assert (
        latest["payload_sha256"]
        == result["payload_sha256"]
    )


def test_duplicate_evidence_is_not_inserted(
    evidence_store,
    failed_collection,
    authorized_evidence,
):

    first = evidence_store.record(
        failed_collection,
        authorized=True,
    )

    second = evidence_store.record(
        failed_collection,
        authorized=True,
    )

    assert first["status"] == "RECORDED"

    assert second["status"] == "DUPLICATE"

    assert first["evidence_id"] == second["evidence_id"]

    assert (
        evidence_store.snapshot()["evidence_count"]
        == 1
    )


@pytest.mark.parametrize(
    "field",
    [
        "quota_verified",
        "billing_period_verified",
        "provider_freshness_verified",
        "provider_billing_verified",
        "evidence_persisted",
        "new_operations_allowed",
        "execution_authorized",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
    ],
)
def test_unsafe_evidence_flags_are_rejected(
    evidence_store,
    failed_collection,
    authorized_evidence,
    field,
):

    failed_collection[field] = True

    with pytest.raises(
        ue.SupabaseUsageEvidenceError
    ):

        evidence_store.record(
            failed_collection,
            authorized=True,
        )

    assert (
        evidence_store.snapshot()["evidence_count"]
        == 0
    )


def test_inconsistent_collection_counts_rejected(
    failed_collection,
):

    failed_collection["successful_meter_count"] = 1

    with pytest.raises(
        ue.SupabaseUsageEvidenceError
    ):

        ue.validate_collection_result(
            failed_collection
        )


def test_incomplete_success_is_rejected(
    failed_collection,
):

    failed_collection["status"] = (
        "COLLECTED_UNVERIFIED"
    )

    with pytest.raises(
        ue.SupabaseUsageEvidenceError
    ):

        ue.validate_collection_result(
            failed_collection
        )


def test_evidence_checksum(
    failed_collection,
):

    payload = ue.canonical_payload(
        failed_collection
    )

    expected = hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()

    assert ue.payload_checksum(payload) == expected


@pytest.mark.parametrize(
    "statement",
    [
        """
        UPDATE usage_evidence
        SET collection_status = 'PARTIAL'
        """,
        """
        DELETE FROM usage_evidence
        """,
    ],
)
def test_evidence_records_are_immutable(
    evidence_store,
    failed_collection,
    authorized_evidence,
    statement,
):

    evidence_store.record(
        failed_collection,
        authorized=True,
    )

    connection = sqlite3.connect(
        evidence_store.path
    )

    try:

        with pytest.raises(
            sqlite3.IntegrityError
        ):

            connection.execute(statement)

        connection.rollback()

    finally:

        connection.close()

    assert (
        evidence_store.snapshot()["evidence_count"]
        == 1
    )


# ==================================================
# COORDINATOR AND PERSISTENCE
# ==================================================


def test_coordinator_records_collection_result(
    evidence_store,
    failed_collection,
    authorized_evidence,
    usage_window,
    monkeypatch,
):

    monkeypatch.setattr(
        co,
        "coordinator_authorized",
        lambda **kwargs: True,
    )

    monkeypatch.setattr(
        co,
        "collect_supabase_usage",
        lambda **kwargs: failed_collection,
    )

    result = co.collect_and_record_supabase_usage(
        **usage_window,
        authorized=True,
        store=evidence_store,
    )

    assert result["status"] == "FAILED"

    assert result["evidence_persisted"] is True

    assert result["manual_review_required"] is True

    assert result["new_operations_allowed"] is False

    assert result["execution_authorized"] is False

    assert (
        evidence_store.snapshot()["evidence_count"]
        == 1
    )


def test_persistence_failure_requires_review(
    evidence_store,
    failed_collection,
    usage_window,
    monkeypatch,
):

    monkeypatch.setattr(
        co,
        "coordinator_authorized",
        lambda **kwargs: True,
    )

    monkeypatch.setattr(
        co,
        "collect_supabase_usage",
        lambda **kwargs: failed_collection,
    )

    def fail_record(*args, **kwargs):

        raise RuntimeError(
            "Simulated evidence persistence failure."
        )

    monkeypatch.setattr(
        evidence_store,
        "record",
        fail_record,
    )

    result = co.collect_and_record_supabase_usage(
        **usage_window,
        authorized=True,
        store=evidence_store,
    )

    assert (
        result["status"]
        == "EVIDENCE_PERSISTENCE_UNCERTAIN"
    )

    assert result["manual_review_required"] is True

    assert result["evidence_persisted"] is False

    assert result["automatic_retry_enabled"] is False

    assert result["automatic_resume_enabled"] is False

    assert result["execution_authorized"] is False


def test_missing_evidence_database_blocks_collection(
    tmp_path,
    usage_window,
    monkeypatch,
):

    store = ue.SupabaseUsageEvidenceStore(
        tmp_path / "missing.sqlite3"
    )

    monkeypatch.setattr(
        co,
        "coordinator_authorized",
        lambda **kwargs: True,
    )

    def forbidden(*args, **kwargs):

        pytest.fail(
            "Collection started without evidence storage."
        )

    monkeypatch.setattr(
        co,
        "collect_supabase_usage",
        forbidden,
    )

    with pytest.raises(Exception):

        co.collect_and_record_supabase_usage(
            **usage_window,
            authorized=True,
            store=store,
        )
