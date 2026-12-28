"""Offline tests for metadata refresh request-budget integration."""

from unittest.mock import MagicMock, Mock, patch

import pytest

import refresh_pilot_sensor_metadata as refresh

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    METADATA_STAGE,
    MEASUREMENT_STAGE,
)

# ============================================================
# BUDGET VALIDATION
# ============================================================


def test_legacy_budget_validation():
    assert refresh.validate_refresh_budget(None, 10) is None


def test_invalid_budget_type():
    with pytest.raises(TypeError):
        refresh.validate_refresh_budget({}, 10)


def test_unauthorized_budget():
    budget = OpenAQRequestBudget()

    with pytest.raises(RequestAuthorizationError):
        refresh.validate_refresh_budget(budget, 10)

    assert budget.snapshot()["total_reserved"] == 0


def test_authorized_budget():
    budget = OpenAQRequestBudget(authorized=True)

    snapshot = refresh.validate_refresh_budget(budget, 10)

    assert snapshot["authorized"] is True
    assert snapshot["metadata_remaining"] == 20
    assert snapshot["total_reserved"] == 0


def test_insufficient_metadata_budget():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(11):
        budget.reserve(METADATA_STAGE)

    before = budget.snapshot()

    with pytest.raises(RequestBudgetExceeded):
        refresh.validate_refresh_budget(budget, 10)

    assert budget.snapshot() == before


def test_exact_remaining_budget():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(10):
        budget.reserve(METADATA_STAGE)

    snapshot = refresh.validate_refresh_budget(budget, 10)

    assert snapshot["metadata_remaining"] == 10


def test_insufficient_shared_total_budget():
    budget = OpenAQRequestBudget(
        metadata_limit=20,
        measurement_limit=20,
        total_limit=20,
        authorized=True,
    )

    for _ in range(15):
        budget.reserve(MEASUREMENT_STAGE)

    with pytest.raises(RequestBudgetExceeded):
        refresh.validate_refresh_budget(budget, 10)


def test_revoked_budget():
    budget = OpenAQRequestBudget(authorized=True)
    budget.revoke()

    with pytest.raises(RequestAuthorizationError):
        refresh.validate_refresh_budget(budget, 10)


# ============================================================
# SESSION FACTORY INTEGRATION
# ============================================================


def test_legacy_session_factory():
    with patch.object(refresh, "create_session") as legacy:

        with patch.object(refresh, "create_budgeted_session") as protected:

            result = refresh.create_refresh_session()

            assert result is legacy.return_value

            legacy.assert_called_once_with()
            protected.assert_not_called()


def test_protected_session_factory():
    budget = OpenAQRequestBudget(authorized=True)

    with patch.object(refresh, "create_session") as legacy:

        with patch.object(refresh, "create_budgeted_session") as protected:

            result = refresh.create_refresh_session(budget)

            assert result is protected.return_value

            protected.assert_called_once_with(
                budget=budget,
                stage=METADATA_STAGE,
            )

            legacy.assert_not_called()


def test_protected_factory_failure_no_fallback():
    budget = OpenAQRequestBudget(authorized=True)

    with patch.object(refresh, "create_session") as legacy:

        with patch.object(
            refresh,
            "create_budgeted_session",
            side_effect=RuntimeError("Synthetic failure"),
        ):

            with pytest.raises(RuntimeError):
                refresh.create_refresh_session(budget)

            legacy.assert_not_called()


# ============================================================
# BUDGET USAGE ACCOUNTING
# ============================================================


def test_legacy_budget_usage():
    assert refresh.get_budget_usage(None, None) is None


def test_zero_budget_usage():
    budget = OpenAQRequestBudget(authorized=True)
    before = budget.snapshot()

    usage = refresh.get_budget_usage(budget, before)

    assert usage["metadata_requests_consumed"] == 0
    assert usage["total_requests_consumed"] == 0


def test_metadata_budget_usage():
    budget = OpenAQRequestBudget(authorized=True)
    before = budget.snapshot()

    for _ in range(10):
        budget.reserve(METADATA_STAGE)

    usage = refresh.get_budget_usage(budget, before)

    assert usage["metadata_requests_consumed"] == 10
    assert usage["total_requests_consumed"] == 10
    assert usage["after"]["metadata_remaining"] == 10


def test_existing_reservations_are_excluded():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(5):
        budget.reserve(METADATA_STAGE)

    before = budget.snapshot()

    for _ in range(10):
        budget.reserve(METADATA_STAGE)

    usage = refresh.get_budget_usage(budget, before)

    assert usage["metadata_requests_consumed"] == 10
    assert usage["total_requests_consumed"] == 10
    assert usage["after"]["metadata_reserved"] == 15


def test_cross_stage_usage_is_detectable():
    budget = OpenAQRequestBudget(authorized=True)
    before = budget.snapshot()

    budget.reserve(METADATA_STAGE)
    budget.reserve(MEASUREMENT_STAGE)

    usage = refresh.get_budget_usage(budget, before)

    assert usage["metadata_requests_consumed"] == 1
    assert usage["total_requests_consumed"] == 2


# ============================================================
# OFFLINE REGISTRY FIXTURE
# ============================================================


@pytest.fixture
def registry():
    cities = sorted(refresh.CITIES)

    return {
        "registry_type": "development_pilot",
        "cities": [{"city_id": city} for city in cities],
        "locations": [{"location_id": index} for index in range(1, 11)],
        "sensors": [
            {
                "sensor_id": index + 100,
                "location_id": index,
            }
            for index in range(1, 11)
        ],
        "manifest": {},
    }


@pytest.fixture
def offline_environment(monkeypatch, tmp_path, registry):
    monkeypatch.setattr(
        refresh,
        "load_registries",
        Mock(return_value=registry),
    )

    monkeypatch.setattr(
        refresh,
        "OUTPUT_DIR",
        tmp_path / "registries",
    )

    monkeypatch.setattr(
        refresh,
        "REPORT_DIR",
        tmp_path / "reports",
    )

    monkeypatch.setattr(
        refresh.time,
        "sleep",
        Mock(),
    )

    monkeypatch.setattr(
        refresh,
        "refresh_record",
        Mock(side_effect=lambda old, *args: old),
    )

    # Prevent accidental legacy network execution.
    monkeypatch.setattr(
        refresh,
        "create_session",
        Mock(side_effect=AssertionError("Legacy network session forbidden")),
    )

    session_factory = MagicMock()

    monkeypatch.setattr(
        refresh,
        "create_budgeted_session",
        session_factory,
    )

    return session_factory


# ============================================================
# DRY-RUN AND AUTHORIZATION PROTECTION
# ============================================================


def test_dry_run_no_budget_consumption(
    offline_environment,
):
    budget = OpenAQRequestBudget()
    before = budget.snapshot()

    result = refresh.refresh_registry(
        "synthetic-registry",
        execute=False,
        request_budget=budget,
    )

    assert result is None
    assert budget.snapshot() == before

    offline_environment.assert_not_called()

    assert not refresh.OUTPUT_DIR.exists()
    assert not refresh.REPORT_DIR.exists()


def test_unauthorized_execution_blocked(
    offline_environment,
):
    budget = OpenAQRequestBudget()

    with pytest.raises(RequestAuthorizationError):
        refresh.refresh_registry(
            "synthetic-registry",
            execute=True,
            request_budget=budget,
        )

    offline_environment.assert_not_called()

    assert not refresh.OUTPUT_DIR.exists()
    assert not refresh.REPORT_DIR.exists()


# ============================================================
# MOCKED METADATA EXECUTION
# ============================================================


def test_successful_budgeted_refresh(
    offline_environment,
    monkeypatch,
):
    import json

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(session, location_id, run_id):
        budget.reserve(METADATA_STAGE)

        return {
            "status": "success",
            "attempt_count": 1,
            "raw_file_paths": [],
            "error": None,
            "sensors": [],
        }

    monkeypatch.setattr(
        refresh,
        "fetch_sensors",
        Mock(side_effect=fake_fetch),
    )

    destination = refresh.refresh_registry(
        "synthetic-registry",
        execute=True,
        request_budget=budget,
    )

    assert destination.is_dir()
    assert refresh.fetch_sensors.call_count == 10

    state = budget.snapshot()

    assert state["metadata_reserved"] == 10
    assert state["measurement_reserved"] == 0
    assert state["total_remaining"] == 40
    assert state["authorized"] is True

    manifest = json.loads((destination / "manifest.json").read_text())

    assert manifest["api_requests_made"] == 10
    assert manifest["request_budget_protected"] is True
    assert manifest["request_budget_reconciled"] is True

    reports = list(refresh.REPORT_DIR.glob("*.json"))

    assert len(reports) == 1

    report = json.loads(reports[0].read_text())

    assert report["status"] == "success"
    assert report["recorded_api_attempts"] == 10
    assert report["request_budget_reconciled"] is True


def test_accounting_mismatch_blocks_publication(
    offline_environment,
    monkeypatch,
):
    import json

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(session, location_id, run_id):
        budget.reserve(METADATA_STAGE)

        return {
            "status": "success",
            "attempt_count": 2,
            "raw_file_paths": [],
            "error": None,
            "sensors": [],
        }

    monkeypatch.setattr(
        refresh,
        "fetch_sensors",
        Mock(side_effect=fake_fetch),
    )

    with pytest.raises(
        RuntimeError,
        match="does not match budget reservations",
    ):
        refresh.refresh_registry(
            "synthetic-registry",
            execute=True,
            request_budget=budget,
        )

    assert not refresh.OUTPUT_DIR.exists()
    assert budget.snapshot()["metadata_reserved"] == 10

    reports = list(refresh.REPORT_DIR.glob("*.json"))

    assert len(reports) == 1

    report = json.loads(reports[0].read_text())

    assert report["status"] == "failed"
    assert report["request_budget_reconciled"] is False


def test_failed_fetch_preserves_reservation(
    offline_environment,
    monkeypatch,
):
    import json

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(session, location_id, run_id):
        budget.reserve(METADATA_STAGE)

        return {
            "status": "failed",
            "attempt_count": 1,
            "raw_file_paths": [],
            "error": "Synthetic failure",
            "sensors": [],
        }

    monkeypatch.setattr(
        refresh,
        "fetch_sensors",
        Mock(side_effect=fake_fetch),
    )

    with pytest.raises(RuntimeError):
        refresh.refresh_registry(
            "synthetic-registry",
            execute=True,
            request_budget=budget,
        )

    assert refresh.fetch_sensors.call_count == 1
    assert budget.snapshot()["metadata_reserved"] == 1
    assert not refresh.OUTPUT_DIR.exists()

    reports = list(refresh.REPORT_DIR.glob("*.json"))

    report = json.loads(reports[0].read_text())

    assert report["status"] == "failed"
    assert report["recorded_api_attempts"] == 1
    assert report["request_budget_reconciled"] is True


def test_budget_exhaustion_stops_refresh(
    offline_environment,
    monkeypatch,
):
    import json

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(session, location_id, run_id):

        for _ in range(3):
            budget.reserve(METADATA_STAGE)

        return {
            "status": "success",
            "attempt_count": 3,
            "raw_file_paths": [],
            "error": None,
            "sensors": [],
        }

    monkeypatch.setattr(
        refresh,
        "fetch_sensors",
        Mock(side_effect=fake_fetch),
    )

    with pytest.raises(RequestBudgetExceeded):
        refresh.refresh_registry(
            "synthetic-registry",
            execute=True,
            request_budget=budget,
        )

    state = budget.snapshot()

    assert state["metadata_reserved"] == 20
    assert state["metadata_remaining"] == 0
    assert state["measurement_reserved"] == 0

    assert refresh.fetch_sensors.call_count == 7
    assert not refresh.OUTPUT_DIR.exists()

    reports = list(refresh.REPORT_DIR.glob("*.json"))

    report = json.loads(reports[0].read_text())

    assert report["status"] == "failed"
    assert report["recorded_api_attempts"] == 18

    assert report["request_budget_usage"]["metadata_requests_consumed"] == 20

    assert report["request_budget_reconciled"] is False
