"""Offline tests for measurement request-budget integration."""

from unittest.mock import Mock

import pytest
import requests

import run_extraction as extraction

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    METADATA_STAGE,
    MEASUREMENT_STAGE,
)

START = "2026-12-15T00:00:00Z"
END = "2026-12-16T00:00:00Z"


# ============================================================
# OFFLINE FIXTURES
# ============================================================


@pytest.fixture(autouse=True)
def block_network(monkeypatch):
    """Prevent accidental HTTP requests in every test."""

    monkeypatch.setattr(
        requests.sessions.Session,
        "send",
        Mock(side_effect=AssertionError("Live HTTP requests are forbidden.")),
    )


@pytest.fixture
def environment(monkeypatch, tmp_path):

    plan = [
        {
            "city_id": f"city_{i}",
            "city_name": f"City {i}",
            "sensor_id": 100 + i,
            "location_id": 200 + i,
            "location_name": f"Location {i}",
            "parameter": "pm25",
            "unit": "µg/m³",
        }
        for i in range(1, 11)
    ]

    registries = {
        "registry_dir": "synthetic-registry",
        "registry_type": "development_pilot",
        "manifest": {"run_id": "synthetic-run"},
    }

    manifest_path = tmp_path / "manifest.json"

    monkeypatch.setattr(
        extraction,
        "save_extraction_manifest",
        Mock(return_value=manifest_path),
    )

    monkeypatch.setattr(
        extraction,
        "create_budgeted_session",
        Mock(),
    )

    monkeypatch.setattr(
        extraction,
        "fetch_sensor_measurements",
        Mock(side_effect=AssertionError("Unconfigured measurement fetch.")),
    )

    return plan, registries, manifest_path


def make_result(attempts=1, measurements=None):

    if measurements is None:
        measurements = [{"value": 42.0}]

    return {
        "measurements": measurements,
        "pages_retrieved": 1,
        "pages_validated": 1,
        "api_requests_made": attempts,
        "api_reported_total": len(measurements),
        "raw_file_paths": ["synthetic.json"],
    }


def execute(environment, budget=None):

    plan, registries, _ = environment

    return extraction.execute_extraction(
        plan,
        registries,
        START,
        END,
        request_budget=budget,
    )


# ============================================================
# AUTHORIZATION AND PREFLIGHT
# ============================================================


def test_invalid_budget_type(environment):

    with pytest.raises(TypeError):
        execute(environment, {})

    extraction.fetch_sensor_measurements.assert_not_called()
    extraction.save_extraction_manifest.assert_not_called()


def test_unauthorized_budget(environment):

    budget = OpenAQRequestBudget()

    with pytest.raises(RequestAuthorizationError):
        execute(environment, budget)

    assert budget.snapshot()["total_reserved"] == 0

    extraction.fetch_sensor_measurements.assert_not_called()


def test_revoked_budget(environment):

    budget = OpenAQRequestBudget(authorized=True)
    budget.revoke()

    with pytest.raises(RequestAuthorizationError):
        execute(environment, budget)

    extraction.fetch_sensor_measurements.assert_not_called()


def test_insufficient_measurement_budget(environment):

    budget = OpenAQRequestBudget(
        measurement_limit=9,
        authorized=True,
    )

    with pytest.raises(RequestBudgetExceeded):
        execute(environment, budget)

    assert budget.snapshot()["total_reserved"] == 0

    extraction.fetch_sensor_measurements.assert_not_called()


def test_insufficient_shared_budget(environment):

    budget = OpenAQRequestBudget(
        metadata_limit=20,
        measurement_limit=20,
        total_limit=20,
        authorized=True,
    )

    for _ in range(15):
        budget.reserve(METADATA_STAGE)

    before = budget.snapshot()

    with pytest.raises(RequestBudgetExceeded):
        execute(environment, budget)

    assert budget.snapshot() == before

    extraction.fetch_sensor_measurements.assert_not_called()


# ============================================================
# SUCCESSFUL EXECUTION
# ============================================================


def test_successful_budgeted_extraction(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        assert callable(kwargs["session_factory"])

        budget.reserve(MEASUREMENT_STAGE)

        return make_result()

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, path, stop_reason = execute(environment, budget)

    assert stop_reason is None
    assert path == environment[2]
    assert len(records) == 10

    assert all(r["status"] == "success" for r in records)

    assert all(r["request_budget_protected"] is True for r in records)

    assert all(r["request_budget_reconciled"] is True for r in records)

    assert sum(r["api_requests_made"] for r in records) == 10

    assert budget.snapshot()["measurement_reserved"] == 10
    assert budget.snapshot()["metadata_reserved"] == 0

    extraction.save_extraction_manifest.assert_called_once_with(records)


def test_protected_session_factory(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        session = kwargs["session_factory"]()

        assert session is extraction.create_budgeted_session.return_value

        budget.reserve(MEASUREMENT_STAGE)

        return make_result()

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is None

    assert extraction.create_budgeted_session.call_count == 10

    extraction.create_budgeted_session.assert_called_with(
        budget=budget,
        stage=MEASUREMENT_STAGE,
    )


def test_shared_metadata_reservations_preserved(environment):

    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(15):
        budget.reserve(METADATA_STAGE)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        return make_result()

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is None

    state = budget.snapshot()

    assert state["metadata_reserved"] == 15
    assert state["measurement_reserved"] == 10
    assert state["total_reserved"] == 25
    assert state["total_remaining"] == 25


def test_exact_measurement_budget(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        for _ in range(3):
            budget.reserve(MEASUREMENT_STAGE)

        return make_result(attempts=3)

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is None

    assert len(records) == 10

    assert sum(r["api_requests_made"] for r in records) == 30

    assert budget.snapshot()["measurement_remaining"] == 0


def test_no_data_accounting(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        return make_result(measurements=[])

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is None

    assert all(r["status"] == "no_data" for r in records)

    assert budget.snapshot()["measurement_reserved"] == 10


# ============================================================
# ACCOUNTING MISMATCH PROTECTION
# ============================================================


@pytest.mark.parametrize("reported", [0, 2])
def test_accounting_mismatch(environment, reported):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        return make_result(attempts=reported)

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert records[0]["status"] == "failed"

    assert records[0]["request_budget_reconciled"] is False

    assert records[0]["client_reported_api_attempts"] == reported

    assert records[0]["api_requests_made"] == 1

    assert all(r["status"] == "not_processed" for r in records[1:])

    assert extraction.fetch_sensor_measurements.call_count == 1


def test_cross_stage_accounting_mismatch(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)
        budget.reserve(METADATA_STAGE)

        return make_result()

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert records[0]["status"] == "failed"

    assert records[0]["request_budget_reconciled"] is False


# ============================================================
# FAILURE AND INTERRUPTION
# ============================================================


def test_partial_extraction_preserved(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        raise extraction.MeasurementExtractionError(
            "Synthetic extraction failure",
            make_result(),
        )

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert records[0]["status"] == "failed"

    assert records[0]["measurement_count"] == 1

    assert records[0]["raw_file_paths"] == ["synthetic.json"]

    assert records[0]["api_requests_made"] == 1

    assert records[0]["request_budget_reconciled"] is True

    assert budget.snapshot()["measurement_reserved"] == 1


def test_unexpected_failure_preserves_budget(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        raise RuntimeError("Synthetic failure")

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert records[0]["status"] == "failed"

    assert records[0]["api_requests_made"] == 1

    assert budget.snapshot()["measurement_reserved"] == 1

    assert extraction.fetch_sensor_measurements.call_count == 1


def test_interruption_preserves_budget(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        error = KeyboardInterrupt()
        error.partial_result = make_result()

        raise error

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert records[0]["status"] == "interrupted"

    assert records[0]["measurement_count"] == 1

    assert records[0]["api_requests_made"] == 1

    assert budget.snapshot()["measurement_reserved"] == 1


def test_measurement_budget_exhaustion(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        for _ in range(4):
            budget.reserve(MEASUREMENT_STAGE)

        return make_result(attempts=4)

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert budget.snapshot()["measurement_reserved"] == 30

    assert budget.snapshot()["measurement_remaining"] == 0

    assert extraction.fetch_sensor_measurements.call_count == 8

    assert records[7]["status"] == "failed"

    assert records[7]["api_requests_made"] == 2

    assert all(r["status"] == "not_processed" for r in records[8:])

    assert sum(r["api_requests_made"] for r in records) == 30


def test_budget_rejection_not_counted_as_transport(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fake_fetch(**kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        budget.revoke()

        try:
            budget.reserve(MEASUREMENT_STAGE)

        except RequestAuthorizationError as error:

            raise extraction.MeasurementExtractionError(
                str(error),
                make_result(attempts=2),
            ) from error

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment, budget)

    assert stop_reason is not None

    assert records[0]["status"] == "failed"

    assert records[0]["client_reported_api_attempts"] == 2

    assert records[0]["api_requests_made"] == 1

    assert records[0]["request_budget_reconciled"] is False

    assert budget.snapshot()["total_reserved"] == 1


# ============================================================
# BACKWARD COMPATIBILITY
# ============================================================


def test_legacy_extraction_compatibility(environment):

    def fake_fetch(**kwargs):

        assert "session_factory" not in kwargs

        return make_result()

    extraction.fetch_sensor_measurements.side_effect = fake_fetch

    records, _, stop_reason = execute(environment)

    assert stop_reason is None

    assert len(records) == 10

    assert all(r["status"] == "success" for r in records)

    assert all("request_budget_protected" not in r for r in records)

    extraction.create_budgeted_session.assert_not_called()
