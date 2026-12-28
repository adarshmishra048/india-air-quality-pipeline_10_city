"""Offline tests for live orchestrator request-budget integration."""

import hashlib
import json
from unittest.mock import Mock

import pytest
import requests

import live_pipeline_orchestrator as live

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    METADATA_STAGE,
    MEASUREMENT_STAGE,
)

DATE = "2026-12-15"
START = "2026-12-15T00:00:00Z"
END = "2026-12-16T00:00:00Z"


@pytest.fixture(autouse=True)
def block_network(monkeypatch):
    monkeypatch.setattr(
        requests.sessions.Session,
        "send",
        Mock(side_effect=AssertionError("Live HTTP requests are forbidden.")),
    )


@pytest.fixture
def environment(monkeypatch, tmp_path):

    plan = [
        {
            "sensor_id": index,
            "city_id": city,
            "location_id": index + 100,
            "parameter": "pm25",
            "unit": live.UNIT,
        }
        for index, city in enumerate(sorted(live.PILOT_CITIES), start=1)
    ]

    registry_dir = tmp_path / "registry"
    run_dir = tmp_path / "runs"

    extractor = Mock()

    monkeypatch.setattr(
        live,
        "load_extractor",
        Mock(return_value=extractor),
    )

    monkeypatch.setattr(
        live,
        "prepare_extraction",
        Mock(return_value=(plan, {}, START, END)),
    )

    monkeypatch.setattr(
        live,
        "run_pipeline",
        Mock(side_effect=AssertionError("Unexpected processing execution.")),
    )

    return {
        "plan": plan,
        "extractor": extractor,
        "registry_dir": registry_dir,
        "run_dir": run_dir,
        "tmp_path": tmp_path,
    }


def execute(env, budget=None, execute=True):

    return live.run_live_pipeline(
        env["registry_dir"],
        DATE,
        execute=execute,
        run_dir=env["run_dir"],
        silver_dir=env["tmp_path"] / "silver",
        gold_dir=env["tmp_path"] / "gold",
        request_budget=budget,
    )


def read_report(env):

    paths = list(env["run_dir"].glob("*.json"))

    assert len(paths) == 1

    return json.loads(paths[0].read_text())


def configure_extraction(
    env,
    budget,
    *,
    reported=1,
    reserved=1,
    reconciled=True,
    protected=True,
    cross_stage=False,
):

    def fake_extract(*args, **kwargs):

        if budget is not None:
            assert kwargs["request_budget"] is budget
        else:
            assert "request_budget" not in kwargs

        records = []

        for item in env["plan"]:

            if budget is not None:
                for _ in range(reserved):
                    budget.reserve(MEASUREMENT_STAGE)

            records.append(
                {
                    **item,
                    "status": "success",
                    "registry_type": "development_pilot",
                    "registry_dir": str(env["registry_dir"]),
                    "datetime_from": START,
                    "datetime_to": END,
                    "api_requests_made": reported,
                    "measurement_count": 1,
                    "request_budget_protected": protected,
                    "request_budget_reconciled": reconciled,
                }
            )

        if cross_stage:
            budget.reserve(METADATA_STAGE)

        manifest = {
            "run_id": "synthetic-extraction",
            "extractions": records,
            "total_sensors": 10,
            "processed_sensors": 10,
            "successful_sensors": 10,
            "no_data_sensors": 0,
            "failed_sensors": 0,
            "interrupted_sensors": 0,
            "unprocessed_sensors": 0,
            "partial_measurements": 0,
            "total_measurements": 10,
            "total_pages_retrieved": 10,
            "total_api_requests": reported * 10,
        }

        path = env["tmp_path"] / "extraction.json"

        path.write_text(json.dumps(manifest))

        return records, path, None

    env["extractor"].execute_extraction.side_effect = fake_extract


def configure_processing(env, budget=None, consume=False):

    def fake_process(manifest_path, *args, **kwargs):

        if consume:
            budget.reserve(MEASUREMENT_STAGE)

        digest = hashlib.sha256(manifest_path.read_bytes()).hexdigest()

        child = {
            "status": "success",
            "execution_mode": "offline_replay",
            "production_approved": False,
            "api_requests_made": 0,
            "source_extraction_run_id": ("synthetic-extraction"),
            "input_snapshot": {
                "extraction_manifest_sha256": digest,
            },
            "summary": {
                "gold_date_utc": DATE,
                "gold_daily_summaries": 10,
                "bronze_records": 10,
                "count_reconciliation": "passed",
                "lineage_validation": "passed",
                "production_safety_validation": "passed",
            },
            "silver_file": "synthetic-silver.json",
            "gold_file": "synthetic-gold.json",
        }

        path = env["tmp_path"] / "processing.json"

        path.write_text(json.dumps(child))

        return path

    live.run_pipeline.side_effect = fake_process


# ============================================================
# PREFLIGHT AND AUTHORIZATION
# ============================================================


def test_dry_run(environment):

    budget = OpenAQRequestBudget()
    before = budget.snapshot()

    assert execute(environment, budget, execute=False) is None

    assert budget.snapshot() == before
    assert not environment["run_dir"].exists()

    environment["extractor"].execute_extraction.assert_not_called()

    live.run_pipeline.assert_not_called()


def test_invalid_budget(environment):

    with pytest.raises(TypeError):
        execute(environment, {})

    assert not environment["run_dir"].exists()


def test_unauthorized_budget(environment):

    budget = OpenAQRequestBudget()

    with pytest.raises(RequestAuthorizationError):
        execute(environment, budget)

    assert budget.snapshot()["total_reserved"] == 0

    environment["extractor"].execute_extraction.assert_not_called()


def test_revoked_budget(environment):

    budget = OpenAQRequestBudget(authorized=True)
    budget.revoke()

    with pytest.raises(RequestAuthorizationError):
        execute(environment, budget)


def test_insufficient_budget(environment):

    budget = OpenAQRequestBudget(
        measurement_limit=9,
        authorized=True,
    )

    with pytest.raises(RequestBudgetExceeded):
        execute(environment, budget)

    assert budget.snapshot()["total_reserved"] == 0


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


# ============================================================
# SUCCESSFUL ORCHESTRATION
# ============================================================


def test_successful_budgeted_pipeline(environment):

    budget = OpenAQRequestBudget(authorized=True)

    configure_extraction(environment, budget)
    configure_processing(environment)

    path = execute(environment, budget)

    assert path.is_file()

    report = read_report(environment)

    assert report["status"] == "success"
    assert report["request_budget_protected"] is True
    assert report["request_budget_reconciled"] is True
    assert report["api_requests_made"] == 10

    assert all(stage["status"] == "success" for stage in report["stages"].values())

    assert budget.snapshot()["measurement_reserved"] == 10

    live.run_pipeline.assert_called_once()


def test_previous_metadata_usage_preserved(environment):

    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(15):
        budget.reserve(METADATA_STAGE)

    configure_extraction(environment, budget)
    configure_processing(environment)

    execute(environment, budget)

    report = read_report(environment)
    state = budget.snapshot()

    assert state["metadata_reserved"] == 15
    assert state["measurement_reserved"] == 10
    assert state["total_reserved"] == 25

    assert report["api_requests_made"] == 10

    assert report["request_budget_usage"]["total_requests_consumed"] == 10


def test_exact_measurement_limit(environment):

    budget = OpenAQRequestBudget(authorized=True)

    configure_extraction(
        environment,
        budget,
        reported=3,
        reserved=3,
    )

    configure_processing(environment)

    execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "success"
    assert report["api_requests_made"] == 30

    assert budget.snapshot()["measurement_remaining"] == 0


# ============================================================
# RECONCILIATION PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "reported,reserved",
    [(2, 1), (1, 2)],
)
def test_manifest_budget_mismatch(environment, reported, reserved):

    budget = OpenAQRequestBudget(authorized=True)

    configure_extraction(
        environment,
        budget,
        reported=reported,
        reserved=reserved,
    )

    with pytest.raises(Exception):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "failed"
    assert report["request_budget_reconciled"] is False
    assert report["api_requests_made"] == reserved * 10

    live.run_pipeline.assert_not_called()


@pytest.mark.parametrize(
    "protected,reconciled",
    [(False, True), (True, False)],
)
def test_invalid_record_budget_status(environment, protected, reconciled):

    budget = OpenAQRequestBudget(authorized=True)

    configure_extraction(
        environment,
        budget,
        protected=protected,
        reconciled=reconciled,
    )

    with pytest.raises(Exception):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "failed"
    assert report["request_budget_reconciled"] is False

    live.run_pipeline.assert_not_called()


def test_cross_stage_budget_mismatch(environment):

    budget = OpenAQRequestBudget(authorized=True)

    configure_extraction(
        environment,
        budget,
        cross_stage=True,
    )

    with pytest.raises(Exception):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "failed"
    assert report["request_budget_reconciled"] is False

    live.run_pipeline.assert_not_called()


# ============================================================
# FAILURE AND INTERRUPTION
# ============================================================


def test_extraction_failure_preserves_usage(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def fail(*args, **kwargs):

        budget.reserve(MEASUREMENT_STAGE)
        budget.reserve(MEASUREMENT_STAGE)

        raise RuntimeError("Synthetic extraction failure")

    environment["extractor"].execute_extraction.side_effect = fail

    with pytest.raises(RuntimeError):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "failed"
    assert report["api_requests_made"] == 2
    assert budget.snapshot()["measurement_reserved"] == 2

    live.run_pipeline.assert_not_called()


def test_interruption_preserves_usage(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def interrupt(*args, **kwargs):

        budget.reserve(MEASUREMENT_STAGE)

        raise KeyboardInterrupt()

    environment["extractor"].execute_extraction.side_effect = interrupt

    with pytest.raises(KeyboardInterrupt):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "interrupted"
    assert report["api_requests_made"] == 1

    live.run_pipeline.assert_not_called()


def test_budget_exhaustion(environment):

    budget = OpenAQRequestBudget(authorized=True)

    def exhaust(*args, **kwargs):

        for _ in range(31):
            budget.reserve(MEASUREMENT_STAGE)

    environment["extractor"].execute_extraction.side_effect = exhaust

    with pytest.raises(RequestBudgetExceeded):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "failed"
    assert report["api_requests_made"] == 30

    assert budget.snapshot()["measurement_remaining"] == 0

    live.run_pipeline.assert_not_called()


def test_processing_budget_change_detected(environment):

    budget = OpenAQRequestBudget(authorized=True)

    configure_extraction(environment, budget)

    configure_processing(
        environment,
        budget=budget,
        consume=True,
    )

    with pytest.raises(Exception):
        execute(environment, budget)

    report = read_report(environment)

    assert report["status"] == "failed"
    assert report["request_budget_reconciled"] is False
    assert report["api_requests_made"] == 11


# ============================================================
# BACKWARD COMPATIBILITY
# ============================================================


def test_legacy_execution(environment):

    configure_extraction(environment, None)
    configure_processing(environment)

    execute(environment)

    report = read_report(environment)

    assert report["status"] == "success"
    assert report["api_requests_made"] == 10

    assert "request_budget_protected" not in report
