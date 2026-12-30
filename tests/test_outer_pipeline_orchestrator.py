"""Offline integration tests for outer pipeline orchestration."""

import json
import socket
import subprocess

from pathlib import Path
from unittest.mock import Mock

import pytest

import end_to_end_pipeline_orchestrator as e

from pipeline_lock import (
    acquire_pipeline_lock,
    PipelineLockError,
)

DATE = "2026-12-15"
SCOPE = f"pm25:{DATE}"

PLAN = "a" * 64
REQUEST = "b" * 64
REPORT = "c" * 64

RUN_ID = 123456789

JOB_ID = e.job_transport.h.JOB_ID


@pytest.fixture(autouse=True)
def prohibit_external_execution(monkeypatch):
    """Prevent real subprocess and network operations."""

    blocked = Mock(side_effect=AssertionError("Real external execution is prohibited."))

    monkeypatch.setattr(subprocess, "Popen", blocked)

    monkeypatch.setattr(
        socket,
        "create_connection",
        blocked,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect",
        blocked,
    )

    yield

    blocked.assert_not_called()


@pytest.fixture
def environment(tmp_path, monkeypatch):

    registry = tmp_path / "registry"
    registry.mkdir()

    lock_path = tmp_path / "locks" / "pipeline.lock"

    report_dir = tmp_path / "reports"

    monkeypatch.setattr(
        e,
        "END_TO_END_LOCK_PATH",
        lock_path,
    )

    original_persist = e.persist_final_execution_report

    def persist(report):
        return original_persist(
            report,
            report_dir=report_dir,
        )

    monkeypatch.setattr(
        e,
        "persist_final_execution_report",
        persist,
    )

    # Provider authorization is isolated for this test.
    # The actual development interlock remains disabled.

    monkeypatch.setattr(
        e.daily_transport,
        "authorize",
        Mock(),
    )

    monkeypatch.setattr(
        e.job_transport,
        "authorize",
        Mock(),
    )

    forbidden = Mock(
        side_effect=AssertionError("Unexpected persistent or cloud operation.")
    )

    monkeypatch.setattr(
        e,
        "inspect_downstream_ledgers",
        forbidden,
    )

    monkeypatch.setattr(
        e.job_transport,
        "execute_cli",
        forbidden,
    )

    candidate = {
        "extraction_action": ("REUSE_VALIDATED_EXTRACTION"),
        "ingestion_plan_sha256": PLAN,
        "supabase_status": "COMPLETED",
        "databricks_status": "NOT_REGISTERED",
    }

    planner = Mock(return_value=candidate)

    monkeypatch.setattr(
        e,
        "prepare_execution_plan",
        planner,
    )

    common = {
        "schema_version": e.SCHEMA_VERSION,
        "date_utc": DATE,
        "date_scope": SCOPE,
        "live_run_manifest": "synthetic-live.json",
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }

    checksums = {
        "plan_sha256": PLAN,
        "request_sha256": REQUEST,
        "report_sha256": REPORT,
    }

    counts = {
        "verified_object_count": 10,
        "total_measurements": 960,
    }

    extraction = {
        **common,
        "stage": "extraction",
        "status": "REUSED",
        "openaq_api_requests_made": 0,
    }

    ingestion = {
        **common,
        **counts,
        "stage": "supabase_ingestion",
        "status": "REUSED",
        "plan_sha256": PLAN,
        "report_sha256": REPORT,
        "new_cloud_requests_made": 0,
        "ledger_evidence_verified": True,
        "execution_report_verified": True,
    }

    handoff = {
        **common,
        **checksums,
        **counts,
        "stage": "databricks_handoff",
        "status": "PREPARED",
        "job_id": JOB_ID,
        "databricks_ledger_status": "NOT_REGISTERED",
        "cloud_requests_made": 0,
    }

    submission = {
        **common,
        **checksums,
        **counts,
        "stage": "databricks_submission",
        "status": "SUBMITTED",
        "job_id": JOB_ID,
        "run_id": RUN_ID,
        "databricks_ledger_status": "SUBMITTED",
        "ledger_evidence_verified": True,
        "submission_performed": True,
        "new_submission_requests": 1,
        "monitoring_required": True,
        "submission": object(),
    }

    monitoring = {
        **common,
        **checksums,
        **counts,
        "stage": "databricks_monitoring",
        "status": "COMPLETED",
        "job_id": JOB_ID,
        "run_id": RUN_ID,
        "databricks_ledger_status": "COMPLETED",
        "ledger_evidence_verified": True,
        "monitoring_performed": True,
        "new_monitor_requests": 3,
        "new_submission_requests": 1,
        "monitoring_elapsed_seconds": 61.5,
        "lifecycle_state": "TERMINATED",
        "result_state": "SUCCESS",
        "execution_successful": True,
        "manual_review_required": False,
        "automatic_cancellation_enabled": False,
    }

    sequence = []

    stages = {
        "extraction": extraction,
        "supabase_ingestion": ingestion,
        "databricks_handoff": handoff,
        "databricks_submission": submission,
        "databricks_monitoring": monitoring,
    }

    function_names = {
        "extraction": "execute_extraction_stage",
        "supabase_ingestion": "execute_ingestion_stage",
        "databricks_handoff": "prepare_databricks_stage",
        "databricks_submission": ("execute_databricks_submission_stage"),
        "databricks_monitoring": ("execute_databricks_monitoring_stage"),
    }

    mocks = {}

    def make_stage(name):

        def execute(*args, **kwargs):

            # Verify that the real outer lock is held
            # throughout every execution stage.

            with pytest.raises(PipelineLockError):

                with acquire_pipeline_lock(
                    lock_path=lock_path,
                    extraction_date=DATE,
                ):
                    pytest.fail("Outer execution lock was not held.")

            sequence.append(name)

            return stages[name]

        return Mock(side_effect=execute)

    for name, function_name in function_names.items():

        mock = make_stage(name)

        monkeypatch.setattr(
            e,
            function_name,
            mock,
        )

        mocks[name] = mock

    yield {
        "registry": registry,
        "lock_path": lock_path,
        "report_dir": report_dir,
        "candidate": candidate,
        "planner": planner,
        "sequence": sequence,
        "stages": stages,
        "mocks": mocks,
    }

    forbidden.assert_not_called()

    assert e.job_transport.LIVE_TRANSPORT_READY is False


def run_pipeline(env, **overrides):

    arguments = {
        "registry_dir": env["registry"],
        "extraction_date": DATE,
        "mode": "end_to_end",
        "authorize_openaq": True,
        "authorize_supabase": True,
        "authorize_databricks": True,
        "expected_plan_sha256": PLAN,
        "expected_request_sha256": REQUEST,
        "expected_report_sha256": REPORT,
    }

    arguments.update(overrides)

    return e.run_end_to_end_pipeline(**arguments)


def assert_lock_released(env):

    with acquire_pipeline_lock(
        lock_path=env["lock_path"],
        extraction_date=DATE,
    ):
        pass


def test_complete_outer_execution(environment):

    env = environment

    result = run_pipeline(env)

    assert env["sequence"] == list(e.REPORT_STAGE_ORDER)

    assert result["status"] == "COMPLETED"

    report = result["report"]

    assert report["execution_successful"] is True

    assert report["completed_stage_count"] == 5

    assert report["resource_usage"]["total_cloud_requests"] == 4

    assert report["databricks"]["run_id"] == RUN_ID

    report_path = Path(result["report_path"])

    assert report_path.parent == env["report_dir"]

    assert report_path.is_file()

    persisted = json.loads(report_path.read_text(encoding="utf-8"))

    assert persisted == report

    assert_lock_released(env)


def test_independent_approvals_forwarded(environment):

    env = environment

    run_pipeline(env)

    mocks = env["mocks"]

    mocks["supabase_ingestion"].assert_called_once_with(
        env["stages"]["extraction"],
        expected_plan_sha256=PLAN,
        authorize_supabase=True,
    )

    mocks["databricks_handoff"].assert_called_once_with(
        env["stages"]["supabase_ingestion"],
        expected_plan_sha256=PLAN,
        authorize_databricks=True,
    )

    for stage, previous in (
        (
            "databricks_submission",
            "databricks_handoff",
        ),
        (
            "databricks_monitoring",
            "databricks_submission",
        ),
    ):

        mocks[stage].assert_called_once_with(
            env["stages"][previous],
            expected_plan_sha256=PLAN,
            expected_request_sha256=REQUEST,
            expected_report_sha256=REPORT,
            authorize_databricks=True,
        )


def test_extraction_only_execution(environment):

    env = environment

    result = run_pipeline(
        env,
        mode="extraction_only",
        authorize_supabase=False,
        authorize_databricks=False,
        expected_plan_sha256=None,
        expected_request_sha256=None,
        expected_report_sha256=None,
    )

    assert env["sequence"] == ["extraction"]

    assert result["status"] == "REUSED"

    assert result["report"]["completed_stage_count"] == 1

    env["planner"].assert_not_called()

    assert_lock_released(env)


def test_extraction_and_ingestion_execution(environment):

    env = environment

    result = run_pipeline(
        env,
        mode="extraction_and_ingestion",
        authorize_databricks=False,
        expected_request_sha256=None,
        expected_report_sha256=None,
    )

    assert env["sequence"] == [
        "extraction",
        "supabase_ingestion",
    ]

    assert result["status"] == "REUSED"

    assert result["report"]["completed_stage_count"] == 2

    assert_lock_released(env)


@pytest.mark.parametrize(
    "field,value",
    [
        (
            "extraction_action",
            "EXTRACTION_REQUIRED",
        ),
        (
            "ingestion_plan_sha256",
            "d" * 64,
        ),
        (
            "supabase_status",
            "NOT_REGISTERED",
        ),
        (
            "supabase_status",
            "FAILED",
        ),
        (
            "databricks_status",
            "UNCERTAIN",
        ),
    ],
)
def test_preflight_blocks_unsafe_execution(
    environment,
    field,
    value,
):

    env = environment

    env["candidate"][field] = value

    with pytest.raises(RuntimeError):
        run_pipeline(env)

    assert env["sequence"] == []

    for mock in env["mocks"].values():
        mock.assert_not_called()

    assert not env["report_dir"].exists()

    assert_lock_released(env)


def test_concurrent_outer_execution_rejected(environment):

    env = environment

    with acquire_pipeline_lock(
        lock_path=env["lock_path"],
        extraction_date=DATE,
    ):

        with pytest.raises(PipelineLockError):
            run_pipeline(env)

    assert env["sequence"] == []

    env["planner"].assert_not_called()

    assert not env["report_dir"].exists()

    assert_lock_released(env)


def test_terminal_failure_report_persisted(environment):

    env = environment

    env["stages"]["databricks_monitoring"].update(
        {
            "status": "FAILED",
            "databricks_ledger_status": "FAILED",
            "result_state": "FAILED",
            "execution_successful": False,
            "manual_review_required": True,
        }
    )

    result = run_pipeline(env)

    assert result["status"] == "FAILED"

    report = result["report"]

    assert report["execution_successful"] is False

    assert report["manual_review_required"] is True

    assert report["failure_stage"] == ("databricks_monitoring")

    assert report["failure_code"] == "STAGE_FAILED"

    assert Path(result["report_path"]).is_file()

    assert_lock_released(env)


# ============================================================
# AUTOMATIC EXCEPTION AND INTERRUPTION REPORTING
# ============================================================


@pytest.mark.parametrize(
    "failure_stage",
    e.REPORT_STAGE_ORDER,
)
@pytest.mark.parametrize(
    "exception_type,failure_code",
    [
        (
            RuntimeError,
            "EXECUTION_UNCERTAIN",
        ),
        (
            KeyboardInterrupt,
            "EXECUTION_INTERRUPTED",
        ),
        (
            SystemExit,
            "EXECUTION_INTERRUPTED",
        ),
    ],
)
def test_automatic_failure_report(
    environment,
    failure_stage,
    exception_type,
    failure_code,
):

    env = environment

    original_error = exception_type("Synthetic execution interruption")

    env["mocks"][failure_stage].side_effect = original_error

    with pytest.raises(exception_type) as captured:

        run_pipeline(env)

    # The original exception must survive.
    assert captured.value is original_error

    reports = list(env["report_dir"].glob("*.json"))

    assert len(reports) == 1

    report = json.loads(reports[0].read_text(encoding="utf-8"))

    assert report["status"] == "UNCERTAIN"

    assert report["failure_stage"] == failure_stage
    assert report["failure_code"] == failure_code

    assert report["execution_successful"] is False
    assert report["manual_review_required"] is True

    assert report["automatic_retry_enabled"] is False
    assert report["automatic_resume_enabled"] is False
    assert report["production_enabled"] is False

    failure_index = e.REPORT_STAGE_ORDER.index(failure_stage)

    expected_completed = list(e.REPORT_STAGE_ORDER[:failure_index])

    assert env["sequence"] == expected_completed

    assert report["completed_stage_count"] == (failure_index)

    assert set(report["stages"]) == set(expected_completed)

    # The failed stage must not be retried.
    env["mocks"][failure_stage].assert_called_once()

    # No downstream execution after interruption.
    for stage in e.REPORT_STAGE_ORDER[failure_index + 1 :]:

        env["mocks"][stage].assert_not_called()

    # The exception contains the persisted report location.
    assert any(str(reports[0]) in note for note in captured.value.__notes__)

    # Raw exception text must not enter the report.
    assert "Synthetic execution interruption" not in (
        reports[0].read_text(encoding="utf-8")
    )

    assert_lock_released(env)


def test_failure_report_persistence_error(
    environment,
    monkeypatch,
):

    env = environment

    original_error = RuntimeError("Synthetic stage failure")

    env["mocks"]["extraction"].side_effect = original_error

    persistence = Mock(side_effect=OSError("Synthetic disk failure"))

    monkeypatch.setattr(
        e,
        "persist_final_execution_report",
        persistence,
    )

    with pytest.raises(RuntimeError) as captured:

        run_pipeline(env)

    assert captured.value is original_error

    persistence.assert_called_once()

    env["mocks"]["extraction"].assert_called_once()

    for stage in e.REPORT_STAGE_ORDER[1:]:

        env["mocks"][stage].assert_not_called()

    assert any("report persistence failed" in note for note in captured.value.__notes__)

    assert_lock_released(env)


@pytest.mark.parametrize(
    "failure_stage,usage_field",
    [
        (
            "extraction",
            "openaq_api_requests",
        ),
        (
            "supabase_ingestion",
            "supabase_cloud_requests",
        ),
        (
            "databricks_submission",
            "databricks_submission_requests",
        ),
        (
            "databricks_monitoring",
            "databricks_monitor_requests",
        ),
    ],
)
def test_interrupted_stage_usage_is_unknown(
    environment,
    failure_stage,
    usage_field,
):

    env = environment

    env["mocks"][failure_stage].side_effect = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):

        run_pipeline(env)

    reports = list(env["report_dir"].glob("*.json"))

    assert len(reports) == 1

    report = json.loads(reports[0].read_text(encoding="utf-8"))

    usage = report["resource_usage"]

    # Unknown usage must never be reported as zero.
    assert usage[usage_field] is None

    assert usage["total_cloud_requests"] is None

    assert usage["request_accounting_complete"] is False

    assert_lock_released(env)
