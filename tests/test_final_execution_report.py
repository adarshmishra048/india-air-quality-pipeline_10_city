"""Offline tests for final end-to-end execution reports."""

import copy
import json
import stat

from datetime import datetime, timedelta, timezone

import pytest

import end_to_end_pipeline_orchestrator as e

from databricks_integration import daily_handoff

DAY = "2026-12-15"
SCOPE = f"pm25:{DAY}"


@pytest.fixture
def report_arguments():

    now = datetime.now(timezone.utc)

    return {
        "extraction_date": DAY,
        "started_at_utc": (now - timedelta(seconds=120)).isoformat(),
        "completed_at_utc": now.isoformat(),
        "execution_mode": "end_to_end",
    }


@pytest.fixture
def stage_results():

    common = {
        "schema_version": e.SCHEMA_VERSION,
        "date_utc": DAY,
        "date_scope": SCOPE,
        "live_run_manifest": "synthetic-live.json",
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }

    integrity = {
        "plan_sha256": "a" * 64,
        "report_sha256": "b" * 64,
    }

    databricks = {
        **integrity,
        "request_sha256": "c" * 64,
        "job_id": daily_handoff.JOB_ID,
    }

    counts = {
        "verified_object_count": 10,
        "total_measurements": 960,
    }

    return {
        "extraction": {
            **common,
            "stage": "extraction",
            "status": "COMPLETED",
            "openaq_api_requests_made": 10,
        },
        "supabase_ingestion": {
            **common,
            **integrity,
            **counts,
            "stage": "supabase_ingestion",
            "status": "COMPLETED",
            "new_cloud_requests_made": 20,
            "ledger_evidence_verified": True,
            "execution_report_verified": True,
        },
        "databricks_handoff": {
            **common,
            **databricks,
            **counts,
            "stage": "databricks_handoff",
            "status": "PREPARED",
            "databricks_ledger_status": "NOT_REGISTERED",
            "cloud_requests_made": 0,
        },
        "databricks_submission": {
            **common,
            **databricks,
            "stage": "databricks_submission",
            "status": "SUBMITTED",
            "run_id": 123456789,
            "databricks_ledger_status": "SUBMITTED",
            "ledger_evidence_verified": True,
            "submission_performed": True,
            "new_submission_requests": 1,
            "monitoring_required": True,
            "submission": object(),
        },
        "databricks_monitoring": {
            **common,
            **databricks,
            "stage": "databricks_monitoring",
            "status": "COMPLETED",
            "run_id": 123456789,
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
        },
    }


def build(arguments, stages, **overrides):

    return e.build_final_execution_report(
        **{
            **arguments,
            "stage_results": stages,
            **overrides,
        }
    )


# ============================================================
# COMPLETE EXECUTION
# ============================================================


def test_complete_execution(
    report_arguments,
    stage_results,
):
    report = build(
        report_arguments,
        stage_results,
    )

    assert report["status"] == "COMPLETED"
    assert report["execution_successful"] is True
    assert report["manual_review_required"] is False
    assert report["completed_stage_count"] == 5
    assert report["required_stage_count"] == 5
    assert report["date_scope"] == SCOPE
    assert report["elapsed_seconds"] == 120

    assert report["data_summary"] == {
        "verified_object_count": 10,
        "total_measurements": 960,
    }

    assert report["databricks"]["run_id"] == 123456789
    assert report["databricks"]["terminal_status"] == "COMPLETED"

    assert report["checksums"] == {
        "plan_sha256": "a" * 64,
        "report_sha256": "b" * 64,
        "request_sha256": "c" * 64,
    }

    usage = report["resource_usage"]

    assert usage["openaq_api_requests"] == 10
    assert usage["supabase_cloud_requests"] == 20
    assert usage["databricks_submission_requests"] == 1
    assert usage["databricks_monitor_requests"] == 3

    # Submission must not be counted twice.
    assert usage["total_cloud_requests"] == 34
    assert usage["known_cloud_requests"] == 34
    assert usage["request_accounting_complete"] is True

    assert usage["provider_usage_independently_verified"] is False


def test_report_json_serialization(
    report_arguments,
    stage_results,
):
    report = build(
        report_arguments,
        stage_results,
    )

    assert json.loads(json.dumps(report, allow_nan=False)) == report

    assert "submission" not in report["stages"]["databricks_submission"]


def test_sensitive_extra_fields_excluded(
    report_arguments,
    stage_results,
):
    for evidence in stage_results.values():

        evidence["api_key"] = "synthetic-secret"
        evidence["password"] = "synthetic-password"
        evidence["access_token"] = "synthetic-token"

    report = build(
        report_arguments,
        stage_results,
    )

    serialized = json.dumps(report)

    for value in (
        "synthetic-secret",
        "synthetic-password",
        "synthetic-token",
    ):
        assert value not in serialized


def test_unique_execution_ids(
    report_arguments,
    stage_results,
):
    first = build(report_arguments, stage_results)
    second = build(report_arguments, stage_results)

    assert first["execution_id"] != second["execution_id"]


def test_input_evidence_not_modified(
    report_arguments,
    stage_results,
):
    before = {name: evidence.copy() for name, evidence in stage_results.items()}

    build(report_arguments, stage_results)

    assert stage_results == before


# ============================================================
# EXECUTION MODES
# ============================================================


@pytest.mark.parametrize(
    "mode,count,status,requests",
    [
        ("dry_run", 0, "DRY_RUN", 0),
        ("extraction_only", 1, "COMPLETED", 10),
        ("extraction_and_ingestion", 2, "COMPLETED", 30),
        ("end_to_end", 5, "COMPLETED", 34),
    ],
)
def test_execution_modes(
    report_arguments,
    stage_results,
    mode,
    count,
    status,
    requests,
):
    stages = dict(list(stage_results.items())[:count])

    report = build(
        report_arguments,
        stages,
        execution_mode=mode,
    )

    assert report["status"] == status
    assert report["completed_stage_count"] == count
    assert report["required_stage_count"] == count

    assert report["resource_usage"]["total_cloud_requests"] == requests

    assert report["execution_successful"] is (mode != "dry_run")


@pytest.mark.parametrize("count", [0, 1, 2, 3, 4])
def test_incomplete_execution_rejected(
    report_arguments,
    stage_results,
    count,
):
    stages = dict(list(stage_results.items())[:count])

    with pytest.raises(RuntimeError):
        build(report_arguments, stages)


def test_incorrect_stage_order(
    report_arguments,
    stage_results,
):
    stages = dict(reversed(list(stage_results.items())))

    with pytest.raises(RuntimeError):
        build(report_arguments, stages)


# ============================================================
# UNKNOWN RESOURCE USAGE
# ============================================================


def test_unknown_supabase_usage(
    report_arguments,
    stage_results,
):
    stage_results["supabase_ingestion"]["new_cloud_requests_made"] = None

    report = build(
        report_arguments,
        stage_results,
    )

    usage = report["resource_usage"]

    assert usage["supabase_cloud_requests"] is None
    assert usage["known_cloud_requests"] == 14
    assert usage["total_cloud_requests"] is None
    assert usage["request_accounting_complete"] is False


@pytest.mark.parametrize(
    "value",
    [-1, True, False, 1.5, "10", [], {}],
)
def test_invalid_request_counts(
    report_arguments,
    stage_results,
    value,
):
    stage_results["extraction"]["openaq_api_requests_made"] = value

    with pytest.raises(RuntimeError):
        build(report_arguments, stage_results)


# ============================================================
# COMPLETED EXECUTION REUSE
# ============================================================


def prepare_reused_stages(stages):

    for evidence in stages.values():
        evidence["status"] = "REUSED"

    stages["extraction"]["openaq_api_requests_made"] = 0

    stages["supabase_ingestion"]["new_cloud_requests_made"] = 0

    stages["databricks_handoff"]["databricks_ledger_status"] = "COMPLETED"

    stages["databricks_submission"].update(
        {
            "databricks_ledger_status": "COMPLETED",
            "submission_performed": False,
            "new_submission_requests": 0,
            "monitoring_required": False,
            "submission": None,
        }
    )

    stages["databricks_monitoring"].update(
        {
            "monitoring_performed": False,
            "new_monitor_requests": 0,
            "new_submission_requests": 0,
            "monitoring_elapsed_seconds": 0.0,
            "lifecycle_state": None,
            "result_state": None,
        }
    )


def test_completed_execution_reuse(
    report_arguments,
    stage_results,
):
    prepare_reused_stages(stage_results)

    report = build(
        report_arguments,
        stage_results,
    )

    assert report["status"] == "REUSED"
    assert report["execution_successful"] is True
    assert report["manual_review_required"] is False

    assert report["resource_usage"]["total_cloud_requests"] == 0


@pytest.mark.parametrize(
    "stage,field",
    [
        ("extraction", "openaq_api_requests_made"),
        ("supabase_ingestion", "new_cloud_requests_made"),
        ("databricks_submission", "new_submission_requests"),
        ("databricks_monitoring", "new_monitor_requests"),
    ],
)
def test_reused_execution_rejects_new_requests(
    report_arguments,
    stage_results,
    stage,
    field,
):
    prepare_reused_stages(stage_results)

    stage_results[stage][field] = 1

    with pytest.raises(RuntimeError):
        build(report_arguments, stage_results)


# ============================================================
# FAILED AND UNCERTAIN EXECUTION
# ============================================================


@pytest.mark.parametrize(
    "lifecycle,result",
    [
        ("TERMINATED", "FAILED"),
        ("TERMINATED", "TIMEDOUT"),
        ("TERMINATED", "CANCELED"),
        ("SKIPPED", None),
        ("INTERNAL_ERROR", None),
    ],
)
def test_terminal_failure(
    report_arguments,
    stage_results,
    lifecycle,
    result,
):
    stage_results["databricks_monitoring"].update(
        {
            "status": "FAILED",
            "databricks_ledger_status": "FAILED",
            "lifecycle_state": lifecycle,
            "result_state": result,
            "execution_successful": False,
            "manual_review_required": True,
        }
    )

    report = build(
        report_arguments,
        stage_results,
    )

    assert report["status"] == "FAILED"
    assert report["failure_stage"] == "databricks_monitoring"
    assert report["failure_code"] == "STAGE_FAILED"
    assert report["execution_successful"] is False
    assert report["manual_review_required"] is True

    assert report["resource_usage"]["total_cloud_requests"] == 34


@pytest.mark.parametrize(
    "stage,count,usage_field",
    [
        ("extraction", 0, "openaq_api_requests"),
        ("supabase_ingestion", 1, "supabase_cloud_requests"),
        (
            "databricks_submission",
            3,
            "databricks_submission_requests",
        ),
        (
            "databricks_monitoring",
            4,
            "databricks_monitor_requests",
        ),
    ],
)
@pytest.mark.parametrize(
    "code",
    [
        "EXECUTION_UNCERTAIN",
        "EXECUTION_INTERRUPTED",
        "STAGE_FAILED",
    ],
)
def test_partial_execution(
    report_arguments,
    stage_results,
    stage,
    count,
    usage_field,
    code,
):
    stages = dict(list(stage_results.items())[:count])

    report = build(
        report_arguments,
        stages,
        failure_stage=stage,
        failure_code=code,
    )

    expected = "FAILED" if code == "STAGE_FAILED" else "UNCERTAIN"

    assert report["status"] == expected
    assert report["failure_stage"] == stage
    assert report["failure_code"] == code
    assert report["execution_successful"] is False
    assert report["manual_review_required"] is True

    usage = report["resource_usage"]

    assert usage[usage_field] is None
    assert usage["total_cloud_requests"] is None
    assert usage["request_accounting_complete"] is False


# ============================================================
# INTEGRITY AND SAFETY VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "stage,field,value",
    [
        ("extraction", "schema_version", True),
        ("extraction", "stage", "invalid"),
        ("extraction", "status", "FAILED"),
        ("extraction", "date_utc", "2026-12-14"),
        ("extraction", "date_scope", "pm25:2026-12-14"),
        ("extraction", "live_run_manifest", ""),
        ("extraction", "automatic_retry_enabled", True),
        ("extraction", "automatic_resume_enabled", True),
        ("extraction", "production_enabled", True),
        ("supabase_ingestion", "ledger_evidence_verified", False),
        ("supabase_ingestion", "execution_report_verified", False),
        ("supabase_ingestion", "total_measurements", 0),
        ("supabase_ingestion", "verified_object_count", True),
        ("databricks_handoff", "plan_sha256", "f" * 64),
        ("databricks_handoff", "report_sha256", "f" * 64),
        ("databricks_handoff", "total_measurements", 959),
        ("databricks_handoff", "verified_object_count", 9),
        ("databricks_handoff", "cloud_requests_made", 1),
        ("databricks_handoff", "job_id", 999),
        ("databricks_submission", "request_sha256", "f" * 64),
        ("databricks_submission", "run_id", True),
        ("databricks_submission", "new_submission_requests", 2),
        ("databricks_submission", "submission_performed", False),
        ("databricks_submission", "monitoring_required", False),
        ("databricks_submission", "databricks_ledger_status", "FAILED"),
        ("databricks_monitoring", "run_id", 999),
        ("databricks_monitoring", "new_submission_requests", 2),
        ("databricks_monitoring", "new_monitor_requests", 0),
        ("databricks_monitoring", "new_monitor_requests", 91),
        ("databricks_monitoring", "execution_successful", False),
        ("databricks_monitoring", "manual_review_required", True),
        ("databricks_monitoring", "monitoring_performed", False),
        ("databricks_monitoring", "lifecycle_state", "RUNNING"),
        ("databricks_monitoring", "result_state", "FAILED"),
        ("databricks_monitoring", "monitoring_elapsed_seconds", -1),
        (
            "databricks_monitoring",
            "monitoring_elapsed_seconds",
            float("nan"),
        ),
        (
            "databricks_monitoring",
            "monitoring_elapsed_seconds",
            float("inf"),
        ),
    ],
)
def test_invalid_stage_evidence(
    report_arguments,
    stage_results,
    stage,
    field,
    value,
):
    stage_results[stage][field] = value

    with pytest.raises(RuntimeError):
        build(report_arguments, stage_results)


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "invalid",
        "2026-12-15T00:00:00",
        "2026-12-15T00:00:00+05:30",
    ],
)
def test_invalid_timestamp(
    report_arguments,
    stage_results,
    value,
):
    with pytest.raises(RuntimeError):
        build(
            report_arguments,
            stage_results,
            started_at_utc=value,
        )


def test_invalid_chronology(
    report_arguments,
    stage_results,
):
    with pytest.raises(RuntimeError):
        build(
            report_arguments,
            stage_results,
            started_at_utc=(datetime.now(timezone.utc) + timedelta(days=1)).isoformat(),
        )


# ============================================================
# ATOMIC REPORT PERSISTENCE
# ============================================================


def test_persistent_report(
    report_arguments,
    stage_results,
    tmp_path,
):
    report = build(
        report_arguments,
        stage_results,
    )

    path = e.persist_final_execution_report(
        report,
        report_dir=tmp_path,
    )

    assert path.parent == tmp_path
    assert path.name == f'{report["execution_id"]}.json'

    assert json.loads(path.read_text()) == report

    assert stat.S_IMODE(path.stat().st_mode) == 0o600

    assert not list(tmp_path.glob("*.tmp"))


def test_report_overwrite_protection(
    report_arguments,
    stage_results,
    tmp_path,
):
    report = build(
        report_arguments,
        stage_results,
    )

    path = e.persist_final_execution_report(
        report,
        report_dir=tmp_path,
    )

    original = path.read_bytes()

    with pytest.raises((RuntimeError, FileExistsError)):
        e.persist_final_execution_report(
            report,
            report_dir=tmp_path,
        )

    assert path.read_bytes() == original


def test_symbolic_report_directory_rejected(
    report_arguments,
    stage_results,
    tmp_path,
):
    report = build(
        report_arguments,
        stage_results,
    )

    real = tmp_path / "real"
    real.mkdir()

    link = tmp_path / "link"
    link.symlink_to(real, target_is_directory=True)

    with pytest.raises(RuntimeError):
        e.persist_final_execution_report(
            report,
            report_dir=link,
        )

    assert not list(real.iterdir())


def test_publication_failure_cleans_temporary_file(
    report_arguments,
    stage_results,
    tmp_path,
    monkeypatch,
):
    report = build(
        report_arguments,
        stage_results,
    )

    def fail_publication(*args, **kwargs):
        raise OSError("Synthetic publication failure")

    monkeypatch.setattr(
        e.os,
        "link",
        fail_publication,
    )

    with pytest.raises(
        OSError,
        match="Synthetic publication failure",
    ):
        e.persist_final_execution_report(
            report,
            report_dir=tmp_path,
        )

    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "field",
    [
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "automatic_cancellation_enabled",
        "production_enabled",
    ],
)
def test_unsafe_report_persistence_rejected(
    report_arguments,
    stage_results,
    tmp_path,
    field,
):
    report = build(
        report_arguments,
        stage_results,
    )

    report[field] = True

    with pytest.raises(RuntimeError):
        e.persist_final_execution_report(
            report,
            report_dir=tmp_path,
        )

    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize(
    "execution_id",
    [
        None,
        "",
        "../invalid",
        "a" * 31,
        "A" * 32,
        "g" * 32,
        True,
    ],
)
def test_invalid_report_filename(
    report_arguments,
    stage_results,
    tmp_path,
    execution_id,
):
    report = build(
        report_arguments,
        stage_results,
    )

    report["execution_id"] = execution_id

    with pytest.raises(RuntimeError):
        e.persist_final_execution_report(
            report,
            report_dir=tmp_path,
        )

    assert not list(tmp_path.iterdir())


def test_development_interlock_preserved():

    assert e.job_transport.LIVE_TRANSPORT_READY is False
