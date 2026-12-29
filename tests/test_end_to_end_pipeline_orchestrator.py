"""Offline tests for end-to-end pipeline orchestration."""

from unittest.mock import Mock

import pytest

import end_to_end_pipeline_orchestrator as e

SCOPE = "pm25:2026-12-15"
OTHER_SCOPE = "pm25:2026-12-14"


# ============================================================
# EXECUTION MODE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "mode",
    [
        "dry_run",
        "extraction_only",
        "extraction_and_ingestion",
        "end_to_end",
    ],
)
def test_valid_execution_modes(mode):
    assert e.validate_execution_mode(mode) == mode


@pytest.mark.parametrize(
    "mode",
    [None, True, 1, "", "production", "live", [], {}],
)
def test_invalid_execution_modes(mode):
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_execution_mode(mode)


def test_date_scope():
    assert e.build_date_scope("2026-12-15") == SCOPE


# ============================================================
# AUTHORIZATION VALIDATION
# ============================================================


def test_dry_run_without_authorization():
    e.validate_authorizations("dry_run")


@pytest.mark.parametrize(
    "flag",
    [
        "authorize_openaq",
        "authorize_supabase",
        "authorize_databricks",
    ],
)
def test_dry_run_rejects_authorization(flag):
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(
            "dry_run",
            **{flag: True},
        )


@pytest.mark.parametrize("value", [1, "true", None, []])
def test_non_boolean_authorization_rejected(value):
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(
            "dry_run",
            authorize_openaq=value,
        )


@pytest.mark.parametrize(
    "mode",
    [
        "extraction_only",
        "extraction_and_ingestion",
        "end_to_end",
    ],
)
def test_openaq_authorization_required(mode):
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(mode)


def test_extraction_only_authorized(monkeypatch):
    supabase = Mock()
    databricks = Mock()

    monkeypatch.setattr(e.daily_transport, "authorize", supabase)
    monkeypatch.setattr(e.job_transport, "authorize", databricks)

    e.validate_authorizations(
        "extraction_only",
        authorize_openaq=True,
    )

    supabase.assert_not_called()
    databricks.assert_not_called()


@pytest.mark.parametrize(
    "flag",
    ["authorize_supabase", "authorize_databricks"],
)
def test_extraction_only_rejects_downstream_authorization(flag):
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(
            "extraction_only",
            authorize_openaq=True,
            **{flag: True},
        )


def test_supabase_authorization_required():
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(
            "extraction_and_ingestion",
            authorize_openaq=True,
        )


def test_ingestion_mode_authorization(monkeypatch):
    supabase = Mock()
    databricks = Mock()

    monkeypatch.setattr(e.daily_transport, "authorize", supabase)
    monkeypatch.setattr(e.job_transport, "authorize", databricks)

    e.validate_authorizations(
        "extraction_and_ingestion",
        authorize_openaq=True,
        authorize_supabase=True,
    )

    supabase.assert_called_once_with(True)
    databricks.assert_not_called()


def test_ingestion_mode_rejects_databricks_authorization():
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(
            "extraction_and_ingestion",
            authorize_openaq=True,
            authorize_supabase=True,
            authorize_databricks=True,
        )


def test_databricks_authorization_required():
    with pytest.raises(e.EndToEndPipelineError):
        e.validate_authorizations(
            "end_to_end",
            authorize_openaq=True,
            authorize_supabase=True,
        )


def test_end_to_end_authorization(monkeypatch):
    supabase = Mock()
    databricks = Mock()

    monkeypatch.setattr(e.daily_transport, "authorize", supabase)
    monkeypatch.setattr(e.job_transport, "authorize", databricks)

    e.validate_authorizations(
        "end_to_end",
        authorize_openaq=True,
        authorize_supabase=True,
        authorize_databricks=True,
    )

    supabase.assert_called_once_with(True)
    databricks.assert_called_once_with(True)


def test_databricks_development_interlock(monkeypatch):
    monkeypatch.setattr(
        e.daily_transport,
        "authorize",
        Mock(),
    )

    monkeypatch.setattr(
        e.job_transport,
        "LIVE_TRANSPORT_READY",
        False,
    )

    monkeypatch.setenv(
        e.job_transport.AUTHORIZATION_ENV,
        "true",
    )

    with pytest.raises(
        e.job_transport.JobTransportError,
        match="Live Databricks transport is not ready",
    ):
        e.validate_authorizations(
            "end_to_end",
            authorize_openaq=True,
            authorize_supabase=True,
            authorize_databricks=True,
        )


# ============================================================
# SUPABASE LEDGER INSPECTION
# ============================================================


def test_empty_supabase_snapshot():
    assert (
        e.inspect_supabase_state(
            {"batches": {}},
            SCOPE,
        )
        == "NOT_REGISTERED"
    )


@pytest.mark.parametrize(
    "status",
    ["AVAILABLE", "COMPLETED"],
)
def test_supabase_nonblocking_states(status):
    snapshot = {
        "batches": {
            SCOPE: {"status": status},
        },
    }

    assert (
        e.inspect_supabase_state(
            snapshot,
            SCOPE,
        )
        == status
    )


@pytest.mark.parametrize(
    "status",
    ["IN_PROGRESS", "FAILED"],
)
@pytest.mark.parametrize(
    "scope",
    [SCOPE, OTHER_SCOPE],
)
def test_supabase_blocking_states(status, scope):
    snapshot = {
        "batches": {
            scope: {"status": status},
        },
    }

    with pytest.raises(e.EndToEndPipelineError):
        e.inspect_supabase_state(snapshot, SCOPE)


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        [],
        {},
        {"batches": []},
        {"batches": {SCOPE: None}},
        {"batches": {SCOPE: {}}},
        {"batches": {SCOPE: {"status": "UNKNOWN"}}},
    ],
)
def test_invalid_supabase_snapshots(snapshot):
    with pytest.raises(e.EndToEndPipelineError):
        e.inspect_supabase_state(snapshot, SCOPE)


# ============================================================
# DATABRICKS LEDGER INSPECTION
# ============================================================


def test_empty_databricks_snapshot():
    assert (
        e.inspect_databricks_state(
            {"jobs": {}},
            SCOPE,
        )
        == "NOT_REGISTERED"
    )


def test_completed_databricks_state():
    snapshot = {
        "jobs": {
            SCOPE: {"status": "COMPLETED"},
        },
    }

    assert (
        e.inspect_databricks_state(
            snapshot,
            SCOPE,
        )
        == "COMPLETED"
    )


@pytest.mark.parametrize(
    "status",
    sorted(e.job_ledger.BLOCKING_STATES),
)
@pytest.mark.parametrize(
    "scope",
    [SCOPE, OTHER_SCOPE],
)
def test_databricks_blocking_states(status, scope):
    snapshot = {
        "jobs": {
            scope: {"status": status},
        },
    }

    with pytest.raises(e.EndToEndPipelineError):
        e.inspect_databricks_state(snapshot, SCOPE)


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        [],
        {},
        {"jobs": []},
        {"jobs": {SCOPE: None}},
        {"jobs": {SCOPE: {}}},
        {"jobs": {SCOPE: {"status": ""}}},
        {"jobs": {SCOPE: {"status": 123}}},
    ],
)
def test_invalid_databricks_snapshots(snapshot):
    with pytest.raises(e.EndToEndPipelineError):
        e.inspect_databricks_state(snapshot, SCOPE)


# ============================================================
# COMBINED DOWNSTREAM INSPECTION
# ============================================================


def test_combined_ledger_inspection(monkeypatch):
    supabase = Mock()
    databricks = Mock()

    supabase.snapshot.return_value = {
        "batches": {},
    }

    databricks.snapshot.return_value = {
        "jobs": {},
    }

    monkeypatch.setattr(
        e,
        "DailyIngestionLedger",
        Mock(return_value=supabase),
    )

    monkeypatch.setattr(
        e.job_ledger,
        "DatabricksJobLedger",
        Mock(return_value=databricks),
    )

    result = e.inspect_downstream_ledgers("2026-12-15")

    assert result["date_scope"] == SCOPE
    assert result["supabase_status"] == "NOT_REGISTERED"
    assert result["databricks_status"] == "NOT_REGISTERED"

    assert result["cloud_requests_made"] == 0
    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False
    assert result["production_enabled"] is False

    supabase.snapshot.assert_called_once_with()
    databricks.snapshot.assert_called_once_with()


# ============================================================
# READ-ONLY EXECUTION PLANNING TESTS
# ============================================================


@pytest.fixture
def planning_dependencies(monkeypatch):

    downstream = Mock(
        return_value={
            "date_scope": SCOPE,
            "supabase_status": "NOT_REGISTERED",
            "databricks_status": "NOT_REGISTERED",
        }
    )

    extraction = Mock(
        return_value={
            "status": "dry_run",
            "date_utc": "2026-12-15",
            "api_requests_made": 0,
        }
    )

    candidate = {
        "date_scope": SCOPE,
        "total_measurements": 960,
        "total_compressed_bytes": 12000,
        "max_cloud_requests": 20,
    }

    ingestion = Mock(
        return_value=(
            candidate,
            tuple(object() for _ in range(10)),
        )
    )

    checksum = Mock(return_value="a" * 64)

    monkeypatch.setattr(
        e,
        "inspect_downstream_ledgers",
        downstream,
    )

    monkeypatch.setattr(
        "daily_pipeline_orchestrator.run_daily_pipeline",
        extraction,
    )

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion.prepare_daily_batch",
        ingestion,
    )

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion.plan_sha256",
        checksum,
    )

    return downstream, extraction, ingestion, checksum


def existing_extraction(extraction):

    extraction.return_value = {
        "status": "skipped",
        "date_utc": "2026-12-15",
        "api_requests_made": 0,
        "live_run_manifest": "validated-live-manifest.json",
    }


def test_plan_new_extraction(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, ingestion, checksum = planning_dependencies

    plan = e.prepare_execution_plan(
        tmp_path,
        "2026-12-15",
    )

    assert plan["status"] == "planned"

    assert plan["extraction_action"] == "EXTRACTION_REQUIRED"

    assert plan["ingestion_action"] == "WAITING_FOR_EXTRACTION"

    assert plan["databricks_action"] == "WAITING_FOR_INGESTION"

    assert plan["ingestion_plan_sha256"] is None

    ingestion.assert_not_called()
    checksum.assert_not_called()

    downstream.assert_called_once_with("2026-12-15")

    assert extraction.call_args.kwargs["execute"] is False

    assert extraction.call_args.kwargs["authorize_openaq"] is False


def test_plan_reuses_existing_extraction(
    tmp_path,
    planning_dependencies,
):

    _, extraction, ingestion, checksum = planning_dependencies

    existing_extraction(extraction)

    plan = e.prepare_execution_plan(
        tmp_path,
        "2026-12-15",
    )

    assert plan["extraction_action"] == "REUSE_VALIDATED_EXTRACTION"

    assert plan["ingestion_action"] == "INGESTION_REQUIRED"

    assert plan["ingestion_plan_sha256"] == "a" * 64

    assert plan["ingestion_summary"]["object_count"] == 10

    assert plan["ingestion_summary"]["total_measurements"] == 960

    ingestion.assert_called_once_with("validated-live-manifest.json")

    checksum.assert_called_once()


def test_plan_unclaimed_ingestion(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, _, _ = planning_dependencies

    existing_extraction(extraction)

    downstream.return_value["supabase_status"] = "AVAILABLE"

    plan = e.prepare_execution_plan(
        tmp_path,
        "2026-12-15",
    )

    assert plan["ingestion_action"] == "MANUAL_RECOVERY_REQUIRED"


def test_plan_completed_ingestion(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, _, _ = planning_dependencies

    existing_extraction(extraction)

    downstream.return_value["supabase_status"] = "COMPLETED"

    plan = e.prepare_execution_plan(
        tmp_path,
        "2026-12-15",
    )

    assert plan["ingestion_action"] == "VERIFY_COMPLETED_INGESTION"

    assert plan["databricks_action"] == "HANDOFF_VALIDATION_REQUIRED"


def test_plan_completed_databricks_job(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, _, _ = planning_dependencies

    existing_extraction(extraction)

    downstream.return_value.update(
        {
            "supabase_status": "COMPLETED",
            "databricks_status": "COMPLETED",
        }
    )

    plan = e.prepare_execution_plan(
        tmp_path,
        "2026-12-15",
    )

    assert plan["databricks_action"] == "VERIFY_COMPLETED_JOB"

    assert plan["status"] == "planned"
    assert plan["execution_authorized"] is False


@pytest.mark.parametrize(
    "provider,status",
    [
        ("supabase_status", "AVAILABLE"),
        ("supabase_status", "COMPLETED"),
        ("databricks_status", "COMPLETED"),
    ],
)
def test_downstream_state_without_extraction(
    tmp_path,
    planning_dependencies,
    provider,
    status,
):

    downstream, _, ingestion, _ = planning_dependencies

    downstream.return_value[provider] = status

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Downstream state exists",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )

    ingestion.assert_not_called()


def test_completed_job_without_completed_ingestion(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, _, _ = planning_dependencies

    existing_extraction(extraction)

    downstream.return_value["databricks_status"] = "COMPLETED"

    with pytest.raises(
        e.EndToEndPipelineError,
        match="lacks completed ingestion",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )


@pytest.mark.parametrize(
    "value",
    [None, "", 123, False],
)
def test_existing_extraction_missing_manifest(
    tmp_path,
    planning_dependencies,
    value,
):

    _, extraction, ingestion, _ = planning_dependencies

    existing_extraction(extraction)

    extraction.return_value["live_run_manifest"] = value

    with pytest.raises(
        e.EndToEndPipelineError,
        match="manifest missing",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )

    ingestion.assert_not_called()


@pytest.mark.parametrize(
    "value",
    [1, -1, True, False, None, "0"],
)
def test_unexpected_extraction_request_accounting(
    tmp_path,
    planning_dependencies,
    value,
):

    _, extraction, ingestion, _ = planning_dependencies

    extraction.return_value["api_requests_made"] = value

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Unexpected API request accounting",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )

    ingestion.assert_not_called()


def test_extraction_date_mismatch(
    tmp_path,
    planning_dependencies,
):

    _, extraction, _, _ = planning_dependencies

    extraction.return_value["date_utc"] = "2026-12-14"

    with pytest.raises(
        e.EndToEndPipelineError,
        match="date mismatch",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )


def test_ingestion_scope_mismatch(
    tmp_path,
    planning_dependencies,
):

    _, extraction, ingestion, checksum = planning_dependencies

    existing_extraction(extraction)

    candidate, objects = ingestion.return_value

    candidate["date_scope"] = OTHER_SCOPE

    with pytest.raises(
        e.EndToEndPipelineError,
        match="date scope mismatch",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )

    checksum.assert_not_called()


def test_missing_registry_directory(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, _, _ = planning_dependencies

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Registry directory does not exist",
    ):
        e.prepare_execution_plan(
            tmp_path / "missing",
            "2026-12-15",
        )

    downstream.assert_not_called()
    extraction.assert_not_called()


def test_planner_safety_flags(
    tmp_path,
    planning_dependencies,
    monkeypatch,
):

    monkeypatch.setattr(
        e.job_transport,
        "LIVE_TRANSPORT_READY",
        False,
    )

    plan = e.prepare_execution_plan(
        tmp_path,
        "2026-12-15",
    )

    assert plan["cloud_requests_made"] == 0
    assert plan["execution_authorized"] is False
    assert plan["automatic_retry_enabled"] is False
    assert plan["automatic_resume_enabled"] is False
    assert plan["production_enabled"] is False
    assert plan["databricks_transport_ready"] is False


def test_planner_stops_on_unresolved_execution(
    tmp_path,
    planning_dependencies,
):

    downstream, extraction, ingestion, _ = planning_dependencies

    downstream.side_effect = e.EndToEndPipelineError("Unresolved execution")

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Unresolved execution",
    ):
        e.prepare_execution_plan(
            tmp_path,
            "2026-12-15",
        )

    extraction.assert_not_called()
    ingestion.assert_not_called()


# ============================================================
# STRICT STATE AND EVIDENCE VALIDATION TESTS
# ============================================================


def test_databricks_known_states():

    assert e.DATABRICKS_KNOWN_STATES == {
        "AVAILABLE",
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "COMPLETED",
        "FAILED",
        "UNCERTAIN",
    }


def test_databricks_available_state():

    assert (
        e.inspect_databricks_state(
            {"jobs": {SCOPE: {"status": "AVAILABLE"}}},
            SCOPE,
        )
        == "AVAILABLE"
    )


@pytest.mark.parametrize(
    "status",
    ["UNKNOWN", "SUCCESS", "RUNNING", "completed"],
)
def test_unknown_databricks_state(status):

    with pytest.raises(e.EndToEndPipelineError):
        e.inspect_databricks_state(
            {"jobs": {SCOPE: {"status": status}}},
            SCOPE,
        )


@pytest.mark.parametrize(
    "value",
    ["a" * 64, "0" * 64, "0123456789abcdef" * 4],
)
def test_valid_sha256(value):

    assert e.validate_sha256(value) == value


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        "",
        "a" * 63,
        "a" * 65,
        "A" * 64,
        "z" * 64,
        " " * 64,
        b"a" * 64,
    ],
)
def test_invalid_sha256(value):

    with pytest.raises(e.EndToEndPipelineError):
        e.validate_sha256(value)


# ============================================================
# SUPABASE EVIDENCE FIXTURE
# ============================================================


@pytest.fixture
def ingestion_evidence(monkeypatch):

    plan = {
        "date_scope": SCOPE,
        "objects": [
            {"key": "object-1.json.gz"},
            {"key": "object-2.json.gz"},
        ],
    }

    snapshot = {
        "batches": {
            SCOPE: {
                "status": "COMPLETED",
                "plan_sha256": "a" * 64,
                "object_states": {
                    "object-1.json.gz": "VERIFIED",
                    "object-2.json.gz": "VERIFIED",
                },
            },
        },
    }

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion_ledger.validate_plan",
        Mock(side_effect=lambda value: value),
    )

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion.plan_sha256",
        Mock(return_value="a" * 64),
    )

    return plan, snapshot


def test_completed_ingestion_evidence(ingestion_evidence):

    plan, snapshot = ingestion_evidence

    result = e.verify_completed_ingestion(
        plan,
        snapshot,
    )

    assert result["date_scope"] == SCOPE
    assert result["status"] == "COMPLETED"
    assert result["plan_sha256"] == "a" * 64
    assert result["verified_object_count"] == 2
    assert result["ledger_evidence_verified"] is True
    assert result["execution_report_verified"] is False
    assert result["cloud_requests_made"] == 0


@pytest.mark.parametrize(
    "checksum",
    [None, "", "b" * 64],
)
def test_ingestion_checksum_mismatch(
    ingestion_evidence,
    checksum,
):

    plan, snapshot = ingestion_evidence

    snapshot["batches"][SCOPE]["plan_sha256"] = checksum

    with pytest.raises(
        e.EndToEndPipelineError,
        match="checksum mismatch",
    ):
        e.verify_completed_ingestion(plan, snapshot)


@pytest.mark.parametrize(
    "states",
    [
        {},
        {"object-1.json.gz": "VERIFIED"},
        {
            "object-1.json.gz": "VERIFIED",
            "object-2.json.gz": "GET_RESERVED",
        },
        {
            "object-1.json.gz": "VERIFIED",
            "object-2.json.gz": "VERIFIED",
            "unexpected.json.gz": "VERIFIED",
        },
        None,
    ],
)
def test_ingestion_object_evidence_mismatch(
    ingestion_evidence,
    states,
):

    plan, snapshot = ingestion_evidence

    snapshot["batches"][SCOPE]["object_states"] = states

    with pytest.raises(
        e.EndToEndPipelineError,
        match="object evidence mismatch",
    ):
        e.verify_completed_ingestion(plan, snapshot)


def test_ingestion_missing_batch(ingestion_evidence):

    plan, snapshot = ingestion_evidence

    snapshot["batches"].clear()

    with pytest.raises(
        e.EndToEndPipelineError,
        match="not completed",
    ):
        e.verify_completed_ingestion(plan, snapshot)


def test_ingestion_empty_objects(ingestion_evidence):

    plan, snapshot = ingestion_evidence

    plan["objects"] = []

    with pytest.raises(
        e.EndToEndPipelineError,
        match="contains no objects",
    ):
        e.verify_completed_ingestion(plan, snapshot)


@pytest.mark.parametrize(
    "status",
    ["AVAILABLE", "IN_PROGRESS", "FAILED"],
)
def test_ingestion_not_completed(
    ingestion_evidence,
    status,
):

    plan, snapshot = ingestion_evidence

    snapshot["batches"][SCOPE]["status"] = status

    with pytest.raises(e.EndToEndPipelineError):
        e.verify_completed_ingestion(plan, snapshot)


# ============================================================
# DATABRICKS EVIDENCE FIXTURE
# ============================================================


@pytest.fixture
def databricks_evidence(monkeypatch):

    handoff = {
        "date_scope": SCOPE,
        "job_id": e.job_transport.h.JOB_ID,
        "plan_sha256": "a" * 64,
        "request_sha256": "b" * 64,
        "report_sha256": "c" * 64,
    }

    snapshot = {
        "jobs": {
            SCOPE: {
                "scope": SCOPE,
                "status": "COMPLETED",
                "plan_sha256": "a" * 64,
                "request_sha256": "b" * 64,
                "report_sha256": "c" * 64,
                "run_id": 123456789,
                "submission_attempts": 1,
                "monitor_attempts": 2,
                "monitor_pending": False,
                "cancel_pending": False,
            },
        },
    }

    monkeypatch.setattr(
        e.job_ledger,
        "validate_handoff",
        Mock(),
    )

    return handoff, snapshot


def test_completed_databricks_evidence(databricks_evidence):

    handoff, snapshot = databricks_evidence

    result = e.verify_completed_databricks_job(
        handoff,
        snapshot,
    )

    assert result["status"] == "COMPLETED"
    assert result["date_scope"] == SCOPE
    assert result["run_id"] == 123456789
    assert result["job_id"] == handoff["job_id"]
    assert result["ledger_evidence_verified"] is True
    assert result["cloud_requests_made"] == 0
    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False

    e.job_ledger.validate_handoff.assert_called_once_with(handoff)


@pytest.mark.parametrize(
    "field",
    [
        "plan_sha256",
        "request_sha256",
        "report_sha256",
    ],
)
def test_databricks_checksum_mismatch(
    databricks_evidence,
    field,
):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE][field] = "d" * 64

    with pytest.raises(
        e.EndToEndPipelineError,
        match=f"{field} mismatch",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


def test_databricks_scope_mismatch(databricks_evidence):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE]["scope"] = OTHER_SCOPE

    with pytest.raises(
        e.EndToEndPipelineError,
        match="date scope mismatch",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


@pytest.mark.parametrize(
    "run_id",
    [None, True, 0, -1, "123456789"],
)
def test_invalid_completed_run_id(
    databricks_evidence,
    run_id,
):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE]["run_id"] = run_id

    with pytest.raises(e.job_ledger.JobLedgerError):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


@pytest.mark.parametrize(
    "attempts",
    [None, True, 0, 2, "1"],
)
def test_invalid_submission_count(
    databricks_evidence,
    attempts,
):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE]["submission_attempts"] = attempts

    with pytest.raises(
        e.EndToEndPipelineError,
        match="submission count",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


@pytest.mark.parametrize(
    "attempts",
    [
        None,
        True,
        0,
        -1,
        "1",
        e.job_ledger.MAX_MONITOR_REQUESTS_PER_RUN + 1,
    ],
)
def test_invalid_monitoring_count(
    databricks_evidence,
    attempts,
):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE]["monitor_attempts"] = attempts

    with pytest.raises(
        e.EndToEndPipelineError,
        match="monitoring count",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


@pytest.mark.parametrize(
    "field",
    ["monitor_pending", "cancel_pending"],
)
@pytest.mark.parametrize(
    "value",
    [True, None, 0],
)
def test_unresolved_completed_job_operation(
    databricks_evidence,
    field,
    value,
):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE][field] = value

    with pytest.raises(
        e.EndToEndPipelineError,
        match="unresolved operations",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


def test_manually_reconciled_job_rejected(
    databricks_evidence,
):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"][SCOPE]["manual_reconciliation"] = {
        "provider_authenticated": False,
    }

    with pytest.raises(
        e.EndToEndPipelineError,
        match="requires review",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


def test_completed_job_missing(databricks_evidence):

    handoff, snapshot = databricks_evidence

    snapshot["jobs"].clear()

    with pytest.raises(
        e.EndToEndPipelineError,
        match="not completed",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


def test_invalid_handoff_blocks_evidence(
    databricks_evidence,
):

    handoff, snapshot = databricks_evidence

    e.job_ledger.validate_handoff.side_effect = e.job_ledger.JobLedgerError(
        "Invalid handoff"
    )

    with pytest.raises(
        e.job_ledger.JobLedgerError,
        match="Invalid handoff",
    ):
        e.verify_completed_databricks_job(
            handoff,
            snapshot,
        )


# ============================================================
# EXTRACTION STAGE INTEGRATION TESTS
# ============================================================


@pytest.fixture
def extraction_stage_dependencies(monkeypatch):

    preflight = {
        "status": "dry_run",
        "date_utc": "2026-12-15",
        "api_requests_made": 0,
    }

    completed = {
        "status": "success",
        "date_utc": "2026-12-15",
        "api_requests_made": 20,
        "live_run_manifest": "synthetic-live.json",
        "daily_run_manifest": "synthetic-daily.json",
    }

    extraction = Mock(side_effect=[preflight, completed])

    downstream = Mock(
        return_value={
            "date_scope": SCOPE,
            "supabase_status": "NOT_REGISTERED",
            "databricks_status": "NOT_REGISTERED",
        }
    )

    monkeypatch.setattr(
        "daily_pipeline_orchestrator.run_daily_pipeline",
        extraction,
    )

    monkeypatch.setattr(
        e,
        "inspect_downstream_ledgers",
        downstream,
    )

    return preflight, completed, extraction, downstream


def test_execute_new_extraction(
    tmp_path,
    extraction_stage_dependencies,
):

    _, _, extraction, downstream = extraction_stage_dependencies

    result = e.execute_extraction_stage(
        tmp_path,
        "2026-12-15",
        authorize_openaq=True,
    )

    assert result["status"] == "COMPLETED"
    assert result["date_scope"] == SCOPE
    assert result["openaq_api_requests_made"] == 20

    assert result["live_run_manifest"] == "synthetic-live.json"

    assert extraction.call_count == 2

    first, second = extraction.call_args_list

    assert first.kwargs["execute"] is False
    assert first.kwargs["authorize_openaq"] is False

    assert second.kwargs["execute"] is True
    assert second.kwargs["authorize_openaq"] is True

    downstream.assert_not_called()


def test_execute_reuses_extraction(
    tmp_path,
    extraction_stage_dependencies,
):

    preflight, completed, extraction, _ = extraction_stage_dependencies

    existing = {
        "status": "skipped",
        "reason": "already_processed",
        "date_utc": "2026-12-15",
        "api_requests_made": 0,
        "live_run_manifest": "existing-live.json",
        "daily_run_manifest": None,
    }

    preflight.clear()
    preflight.update(existing)

    completed.clear()
    completed.update(existing)

    result = e.execute_extraction_stage(
        tmp_path,
        "2026-12-15",
        authorize_openaq=True,
    )

    assert result["status"] == "REUSED"
    assert result["openaq_api_requests_made"] == 0
    assert result["daily_run_manifest"] is None
    assert extraction.call_count == 2


@pytest.mark.parametrize(
    "authorized",
    [False, None, 1, "true"],
)
def test_extraction_requires_authorization(
    tmp_path,
    extraction_stage_dependencies,
    authorized,
):

    _, _, extraction, downstream = extraction_stage_dependencies

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=authorized,
        )

    extraction.assert_not_called()
    downstream.assert_not_called()


def test_extraction_rejects_dry_run_mode(
    tmp_path,
    extraction_stage_dependencies,
):

    _, _, extraction, _ = extraction_stage_dependencies

    with pytest.raises(
        e.EndToEndPipelineError,
        match="cannot use dry-run",
    ):
        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            mode="dry_run",
        )

    extraction.assert_not_called()


def test_extraction_missing_registry(
    tmp_path,
    extraction_stage_dependencies,
):

    _, _, extraction, _ = extraction_stage_dependencies

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Registry directory does not exist",
    ):
        e.execute_extraction_stage(
            tmp_path / "missing",
            "2026-12-15",
            authorize_openaq=True,
        )

    extraction.assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "failed"),
        ("status", "success"),
        ("status", None),
        ("date_utc", "2026-12-14"),
        ("api_requests_made", 1),
        ("api_requests_made", -1),
        ("api_requests_made", True),
        ("api_requests_made", False),
        ("api_requests_made", None),
        ("api_requests_made", "0"),
    ],
)
def test_invalid_extraction_preflight(
    tmp_path,
    extraction_stage_dependencies,
    field,
    value,
):

    preflight, _, extraction, _ = extraction_stage_dependencies

    preflight[field] = value

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=True,
        )

    assert extraction.call_count == 1


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "failed"),
        ("status", "dry_run"),
        ("status", None),
        ("date_utc", "2026-12-14"),
        ("api_requests_made", -1),
        ("api_requests_made", True),
        ("api_requests_made", False),
        ("api_requests_made", None),
        ("api_requests_made", "20"),
        ("live_run_manifest", None),
        ("live_run_manifest", ""),
        ("live_run_manifest", "   "),
        ("live_run_manifest", 123),
    ],
)
def test_invalid_extraction_result(
    tmp_path,
    extraction_stage_dependencies,
    field,
    value,
):

    _, completed, extraction, _ = extraction_stage_dependencies

    completed[field] = value

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=True,
        )

    assert extraction.call_count == 2


@pytest.mark.parametrize(
    "reason,requests",
    [
        ("unexpected_reason", 0),
        (None, 0),
        ("already_processed", 1),
    ],
)
def test_invalid_extraction_skip(
    tmp_path,
    extraction_stage_dependencies,
    reason,
    requests,
):

    _, completed, extraction, _ = extraction_stage_dependencies

    completed.update(
        {
            "status": "skipped",
            "reason": reason,
            "api_requests_made": requests,
        }
    )

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=True,
        )

    assert extraction.call_count == 2


def test_extraction_failure_not_retried(
    tmp_path,
    extraction_stage_dependencies,
):

    preflight, _, extraction, _ = extraction_stage_dependencies

    extraction.side_effect = [
        preflight,
        RuntimeError("Synthetic extraction failure"),
    ]

    with pytest.raises(
        RuntimeError,
        match="Synthetic extraction failure",
    ):
        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=True,
        )

    assert extraction.call_count == 2


def test_extraction_interrupt_not_retried(
    tmp_path,
    extraction_stage_dependencies,
):

    preflight, _, extraction, _ = extraction_stage_dependencies

    extraction.side_effect = [
        preflight,
        KeyboardInterrupt(),
    ]

    with pytest.raises(KeyboardInterrupt):

        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=True,
        )

    assert extraction.call_count == 2


@pytest.mark.parametrize(
    "supabase_status,databricks_status",
    [
        ("AVAILABLE", "NOT_REGISTERED"),
        ("IN_PROGRESS", "NOT_REGISTERED"),
        ("FAILED", "NOT_REGISTERED"),
        ("NOT_REGISTERED", "AVAILABLE"),
        ("NOT_REGISTERED", "SUBMITTED"),
        ("NOT_REGISTERED", "MONITORING"),
        ("NOT_REGISTERED", "UNCERTAIN"),
        ("NOT_REGISTERED", "FAILED"),
        ("NOT_REGISTERED", "COMPLETED"),
    ],
)
def test_extraction_blocks_downstream_conflicts(
    tmp_path,
    extraction_stage_dependencies,
    monkeypatch,
    supabase_status,
    databricks_status,
):

    _, _, extraction, downstream = extraction_stage_dependencies

    monkeypatch.setattr(
        e.daily_transport,
        "authorize",
        Mock(),
    )

    downstream.return_value.update(
        {
            "supabase_status": supabase_status,
            "databricks_status": databricks_status,
        }
    )

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            mode="extraction_and_ingestion",
            authorize_openaq=True,
            authorize_supabase=True,
        )

    extraction.assert_not_called()


@pytest.mark.parametrize(
    "supabase_status,databricks_status",
    [
        ("COMPLETED", "NOT_REGISTERED"),
        ("COMPLETED", "COMPLETED"),
    ],
)
def test_extraction_blocks_missing_history(
    tmp_path,
    extraction_stage_dependencies,
    monkeypatch,
    supabase_status,
    databricks_status,
):

    _, _, extraction, downstream = extraction_stage_dependencies

    monkeypatch.setattr(
        e.daily_transport,
        "authorize",
        Mock(),
    )

    downstream.return_value.update(
        {
            "supabase_status": supabase_status,
            "databricks_status": databricks_status,
        }
    )

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Downstream state exists",
    ):
        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            mode="extraction_and_ingestion",
            authorize_openaq=True,
            authorize_supabase=True,
        )

    assert extraction.call_count == 1


def test_extraction_rechecks_authorization(
    tmp_path,
    extraction_stage_dependencies,
    monkeypatch,
):

    _, _, extraction, _ = extraction_stage_dependencies

    authorization = Mock(
        side_effect=[
            None,
            e.EndToEndPipelineError("Authorization revoked"),
        ]
    )

    monkeypatch.setattr(
        e,
        "validate_authorizations",
        authorization,
    )

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Authorization revoked",
    ):
        e.execute_extraction_stage(
            tmp_path,
            "2026-12-15",
            authorize_openaq=True,
        )

    assert authorization.call_count == 2
    assert extraction.call_count == 1


def test_extraction_safety_flags(
    tmp_path,
    extraction_stage_dependencies,
):

    result = e.execute_extraction_stage(
        tmp_path,
        "2026-12-15",
        authorize_openaq=True,
    )

    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False
    assert result["production_enabled"] is False


# ============================================================
# PERSISTENT INGESTION EVIDENCE TESTS
# ============================================================


@pytest.fixture
def persistent_ingestion_dependencies(
    monkeypatch,
    tmp_path,
):

    from databricks_integration import daily_handoff

    plan = {
        "date_scope": SCOPE,
        "extraction_run_id": "synthetic-extraction",
        "live_run_id": "synthetic-live",
    }

    snapshot = {"batches": {}}

    evidence = {
        "date_scope": SCOPE,
        "plan_sha256": "a" * 64,
        "verified_object_count": 10,
        "ledger_evidence_verified": True,
        "execution_report_verified": False,
        "cloud_requests_made": 0,
    }

    batch = {"status": "COMPLETED"}
    report = {"status": "success"}
    report_path = tmp_path / "report.json"

    completed = Mock(return_value=evidence)
    ledger_validator = Mock(return_value=batch)

    report_loader = Mock(
        return_value=(
            report,
            "b" * 64,
            report_path,
        )
    )

    report_validator = Mock()

    monkeypatch.setattr(
        e,
        "verify_completed_ingestion",
        completed,
    )

    monkeypatch.setattr(
        daily_handoff,
        "validate_ledger_snapshot",
        ledger_validator,
    )

    monkeypatch.setattr(
        daily_handoff,
        "load_execution_report",
        report_loader,
    )

    monkeypatch.setattr(
        daily_handoff,
        "validate_execution_report",
        report_validator,
    )

    return {
        "plan": plan,
        "snapshot": snapshot,
        "batch": batch,
        "report": report,
        "report_path": report_path,
        "completed": completed,
        "ledger_validator": ledger_validator,
        "report_loader": report_loader,
        "report_validator": report_validator,
    }


def test_persistent_ingestion_verified(
    persistent_ingestion_dependencies,
    tmp_path,
):

    d = persistent_ingestion_dependencies

    result = e.verify_persistent_ingestion(
        d["plan"],
        d["snapshot"],
        project_root=tmp_path,
    )

    assert result["ledger_evidence_verified"] is True
    assert result["execution_report_verified"] is True
    assert result["report_sha256"] == "b" * 64
    assert result["report_path"] == str(d["report_path"])
    assert result["verified_object_count"] == 10

    assert result["databricks_ingestion_eligible"] is True
    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False
    assert result["production_enabled"] is False

    d["completed"].assert_called_once_with(
        d["plan"],
        d["snapshot"],
    )

    d["ledger_validator"].assert_called_once_with(
        d["snapshot"],
        d["plan"],
        "a" * 64,
    )

    d["report_loader"].assert_called_once_with(
        tmp_path,
        d["plan"],
    )

    d["report_validator"].assert_called_once_with(
        d["report"],
        d["plan"],
        "a" * 64,
        d["batch"],
    )


@pytest.mark.parametrize(
    "failing_stage",
    [
        "completed",
        "ledger_validator",
        "report_loader",
        "report_validator",
    ],
)
def test_persistent_ingestion_validation_failure(
    persistent_ingestion_dependencies,
    tmp_path,
    failing_stage,
):

    d = persistent_ingestion_dependencies

    d[failing_stage].side_effect = RuntimeError("Synthetic evidence failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic evidence failure",
    ):
        e.verify_persistent_ingestion(
            d["plan"],
            d["snapshot"],
            project_root=tmp_path,
        )

    stages = [
        "completed",
        "ledger_validator",
        "report_loader",
        "report_validator",
    ]

    for stage in stages[stages.index(failing_stage) + 1 :]:
        d[stage].assert_not_called()


@pytest.mark.parametrize(
    "checksum",
    [None, "", "A" * 64, "a" * 63],
)
def test_persistent_report_invalid_checksum(
    persistent_ingestion_dependencies,
    tmp_path,
    checksum,
):

    d = persistent_ingestion_dependencies

    d["report_loader"].return_value = (
        d["report"],
        checksum,
        d["report_path"],
    )

    with pytest.raises(e.EndToEndPipelineError):

        e.verify_persistent_ingestion(
            d["plan"],
            d["snapshot"],
            project_root=tmp_path,
        )

    d["report_validator"].assert_not_called()


# ============================================================
# SUPABASE INGESTION STAGE FIXTURE
# ============================================================


@pytest.fixture
def ingestion_stage_dependencies(
    monkeypatch,
    tmp_path,
):

    checksum = "a" * 64

    extraction = {
        "stage": "extraction",
        "status": "COMPLETED",
        "date_utc": "2026-12-15",
        "date_scope": SCOPE,
        "live_run_manifest": "synthetic-live.json",
        "production_enabled": False,
    }

    plan = {
        "date_scope": SCOPE,
        "measurement_date_utc": "2026-12-15",
        "extraction_run_id": "synthetic-extraction",
        "live_run_id": "synthetic-live",
        "total_measurements": 960,
        "objects": [{"key": f"object-{i}.json.gz"} for i in range(10)],
    }

    objects = tuple(object() for _ in range(10))

    before = {"batches": {}}

    after = {
        "batches": {
            SCOPE: {
                "status": "COMPLETED",
                "plan_sha256": checksum,
                "object_states": {obj["key"]: "VERIFIED" for obj in plan["objects"]},
            },
        },
    }

    report_path = str(tmp_path / "report.json")

    transport_result = {
        "status": "success",
        "date_scope": SCOPE,
        "plan_sha256": checksum,
        "extraction_run_id": plan["extraction_run_id"],
        "live_run_id": plan["live_run_id"],
        "databricks_ingestion_eligible": True,
        "report_path": report_path,
    }

    evidence = {
        "date_scope": SCOPE,
        "plan_sha256": checksum,
        "report_sha256": "b" * 64,
        "report_path": report_path,
        "verified_object_count": 10,
        "ledger_evidence_verified": True,
        "execution_report_verified": True,
        "databricks_ingestion_eligible": True,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }

    ledger = Mock()

    ledger.snapshot.side_effect = [
        before,
        after,
    ]

    authorization = Mock()

    prepare = Mock(return_value=(plan, objects))

    transport = Mock(return_value=transport_result)

    verify = Mock(return_value=evidence)

    ledger_factory = Mock(return_value=ledger)

    monkeypatch.setattr(
        e.daily_transport,
        "authorize",
        authorization,
    )

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion.prepare_daily_batch",
        prepare,
    )

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion.plan_sha256",
        Mock(return_value=checksum),
    )

    monkeypatch.setattr(
        "supabase_integration.daily_ingestion_ledger.validate_plan",
        Mock(side_effect=lambda value: value),
    )

    monkeypatch.setattr(
        e,
        "DailyIngestionLedger",
        ledger_factory,
    )

    monkeypatch.setattr(
        e.daily_transport,
        "execute_daily",
        transport,
    )

    monkeypatch.setattr(
        e,
        "verify_persistent_ingestion",
        verify,
    )

    return {
        "checksum": checksum,
        "extraction": extraction,
        "plan": plan,
        "objects": objects,
        "before": before,
        "after": after,
        "ledger": ledger,
        "ledger_factory": ledger_factory,
        "authorization": authorization,
        "prepare": prepare,
        "transport": transport,
        "transport_result": transport_result,
        "verify": verify,
        "evidence": evidence,
    }


def run_test_ingestion(d):

    return e.execute_ingestion_stage(
        d["extraction"],
        expected_plan_sha256=d["checksum"],
        authorize_supabase=True,
    )


def test_new_ingestion_stage(
    ingestion_stage_dependencies,
):

    d = ingestion_stage_dependencies

    result = run_test_ingestion(d)

    assert result["status"] == "COMPLETED"
    assert result["stage"] == "supabase_ingestion"
    assert result["date_scope"] == SCOPE
    assert result["total_measurements"] == 960
    assert result["verified_object_count"] == 10

    assert result["execution_report_verified"] is True
    assert result["new_cloud_requests_made"] is None

    d["transport"].assert_called_once_with(
        "synthetic-live.json",
        expected_plan_sha256=d["checksum"],
        authorized=True,
        recover_unclaimed=False,
    )

    d["verify"].assert_called_once_with(
        d["plan"],
        d["after"],
    )

    assert d["ledger"].snapshot.call_count == 2
    assert d["authorization"].call_count == 2


def test_reuse_completed_ingestion(
    ingestion_stage_dependencies,
):

    d = ingestion_stage_dependencies

    d["ledger"].snapshot.side_effect = None

    d["ledger"].snapshot.return_value = d["after"]

    result = run_test_ingestion(d)

    assert result["status"] == "REUSED"
    assert result["new_cloud_requests_made"] == 0
    assert result["execution_report_verified"] is True

    d["transport"].assert_not_called()

    d["verify"].assert_called_once_with(
        d["plan"],
        d["after"],
    )


@pytest.mark.parametrize(
    "authorized",
    [False, None, 1, "true"],
)
def test_ingestion_requires_authorization(
    ingestion_stage_dependencies,
    authorized,
):

    d = ingestion_stage_dependencies

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_ingestion_stage(
            d["extraction"],
            expected_plan_sha256=d["checksum"],
            authorize_supabase=authorized,
        )

    d["prepare"].assert_not_called()
    d["ledger_factory"].assert_not_called()
    d["transport"].assert_not_called()


@pytest.mark.parametrize(
    "checksum",
    [None, "", "b" * 64, "A" * 64, "a" * 63],
)
def test_ingestion_rejects_unapproved_plan(
    ingestion_stage_dependencies,
    checksum,
):

    d = ingestion_stage_dependencies

    with pytest.raises(e.EndToEndPipelineError):

        e.execute_ingestion_stage(
            d["extraction"],
            expected_plan_sha256=checksum,
            authorize_supabase=True,
        )

    d["ledger_factory"].assert_not_called()
    d["transport"].assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("stage", "unknown"),
        ("status", "FAILED"),
        ("status", "dry_run"),
        ("status", None),
        ("date_scope", OTHER_SCOPE),
        ("production_enabled", True),
        ("production_enabled", None),
        ("live_run_manifest", None),
        ("live_run_manifest", ""),
        ("live_run_manifest", "   "),
        ("live_run_manifest", 123),
    ],
)
def test_ingestion_rejects_invalid_extraction(
    ingestion_stage_dependencies,
    field,
    value,
):

    d = ingestion_stage_dependencies

    d["extraction"][field] = value

    with pytest.raises(e.EndToEndPipelineError):
        run_test_ingestion(d)

    d["prepare"].assert_not_called()
    d["transport"].assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("date_scope", OTHER_SCOPE),
        ("measurement_date_utc", "2026-12-14"),
        ("objects", []),
    ],
)
def test_ingestion_plan_identity_mismatch(
    ingestion_stage_dependencies,
    field,
    value,
):

    d = ingestion_stage_dependencies

    d["plan"][field] = value

    with pytest.raises(e.EndToEndPipelineError):
        run_test_ingestion(d)

    d["ledger_factory"].assert_not_called()
    d["transport"].assert_not_called()


@pytest.mark.parametrize(
    "status",
    [
        "AVAILABLE",
        "IN_PROGRESS",
        "FAILED",
        "UNKNOWN",
    ],
)
def test_ingestion_blocks_unsafe_ledger_state(
    ingestion_stage_dependencies,
    status,
):

    d = ingestion_stage_dependencies

    d["before"]["batches"][SCOPE] = {
        "status": status,
    }

    with pytest.raises(e.EndToEndPipelineError):
        run_test_ingestion(d)

    d["transport"].assert_not_called()
    d["verify"].assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "failed"),
        ("status", "uncertain"),
        ("status", None),
        ("date_scope", OTHER_SCOPE),
        ("plan_sha256", "c" * 64),
        ("extraction_run_id", "unexpected"),
        ("live_run_id", "unexpected"),
        ("databricks_ingestion_eligible", False),
        ("databricks_ingestion_eligible", 1),
    ],
)
def test_ingestion_invalid_transport_result(
    ingestion_stage_dependencies,
    field,
    value,
):

    d = ingestion_stage_dependencies

    d["transport_result"][field] = value

    with pytest.raises(e.EndToEndPipelineError):
        run_test_ingestion(d)

    assert d["transport"].call_count == 1

    d["verify"].assert_not_called()


@pytest.mark.parametrize(
    "path",
    [None, 123, "unexpected-report.json"],
)
def test_ingestion_report_path_mismatch(
    ingestion_stage_dependencies,
    path,
):

    d = ingestion_stage_dependencies

    d["transport_result"]["report_path"] = path

    with pytest.raises(
        e.EndToEndPipelineError,
        match="report path mismatch",
    ):
        run_test_ingestion(d)

    assert d["transport"].call_count == 1


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("Synthetic transport failure"),
        KeyboardInterrupt(),
    ],
)
def test_ingestion_failure_not_retried(
    ingestion_stage_dependencies,
    error,
):

    d = ingestion_stage_dependencies

    d["transport"].side_effect = error

    with pytest.raises(type(error)):
        run_test_ingestion(d)

    assert d["transport"].call_count == 1

    d["verify"].assert_not_called()


@pytest.mark.parametrize(
    "reuse",
    [True, False],
)
def test_ingestion_evidence_failure_blocks_handoff(
    ingestion_stage_dependencies,
    reuse,
):

    d = ingestion_stage_dependencies

    if reuse:

        d["ledger"].snapshot.side_effect = None

        d["ledger"].snapshot.return_value = d["after"]

    d["verify"].side_effect = RuntimeError("Invalid persistent evidence")

    with pytest.raises(
        RuntimeError,
        match="Invalid persistent evidence",
    ):
        run_test_ingestion(d)

    assert d["transport"].call_count == (0 if reuse else 1)


def test_ingestion_authorization_revoked(
    ingestion_stage_dependencies,
):

    d = ingestion_stage_dependencies

    d["authorization"].side_effect = [
        None,
        e.EndToEndPipelineError("Authorization revoked"),
    ]

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Authorization revoked",
    ):
        run_test_ingestion(d)

    d["transport"].assert_not_called()


def test_ingestion_safety_flags(
    ingestion_stage_dependencies,
):

    d = ingestion_stage_dependencies

    result = run_test_ingestion(d)

    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False
    assert result["production_enabled"] is False


# ============================================================
# DATABRICKS HANDOFF STAGE TESTS
# ============================================================


@pytest.fixture
def handoff_stage_dependencies(monkeypatch):

    from databricks_integration import daily_handoff

    checksum = "a" * 64
    report_checksum = "b" * 64
    request_checksum = "c" * 64

    report_path = e.PROJECT_ROOT / "synthetic-report.json"

    ingestion = {
        "stage": "supabase_ingestion",
        "status": "COMPLETED",
        "date_utc": "2026-12-15",
        "date_scope": SCOPE,
        "live_run_manifest": "synthetic-live.json",
        "plan_sha256": checksum,
        "report_sha256": report_checksum,
        "report_path": str(report_path),
        "extraction_run_id": "synthetic-extraction",
        "live_run_id": "synthetic-live",
        "verified_object_count": 10,
        "total_measurements": 960,
        "ledger_evidence_verified": True,
        "execution_report_verified": True,
        "databricks_ingestion_eligible": True,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }

    handoff = {
        "schema_version": 1,
        "status": "validated",
        "execution_mode": "offline_databricks_handoff",
        "job_id": daily_handoff.JOB_ID,
        "auth_profile": daily_handoff.AUTH_PROFILE,
        "date_scope": SCOPE,
        "measurement_date_utc": "2026-12-15",
        "plan_sha256": checksum,
        "report_sha256": report_checksum,
        "request_sha256": request_checksum,
        "report_path": "synthetic-report.json",
        "extraction_run_id": "synthetic-extraction",
        "live_run_id": "synthetic-live",
        "verified_object_count": 10,
        "total_measurements": 960,
        "cloud_requests_made": 0,
        "automatic_retry_enabled": False,
        "job_submission_authorized": False,
        "production_enabled": False,
    }

    snapshot = {"jobs": {}}

    ledger = Mock()
    ledger.snapshot.return_value = snapshot

    authorization = Mock()
    prepare = Mock(return_value=handoff)
    validate = Mock()
    ledger_factory = Mock(return_value=ledger)

    completed_evidence = {
        "status": "COMPLETED",
        "run_id": 123456789,
        "ledger_evidence_verified": True,
    }

    verify = Mock(return_value=completed_evidence)

    # Fail immediately if submission is attempted.

    submit = Mock(
        side_effect=AssertionError("Job submission is forbidden during handoff.")
    )

    monkeypatch.setattr(
        daily_handoff,
        "authorize",
        authorization,
    )

    monkeypatch.setattr(
        daily_handoff,
        "prepare_daily_handoff",
        prepare,
    )

    monkeypatch.setattr(
        e.job_ledger,
        "validate_handoff",
        validate,
    )

    monkeypatch.setattr(
        e.job_ledger,
        "DatabricksJobLedger",
        ledger_factory,
    )

    monkeypatch.setattr(
        e,
        "verify_completed_databricks_job",
        verify,
    )

    monkeypatch.setattr(
        e.job_transport,
        "submit_daily_job",
        submit,
    )

    yield {
        "checksum": checksum,
        "ingestion": ingestion,
        "handoff": handoff,
        "snapshot": snapshot,
        "ledger": ledger,
        "ledger_factory": ledger_factory,
        "authorization": authorization,
        "prepare": prepare,
        "validate": validate,
        "verify": verify,
        "submit": submit,
        "completed_evidence": completed_evidence,
    }

    submit.assert_not_called()


def run_test_handoff(d):

    return e.prepare_databricks_stage(
        d["ingestion"],
        expected_plan_sha256=d["checksum"],
        authorize_databricks=True,
    )


# ============================================================
# SUCCESSFUL HANDOFF
# ============================================================


def test_prepare_new_databricks_handoff(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    result = run_test_handoff(d)

    assert result["stage"] == "databricks_handoff"
    assert result["status"] == "PREPARED"
    assert result["date_scope"] == SCOPE

    assert result["job_id"] == 295409441281973
    assert result["auth_profile"] == "air-quality-pipeline"

    assert result["plan_sha256"] == "a" * 64
    assert result["report_sha256"] == "b" * 64
    assert result["request_sha256"] == "c" * 64

    assert result["verified_object_count"] == 10
    assert result["total_measurements"] == 960

    assert result["databricks_ledger_status"] == "NOT_REGISTERED"
    assert result["completed_job_evidence"] is None

    d["prepare"].assert_called_once_with(
        "synthetic-live.json",
        expected_plan_sha256=d["checksum"],
        authorized=True,
        project_root=e.PROJECT_ROOT,
    )

    d["validate"].assert_called_once_with(d["handoff"])

    assert d["ledger"].snapshot.call_count == 2
    assert d["authorization"].call_count == 2

    d["verify"].assert_not_called()


def test_handoff_accepts_reused_ingestion(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    d["ingestion"]["status"] = "REUSED"

    result = run_test_handoff(d)

    assert result["status"] == "PREPARED"


def test_handoff_reuses_completed_job(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    d["snapshot"]["jobs"][SCOPE] = {
        "status": "COMPLETED",
    }

    result = run_test_handoff(d)

    assert result["status"] == "REUSED"

    assert result["databricks_ledger_status"] == "COMPLETED"

    assert result["completed_job_evidence"] == d["completed_evidence"]

    d["verify"].assert_called_once_with(
        d["handoff"],
        d["snapshot"],
    )


# ============================================================
# AUTHORIZATION AND CHECKSUM PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "authorized",
    [False, None, 1, "true"],
)
def test_handoff_requires_authorization(
    handoff_stage_dependencies,
    authorized,
):

    d = handoff_stage_dependencies

    with pytest.raises(e.EndToEndPipelineError):

        e.prepare_databricks_stage(
            d["ingestion"],
            expected_plan_sha256=d["checksum"],
            authorize_databricks=authorized,
        )

    d["authorization"].assert_not_called()
    d["ledger_factory"].assert_not_called()
    d["prepare"].assert_not_called()


@pytest.mark.parametrize(
    "checksum",
    [None, "", "b" * 64, "A" * 64, "a" * 63],
)
def test_handoff_rejects_unapproved_plan(
    handoff_stage_dependencies,
    checksum,
):

    d = handoff_stage_dependencies

    with pytest.raises(e.EndToEndPipelineError):

        e.prepare_databricks_stage(
            d["ingestion"],
            expected_plan_sha256=checksum,
            authorize_databricks=True,
        )

    d["ledger_factory"].assert_not_called()
    d["prepare"].assert_not_called()


# ============================================================
# UPSTREAM INGESTION VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("stage", "unknown"),
        ("status", "FAILED"),
        ("status", "uncertain"),
        ("status", None),
        ("ledger_evidence_verified", False),
        ("ledger_evidence_verified", 1),
        ("execution_report_verified", False),
        ("execution_report_verified", None),
        ("databricks_ingestion_eligible", False),
        ("databricks_ingestion_eligible", 1),
        ("automatic_retry_enabled", True),
        ("automatic_resume_enabled", True),
        ("production_enabled", True),
        ("production_enabled", None),
        ("date_scope", OTHER_SCOPE),
        ("date_utc", None),
        ("plan_sha256", "d" * 64),
        ("report_sha256", None),
        ("report_sha256", "B" * 64),
        ("live_run_manifest", None),
        ("live_run_manifest", ""),
        ("live_run_manifest", "   "),
        ("live_run_manifest", 123),
        ("report_path", None),
        ("report_path", ""),
        ("report_path", "   "),
        ("report_path", 123),
    ],
)
def test_handoff_rejects_invalid_ingestion(
    handoff_stage_dependencies,
    field,
    value,
):

    d = handoff_stage_dependencies

    d["ingestion"][field] = value

    with pytest.raises(e.EndToEndPipelineError):
        run_test_handoff(d)

    d["ledger_factory"].assert_not_called()
    d["prepare"].assert_not_called()


# ============================================================
# PERSISTENT EXECUTION STATE PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        "AVAILABLE",
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "FAILED",
        "UNCERTAIN",
        "UNKNOWN",
    ],
)
def test_handoff_blocks_unsafe_job_state(
    handoff_stage_dependencies,
    status,
):

    d = handoff_stage_dependencies

    d["snapshot"]["jobs"][SCOPE] = {
        "status": status,
    }

    with pytest.raises(e.EndToEndPipelineError):
        run_test_handoff(d)

    d["prepare"].assert_not_called()
    d["verify"].assert_not_called()


@pytest.mark.parametrize(
    "status",
    sorted(e.job_ledger.BLOCKING_STATES),
)
def test_handoff_blocks_unresolved_other_date(
    handoff_stage_dependencies,
    status,
):

    d = handoff_stage_dependencies

    d["snapshot"]["jobs"][OTHER_SCOPE] = {
        "status": status,
    }

    with pytest.raises(e.EndToEndPipelineError):
        run_test_handoff(d)

    d["prepare"].assert_not_called()


# ============================================================
# HANDOFF RESPONSE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("date_scope", OTHER_SCOPE),
        ("measurement_date_utc", "2026-12-14"),
        ("plan_sha256", "d" * 64),
        ("report_sha256", "d" * 64),
        ("request_sha256", None),
        ("request_sha256", "C" * 64),
        ("extraction_run_id", "unexpected"),
        ("live_run_id", "unexpected"),
        ("total_measurements", 999),
        ("verified_object_count", 9),
        ("report_path", None),
        ("report_path", ""),
        ("report_path", "unexpected.json"),
        ("cloud_requests_made", 1),
        ("cloud_requests_made", False),
        ("cloud_requests_made", None),
        ("automatic_retry_enabled", True),
        ("job_submission_authorized", True),
        ("production_enabled", True),
        ("production_enabled", None),
    ],
)
def test_handoff_rejects_invalid_response(
    handoff_stage_dependencies,
    field,
    value,
):

    d = handoff_stage_dependencies

    d["handoff"][field] = value

    with pytest.raises(e.EndToEndPipelineError):
        run_test_handoff(d)

    d["prepare"].assert_called_once()
    d["verify"].assert_not_called()


@pytest.mark.parametrize(
    "response",
    [None, [], "invalid", 123],
)
def test_handoff_rejects_invalid_response_type(
    handoff_stage_dependencies,
    response,
):

    d = handoff_stage_dependencies

    d["prepare"].return_value = response

    with pytest.raises(e.EndToEndPipelineError):
        run_test_handoff(d)

    d["validate"].assert_not_called()


# ============================================================
# STATE CHANGES AND FAILURE PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        "AVAILABLE",
        "SUBMITTED",
        "COMPLETED",
        "FAILED",
        "UNCERTAIN",
    ],
)
def test_handoff_detects_job_state_change(
    handoff_stage_dependencies,
    status,
):

    d = handoff_stage_dependencies

    d["ledger"].snapshot.side_effect = [
        {"jobs": {}},
        {
            "jobs": {
                SCOPE: {"status": status},
            },
        },
    ]

    with pytest.raises(e.EndToEndPipelineError):
        run_test_handoff(d)

    assert d["ledger"].snapshot.call_count == 2

    d["verify"].assert_not_called()


def test_handoff_completed_job_evidence_failure(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    d["snapshot"]["jobs"][SCOPE] = {
        "status": "COMPLETED",
    }

    d["verify"].side_effect = RuntimeError("Invalid completed job evidence")

    with pytest.raises(
        RuntimeError,
        match="Invalid completed job evidence",
    ):
        run_test_handoff(d)

    d["verify"].assert_called_once()


@pytest.mark.parametrize(
    "error",
    [
        RuntimeError("Synthetic handoff failure"),
        KeyboardInterrupt(),
    ],
)
def test_handoff_failure_not_retried(
    handoff_stage_dependencies,
    error,
):

    d = handoff_stage_dependencies

    d["prepare"].side_effect = error

    with pytest.raises(type(error)):
        run_test_handoff(d)

    d["prepare"].assert_called_once()
    d["validate"].assert_not_called()


def test_handoff_validator_failure(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    d["validate"].side_effect = RuntimeError("Invalid handoff evidence")

    with pytest.raises(
        RuntimeError,
        match="Invalid handoff evidence",
    ):
        run_test_handoff(d)

    assert d["ledger"].snapshot.call_count == 1

    d["verify"].assert_not_called()


def test_handoff_authorization_revoked(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    d["authorization"].side_effect = [
        None,
        e.EndToEndPipelineError("Authorization revoked"),
    ]

    with pytest.raises(
        e.EndToEndPipelineError,
        match="Authorization revoked",
    ):
        run_test_handoff(d)

    assert d["authorization"].call_count == 2


def test_handoff_safety_flags(
    handoff_stage_dependencies,
):

    d = handoff_stage_dependencies

    result = run_test_handoff(d)

    assert result["cloud_requests_made"] == 0
    assert result["job_submission_authorized"] is False
    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False
    assert result["production_enabled"] is False

    d["submit"].assert_not_called()


# ============================================================
# GUARDED DATABRICKS SUBMISSION STAGE TESTS
# ============================================================


@pytest.fixture
def submission_stage_dependencies(
    monkeypatch,
    handoff_stage_dependencies,
):
    d = handoff_stage_dependencies

    handoff_result = run_test_handoff(d)

    handoff = d["handoff"]

    approvals = {
        "expected_plan_sha256": handoff["plan_sha256"],
        "expected_request_sha256": handoff["request_sha256"],
        "expected_report_sha256": handoff["report_sha256"],
    }

    submitted_job = {
        "scope": SCOPE,
        "status": "SUBMITTED",
        "owner": "a" * 32,
        "run_id": 123456789,
        "plan_sha256": handoff["plan_sha256"],
        "request_sha256": handoff["request_sha256"],
        "report_sha256": handoff["report_sha256"],
        "submission_attempts": 1,
        "monitor_attempts": 0,
        "cancel_attempts": 0,
        "monitor_pending": False,
        "cancel_pending": False,
    }

    submitted_snapshot = {
        "jobs": {
            SCOPE: submitted_job,
        },
    }

    owned_ledger = Mock()
    owned_ledger.scope = SCOPE
    owned_ledger.owner = "a" * 32
    owned_ledger.snapshot.return_value = submitted_snapshot

    submission = e.job_transport.SubmissionResult(
        job_id=handoff["job_id"],
        run_id=123456789,
        date_scope=SCOPE,
        plan_sha256=handoff["plan_sha256"],
        request_sha256=handoff["request_sha256"],
        status="SUBMITTED",
        ledger=owned_ledger,
    )

    transport_authorize = Mock()
    submission_transport = Mock(return_value=submission)

    forbidden_cli = Mock(side_effect=AssertionError("Actual CLI execution forbidden."))

    monkeypatch.setattr(
        e.job_transport,
        "authorize",
        transport_authorize,
    )

    monkeypatch.setattr(
        e.job_transport,
        "submit_daily_job",
        submission_transport,
    )

    monkeypatch.setattr(
        e.job_transport,
        "execute_cli",
        forbidden_cli,
    )

    d["authorization"].reset_mock()
    d["prepare"].reset_mock()
    d["validate"].reset_mock()
    d["verify"].reset_mock()
    d["ledger_factory"].reset_mock()
    d["ledger"].snapshot.reset_mock()

    yield {
        **d,
        "handoff_result": handoff_result,
        "approvals": approvals,
        "submitted_job": submitted_job,
        "submitted_snapshot": submitted_snapshot,
        "owned_ledger": owned_ledger,
        "submission": submission,
        "transport_authorize": transport_authorize,
        "submission_transport": submission_transport,
        "forbidden_cli": forbidden_cli,
    }

    forbidden_cli.assert_not_called()


def run_test_submission(d, **overrides):

    arguments = {
        **d["approvals"],
        "authorize_databricks": True,
        **overrides,
    }

    return e.execute_databricks_submission_stage(
        d["handoff_result"],
        **arguments,
    )


# ============================================================
# SUCCESSFUL SIMULATED SUBMISSION
# ============================================================


def test_submission_stage_success(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    result = run_test_submission(d)

    assert result["status"] == "SUBMITTED"
    assert result["stage"] == "databricks_submission"
    assert result["date_scope"] == SCOPE
    assert result["run_id"] == 123456789

    assert result["submission_performed"] is True
    assert result["new_submission_requests"] == 1
    assert result["monitoring_required"] is True

    assert result["ledger_evidence_verified"] is True
    assert result["databricks_ledger_status"] == "SUBMITTED"
    assert result["completed_job_evidence"] is None

    assert result["submission"] is d["submission"]

    assert result["automatic_retry_enabled"] is False
    assert result["automatic_resume_enabled"] is False
    assert result["production_enabled"] is False

    d["submission_transport"].assert_called_once_with(
        "synthetic-live.json",
        **d["approvals"],
        authorized=True,
        project_root=e.PROJECT_ROOT,
    )

    d["owned_ledger"].snapshot.assert_called_once()


# ============================================================
# AUTHORIZATION PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "authorization",
    [False, None, 0, 1, "true", [], {}],
)
def test_submission_stage_requires_authorization(
    submission_stage_dependencies,
    authorization,
):
    d = submission_stage_dependencies

    with pytest.raises(
        RuntimeError,
        match="Databricks submission authorization required",
    ):
        run_test_submission(
            d,
            authorize_databricks=authorization,
        )

    d["authorization"].assert_not_called()
    d["ledger_factory"].assert_not_called()
    d["submission_transport"].assert_not_called()


# ============================================================
# APPROVAL CHECKSUM PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "field",
    [
        "expected_plan_sha256",
        "expected_request_sha256",
        "expected_report_sha256",
    ],
)
@pytest.mark.parametrize(
    "value",
    [None, "", "a" * 63, "A" * 64, "g" * 64, True],
)
def test_submission_stage_invalid_approval(
    submission_stage_dependencies,
    field,
    value,
):
    d = submission_stage_dependencies

    with pytest.raises(
        RuntimeError,
        match="Invalid SHA-256 checksum",
    ):
        run_test_submission(d, **{field: value})

    d["ledger_factory"].assert_not_called()
    d["submission_transport"].assert_not_called()


@pytest.mark.parametrize(
    "field",
    [
        "expected_plan_sha256",
        "expected_request_sha256",
        "expected_report_sha256",
    ],
)
def test_submission_stage_approval_mismatch(
    submission_stage_dependencies,
    field,
):
    d = submission_stage_dependencies

    with pytest.raises(
        RuntimeError,
        match="Approved handoff",
    ):
        run_test_submission(
            d,
            **{field: "f" * 64},
        )

    d["ledger_factory"].assert_not_called()
    d["submission_transport"].assert_not_called()


# ============================================================
# UPSTREAM EVIDENCE PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", True),
        ("schema_version", 999),
        ("stage", "supabase_ingestion"),
        ("status", "FAILED"),
        ("status", None),
        ("job_submission_authorized", True),
        ("automatic_retry_enabled", True),
        ("automatic_resume_enabled", True),
        ("production_enabled", True),
        ("cloud_requests_made", True),
        ("cloud_requests_made", 1),
        ("date_utc", "2026-12-14"),
        ("date_scope", "pm25:2026-12-14"),
        ("live_run_manifest", ""),
        ("live_run_manifest", None),
        ("handoff", None),
        ("job_id", True),
        ("job_id", 999),
        ("auth_profile", "unexpected-profile"),
        ("verified_object_count", True),
        ("verified_object_count", 9),
        ("total_measurements", 959),
    ],
)
def test_submission_stage_invalid_upstream_evidence(
    submission_stage_dependencies,
    field,
    value,
):
    d = submission_stage_dependencies

    d["handoff_result"][field] = value

    with pytest.raises(RuntimeError):
        run_test_submission(d)

    d["ledger_factory"].assert_not_called()
    d["submission_transport"].assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("plan_sha256", "f" * 64),
        ("request_sha256", "f" * 64),
        ("report_sha256", "f" * 64),
        ("date_scope", "pm25:2026-12-14"),
        ("measurement_date_utc", "2026-12-14"),
    ],
)
def test_submission_stage_embedded_evidence_mismatch(
    submission_stage_dependencies,
    field,
    value,
):
    d = submission_stage_dependencies

    d["handoff_result"]["handoff"][field] = value

    with pytest.raises(RuntimeError):
        run_test_submission(d)

    d["ledger_factory"].assert_not_called()
    d["submission_transport"].assert_not_called()


# ============================================================
# PERSISTENT STATE PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "FAILED",
        "UNCERTAIN",
    ],
)
@pytest.mark.parametrize(
    "scope",
    [SCOPE, OTHER_SCOPE],
)
def test_submission_stage_blocks_unresolved_execution(
    submission_stage_dependencies,
    status,
    scope,
):
    d = submission_stage_dependencies

    d["snapshot"]["jobs"][scope] = {
        "status": status,
    }

    with pytest.raises(
        RuntimeError,
        match="Unresolved Databricks execution",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_not_called()


@pytest.mark.parametrize(
    "status",
    ["AVAILABLE", "COMPLETED"],
)
def test_submission_stage_detects_changed_state(
    submission_stage_dependencies,
    status,
):
    d = submission_stage_dependencies

    d["snapshot"]["jobs"][SCOPE] = {
        "status": status,
    }

    with pytest.raises(
        RuntimeError,
        match="Databricks execution state changed",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_not_called()


def test_submission_stage_rejects_unexpected_completed_evidence(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    d["handoff_result"]["completed_job_evidence"] = {
        "run_id": 123456789,
    }

    with pytest.raises(
        RuntimeError,
        match="Unexpected completed job evidence",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_not_called()


# ============================================================
# COMPLETED JOB REUSE
# ============================================================


def prepare_completed_submission_fixture(d):

    d["snapshot"]["jobs"][SCOPE] = {
        **d["submitted_job"],
        "status": "COMPLETED",
        "monitor_attempts": 2,
    }

    d["handoff_result"]["status"] = "REUSED"

    d["handoff_result"]["databricks_ledger_status"] = "COMPLETED"

    d["handoff_result"]["completed_job_evidence"] = d["completed_evidence"]


def test_submission_stage_reuses_completed_job(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    prepare_completed_submission_fixture(d)

    result = run_test_submission(d)

    assert result["status"] == "REUSED"
    assert result["run_id"] == 123456789
    assert result["submission_performed"] is False
    assert result["new_submission_requests"] == 0
    assert result["monitoring_required"] is False
    assert result["submission"] is None
    assert result["ledger_evidence_verified"] is True
    assert result["databricks_ledger_status"] == "COMPLETED"

    d["prepare"].assert_called_once()
    d["verify"].assert_called_once()

    d["transport_authorize"].assert_not_called()
    d["submission_transport"].assert_not_called()


def test_submission_stage_reuse_reconstructs_evidence(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    prepare_completed_submission_fixture(d)

    d["prepare"].return_value = {
        **d["handoff"],
        "report_sha256": "f" * 64,
    }

    with pytest.raises(
        RuntimeError,
        match="Completed handoff evidence changed",
    ):
        run_test_submission(d)

    d["verify"].assert_not_called()
    d["submission_transport"].assert_not_called()


def test_submission_stage_reuse_verification_failure(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    prepare_completed_submission_fixture(d)

    d["verify"].side_effect = RuntimeError("Synthetic completed evidence failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic completed evidence failure",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_not_called()


# ============================================================
# SUBMISSION RESPONSE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "FAILED"),
        ("job_id", True),
        ("job_id", 999),
        ("run_id", True),
        ("run_id", 0),
        ("run_id", -1),
        ("run_id", "123456789"),
        ("date_scope", OTHER_SCOPE),
        ("plan_sha256", "f" * 64),
        ("request_sha256", "f" * 64),
        ("automatic_retry_enabled", True),
    ],
)
def test_submission_stage_rejects_invalid_response(
    submission_stage_dependencies,
    field,
    value,
):
    from dataclasses import replace

    d = submission_stage_dependencies

    d["submission_transport"].return_value = replace(
        d["submission"],
        **{field: value},
    )

    with pytest.raises(RuntimeError):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


@pytest.mark.parametrize(
    "value",
    [None, {}, [], "SUBMITTED", True],
)
def test_submission_stage_rejects_invalid_response_type(
    submission_stage_dependencies,
    value,
):
    d = submission_stage_dependencies

    d["submission_transport"].return_value = value

    with pytest.raises(
        RuntimeError,
        match="Invalid Databricks submission result",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


# ============================================================
# RETAINED LEDGER OWNERSHIP
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("scope", OTHER_SCOPE),
        ("owner", None),
    ],
)
def test_submission_stage_rejects_invalid_ownership(
    submission_stage_dependencies,
    field,
    value,
):
    d = submission_stage_dependencies

    setattr(d["owned_ledger"], field, value)

    with pytest.raises(RuntimeError):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


# ============================================================
# PERSISTENT SUBMISSION EVIDENCE
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "UNCERTAIN"),
        ("run_id", 999),
        ("run_id", True),
        ("plan_sha256", "f" * 64),
        ("request_sha256", "f" * 64),
        ("report_sha256", "f" * 64),
        ("submission_attempts", 0),
        ("submission_attempts", 2),
        ("submission_attempts", True),
        ("monitor_attempts", 1),
        ("monitor_attempts", False),
        ("monitor_pending", True),
        ("cancel_pending", True),
    ],
)
def test_submission_stage_rejects_invalid_persistent_evidence(
    submission_stage_dependencies,
    field,
    value,
):
    d = submission_stage_dependencies

    d["submitted_job"][field] = value

    with pytest.raises(RuntimeError):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        [],
        {},
        {"jobs": []},
        {"jobs": {}},
        {"jobs": {SCOPE: None}},
    ],
)
def test_submission_stage_rejects_invalid_snapshot(
    submission_stage_dependencies,
    snapshot,
):
    d = submission_stage_dependencies

    d["owned_ledger"].snapshot.return_value = snapshot

    with pytest.raises(RuntimeError):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


# ============================================================
# FAILURE PROPAGATION AND NO RETRIES
# ============================================================


def test_submission_stage_transport_failure_not_retried(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    d["submission_transport"].side_effect = RuntimeError("Synthetic submission failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic submission failure",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()
    d["owned_ledger"].snapshot.assert_not_called()


def test_submission_stage_ledger_failure_not_retried(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    d["owned_ledger"].snapshot.side_effect = RuntimeError("Synthetic ledger failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic ledger failure",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


def test_submission_stage_interruption_not_retried(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    d["submission_transport"].side_effect = KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run_test_submission(d)

    d["submission_transport"].assert_called_once()


def test_submission_stage_authorization_revoked(
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    d["transport_authorize"].side_effect = RuntimeError(
        "Synthetic authorization revoked"
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic authorization revoked",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_not_called()


# ============================================================
# REAL DEVELOPMENT INTERLOCK
# ============================================================


def test_submission_stage_development_interlock(
    monkeypatch,
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    monkeypatch.undo()

    monkeypatch.setattr(
        e.job_transport,
        "LIVE_TRANSPORT_READY",
        False,
    )

    monkeypatch.setenv(
        e.job_transport.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setenv(
        e.job_transport.h.AUTHORIZATION_ENV,
        "true",
    )

    monkeypatch.setattr(
        e.job_ledger,
        "validate_handoff",
        Mock(),
    )

    monkeypatch.setattr(
        e.job_ledger,
        "DatabricksJobLedger",
        d["ledger_factory"],
    )

    monkeypatch.setattr(
        e.job_transport,
        "submit_daily_job",
        d["submission_transport"],
    )

    monkeypatch.setattr(
        e.job_transport,
        "execute_cli",
        d["forbidden_cli"],
    )

    with pytest.raises(
        e.job_transport.JobTransportError,
        match="Live Databricks transport is not ready",
    ):
        run_test_submission(d)

    d["submission_transport"].assert_not_called()


# ============================================================
# GUARDED DATABRICKS MONITORING STAGE TESTS
# ============================================================


@pytest.fixture
def monitoring_stage_dependencies(
    monkeypatch,
    submission_stage_dependencies,
):
    d = submission_stage_dependencies

    submission_result = run_test_submission(d)

    terminal_job = {
        **d["submitted_job"],
        "status": "COMPLETED",
        "monitor_attempts": 3,
    }

    terminal_snapshot = {
        "jobs": {
            SCOPE: terminal_job,
        },
    }

    d["owned_ledger"].snapshot.return_value = terminal_snapshot

    monitoring = e.job_monitor.MonitoringResult(
        job_id=d["handoff"]["job_id"],
        run_id=123456789,
        date_scope=SCOPE,
        lifecycle_state="TERMINATED",
        result_state="SUCCESS",
        status="COMPLETED",
        monitor_attempts=3,
        elapsed_seconds=61.5,
    )

    validate_submission = Mock(return_value=d["submitted_job"])

    monitor = Mock(return_value=monitoring)

    monkeypatch.setattr(
        e.job_monitor,
        "validate_submission",
        validate_submission,
    )

    monkeypatch.setattr(
        e.job_monitor,
        "monitor_daily_job",
        monitor,
    )

    for name in (
        "authorization",
        "transport_authorize",
        "submission_transport",
        "prepare",
        "validate",
        "verify",
        "ledger_factory",
    ):
        d[name].reset_mock()

    d["owned_ledger"].snapshot.reset_mock()

    yield {
        **d,
        "submission_result": submission_result,
        "terminal_job": terminal_job,
        "terminal_snapshot": terminal_snapshot,
        "monitoring": monitoring,
        "validate_submission": validate_submission,
        "monitor": monitor,
    }

    d["submission_transport"].assert_not_called()
    d["forbidden_cli"].assert_not_called()


def run_test_monitoring(d, **overrides):

    arguments = {
        **d["approvals"],
        "authorize_databricks": True,
        **overrides,
    }

    return e.execute_databricks_monitoring_stage(
        d["submission_result"],
        **arguments,
    )


# ============================================================
# SUCCESSFUL MONITORING
# ============================================================


def test_monitoring_stage_success(
    monitoring_stage_dependencies,
):
    import json

    d = monitoring_stage_dependencies

    result = run_test_monitoring(d)

    assert result["stage"] == "databricks_monitoring"
    assert result["status"] == "COMPLETED"
    assert result["date_scope"] == SCOPE
    assert result["run_id"] == 123456789

    assert result["execution_successful"] is True
    assert result["manual_review_required"] is False

    assert result["monitoring_performed"] is True
    assert result["new_monitor_requests"] == 3
    assert result["new_submission_requests"] == 1
    assert result["monitoring_elapsed_seconds"] == 61.5

    assert result["lifecycle_state"] == "TERMINATED"
    assert result["result_state"] == "SUCCESS"

    assert result["ledger_evidence_verified"] is True
    assert result["databricks_ledger_status"] == "COMPLETED"

    for field in (
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "automatic_cancellation_enabled",
        "production_enabled",
    ):
        assert result[field] is False

    d["validate_submission"].assert_called_once_with(d["submission"])

    d["monitor"].assert_called_once_with(
        d["submission"],
        authorized=True,
    )

    d["owned_ledger"].snapshot.assert_called_once()

    # Final evidence must be JSON serializable.

    assert json.loads(json.dumps(result, allow_nan=False)) == result


# ============================================================
# FAILED TERMINAL EXECUTION
# ============================================================


@pytest.mark.parametrize(
    "lifecycle,result_state",
    [
        ("TERMINATED", "FAILED"),
        ("TERMINATED", "TIMEDOUT"),
        ("TERMINATED", "CANCELED"),
        ("SKIPPED", None),
        ("INTERNAL_ERROR", None),
    ],
)
def test_monitoring_stage_terminal_failure(
    monitoring_stage_dependencies,
    lifecycle,
    result_state,
):
    from dataclasses import replace

    d = monitoring_stage_dependencies

    d["monitor"].return_value = replace(
        d["monitoring"],
        status="FAILED",
        lifecycle_state=lifecycle,
        result_state=result_state,
    )

    d["terminal_job"]["status"] = "FAILED"

    result = run_test_monitoring(d)

    assert result["status"] == "FAILED"
    assert result["execution_successful"] is False
    assert result["manual_review_required"] is True
    assert result["databricks_ledger_status"] == "FAILED"

    assert result["ledger_evidence_verified"] is True
    assert result["monitoring_performed"] is True
    assert result["new_monitor_requests"] == 3

    d["monitor"].assert_called_once()


# ============================================================
# AUTHORIZATION PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "authorization",
    [False, None, 0, 1, "true", [], {}],
)
def test_monitoring_stage_requires_authorization(
    monitoring_stage_dependencies,
    authorization,
):
    d = monitoring_stage_dependencies

    with pytest.raises(
        RuntimeError,
        match="Databricks monitoring authorization required",
    ):
        run_test_monitoring(
            d,
            authorize_databricks=authorization,
        )

    d["authorization"].assert_not_called()
    d["validate_submission"].assert_not_called()
    d["monitor"].assert_not_called()


# ============================================================
# INDEPENDENT CHECKSUM APPROVALS
# ============================================================


@pytest.mark.parametrize(
    "field",
    [
        "expected_plan_sha256",
        "expected_request_sha256",
        "expected_report_sha256",
    ],
)
@pytest.mark.parametrize(
    "value",
    [None, "", "a" * 63, "A" * 64, "g" * 64, True],
)
def test_monitoring_stage_invalid_approval(
    monitoring_stage_dependencies,
    field,
    value,
):
    d = monitoring_stage_dependencies

    with pytest.raises(
        RuntimeError,
        match="Invalid SHA-256 checksum",
    ):
        run_test_monitoring(d, **{field: value})

    d["validate_submission"].assert_not_called()
    d["monitor"].assert_not_called()


@pytest.mark.parametrize(
    "field",
    [
        "expected_plan_sha256",
        "expected_request_sha256",
        "expected_report_sha256",
    ],
)
def test_monitoring_stage_approval_mismatch(
    monitoring_stage_dependencies,
    field,
):
    d = monitoring_stage_dependencies

    with pytest.raises(
        RuntimeError,
        match="Approved submission",
    ):
        run_test_monitoring(
            d,
            **{field: "f" * 64},
        )

    d["monitor"].assert_not_called()


# ============================================================
# UPSTREAM SUBMISSION EVIDENCE
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", True),
        ("schema_version", 999),
        ("stage", "databricks_handoff"),
        ("status", "FAILED"),
        ("status", None),
        ("ledger_evidence_verified", False),
        ("automatic_retry_enabled", True),
        ("automatic_resume_enabled", True),
        ("production_enabled", True),
        ("date_utc", "2026-12-14"),
        ("date_scope", OTHER_SCOPE),
        ("job_id", True),
        ("job_id", 999),
        ("run_id", True),
        ("run_id", 0),
        ("run_id", -1),
        ("run_id", "123456789"),
        ("auth_profile", "invalid-profile"),
        ("live_run_manifest", ""),
        ("live_run_manifest", None),
        ("verified_object_count", 0),
        ("verified_object_count", True),
        ("total_measurements", 0),
        ("total_measurements", True),
        ("submission_performed", False),
        ("new_submission_requests", 0),
        ("new_submission_requests", 2),
        ("new_submission_requests", True),
        ("monitoring_required", False),
        ("databricks_ledger_status", "UNCERTAIN"),
        ("completed_job_evidence", {}),
        ("submission", None),
        ("submission", {}),
    ],
)
def test_monitoring_stage_invalid_upstream_evidence(
    monitoring_stage_dependencies,
    field,
    value,
):
    d = monitoring_stage_dependencies

    d["submission_result"][field] = value

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["validate_submission"].assert_not_called()
    d["monitor"].assert_not_called()


# ============================================================
# RETAINED SUBMISSION VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "FAILED"),
        ("job_id", True),
        ("job_id", 999),
        ("run_id", True),
        ("run_id", 999),
        ("date_scope", OTHER_SCOPE),
        ("plan_sha256", "f" * 64),
        ("request_sha256", "f" * 64),
        ("automatic_retry_enabled", True),
    ],
)
def test_monitoring_stage_invalid_retained_submission(
    monitoring_stage_dependencies,
    field,
    value,
):
    from dataclasses import replace

    d = monitoring_stage_dependencies

    d["submission_result"]["submission"] = replace(
        d["submission"],
        **{field: value},
    )

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["monitor"].assert_not_called()


# ============================================================
# PERSISTENT PRE-MONITORING EVIDENCE
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("report_sha256", "f" * 64),
        ("scope", OTHER_SCOPE),
        ("submission_attempts", 0),
        ("submission_attempts", 2),
        ("submission_attempts", True),
    ],
)
def test_monitoring_stage_invalid_persistent_submission(
    monitoring_stage_dependencies,
    field,
    value,
):
    d = monitoring_stage_dependencies

    d["submitted_job"][field] = value

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["monitor"].assert_not_called()


def test_monitoring_stage_ownership_validation_failure(
    monitoring_stage_dependencies,
):
    d = monitoring_stage_dependencies

    d["validate_submission"].side_effect = e.job_monitor.JobMonitorError(
        "Synthetic ownership failure"
    )

    with pytest.raises(
        e.job_monitor.JobMonitorError,
        match="Synthetic ownership failure",
    ):
        run_test_monitoring(d)

    d["monitor"].assert_not_called()


# ============================================================
# MONITORING RESPONSE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("job_id", True),
        ("job_id", 999),
        ("run_id", True),
        ("run_id", 999),
        ("date_scope", OTHER_SCOPE),
        ("automatic_retry_enabled", True),
        ("automatic_resume_enabled", True),
        ("status", "UNCERTAIN"),
        ("status", "RUNNING"),
        ("lifecycle_state", "RUNNING"),
        ("lifecycle_state", None),
        ("lifecycle_state", "SKIPPED"),
        ("result_state", "FAILED"),
        ("result_state", None),
        ("monitor_attempts", 0),
        ("monitor_attempts", -1),
        ("monitor_attempts", 91),
        ("monitor_attempts", True),
        ("elapsed_seconds", -1),
        ("elapsed_seconds", True),
        ("elapsed_seconds", float("nan")),
        ("elapsed_seconds", float("inf")),
        ("elapsed_seconds", "60"),
    ],
)
def test_monitoring_stage_invalid_response(
    monitoring_stage_dependencies,
    field,
    value,
):
    from dataclasses import replace

    d = monitoring_stage_dependencies

    d["monitor"].return_value = replace(
        d["monitoring"],
        **{field: value},
    )

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


@pytest.mark.parametrize(
    "value",
    [None, {}, [], True, "COMPLETED"],
)
def test_monitoring_stage_invalid_response_type(
    monitoring_stage_dependencies,
    value,
):
    d = monitoring_stage_dependencies

    d["monitor"].return_value = value

    with pytest.raises(
        RuntimeError,
        match="Invalid Databricks monitoring result",
    ):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


# ============================================================
# PERSISTENT TERMINAL EVIDENCE
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("scope", OTHER_SCOPE),
        ("owner", "unexpected-owner"),
        ("status", "UNCERTAIN"),
        ("run_id", True),
        ("run_id", 999),
        ("plan_sha256", "f" * 64),
        ("request_sha256", "f" * 64),
        ("report_sha256", "f" * 64),
        ("submission_attempts", 0),
        ("submission_attempts", 2),
        ("submission_attempts", True),
        ("monitor_attempts", 0),
        ("monitor_attempts", 4),
        ("monitor_attempts", True),
        ("cancel_attempts", 1),
        ("cancel_attempts", False),
        ("monitor_pending", True),
        ("cancel_pending", True),
        ("manual_reconciliation", {}),
    ],
)
def test_monitoring_stage_invalid_terminal_evidence(
    monitoring_stage_dependencies,
    field,
    value,
):
    d = monitoring_stage_dependencies

    d["terminal_job"][field] = value

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


@pytest.mark.parametrize(
    "snapshot",
    [
        None,
        [],
        {},
        {"jobs": []},
        {"jobs": {}},
        {"jobs": {SCOPE: None}},
    ],
)
def test_monitoring_stage_invalid_terminal_snapshot(
    monitoring_stage_dependencies,
    snapshot,
):
    d = monitoring_stage_dependencies

    d["owned_ledger"].snapshot.return_value = snapshot

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


# ============================================================
# COMPLETED EXECUTION REUSE
# ============================================================


def prepare_completed_monitoring_fixture(d):

    d["snapshot"]["jobs"][SCOPE] = {
        **d["terminal_job"],
    }

    d["submission_result"].update(
        {
            "status": "REUSED",
            "databricks_ledger_status": "COMPLETED",
            "submission_performed": False,
            "new_submission_requests": 0,
            "monitoring_required": False,
            "submission": None,
            "completed_job_evidence": (d["completed_evidence"]),
        }
    )


def test_monitoring_stage_reuses_completed_execution(
    monitoring_stage_dependencies,
):
    import json

    d = monitoring_stage_dependencies

    prepare_completed_monitoring_fixture(d)

    result = run_test_monitoring(d)

    assert result["status"] == "REUSED"
    assert result["execution_successful"] is True
    assert result["manual_review_required"] is False

    assert result["monitoring_performed"] is False
    assert result["new_monitor_requests"] == 0
    assert result["new_submission_requests"] == 0

    assert result["monitoring_elapsed_seconds"] == 0.0
    assert result["lifecycle_state"] is None
    assert result["result_state"] is None

    assert result["databricks_ledger_status"] == "COMPLETED"

    d["prepare"].assert_called_once()
    d["verify"].assert_called_once()

    d["transport_authorize"].assert_not_called()
    d["validate_submission"].assert_not_called()
    d["monitor"].assert_not_called()

    assert json.loads(json.dumps(result, allow_nan=False)) == result


@pytest.mark.parametrize(
    "field,value",
    [
        ("submission_performed", True),
        ("new_submission_requests", 1),
        ("new_submission_requests", False),
        ("monitoring_required", True),
        ("submission", {}),
        ("databricks_ledger_status", "FAILED"),
        ("completed_job_evidence", None),
    ],
)
def test_monitoring_stage_invalid_reuse_evidence(
    monitoring_stage_dependencies,
    field,
    value,
):
    d = monitoring_stage_dependencies

    prepare_completed_monitoring_fixture(d)

    d["submission_result"][field] = value

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["monitor"].assert_not_called()


@pytest.mark.parametrize(
    "field,value",
    [
        ("plan_sha256", "f" * 64),
        ("request_sha256", "f" * 64),
        ("report_sha256", "f" * 64),
        ("date_scope", OTHER_SCOPE),
        ("verified_object_count", 9),
        ("total_measurements", 959),
    ],
)
def test_monitoring_stage_changed_reconstructed_handoff(
    monitoring_stage_dependencies,
    field,
    value,
):
    d = monitoring_stage_dependencies

    prepare_completed_monitoring_fixture(d)

    d["prepare"].return_value = {
        **d["handoff"],
        field: value,
    }

    with pytest.raises(RuntimeError):
        run_test_monitoring(d)

    d["verify"].assert_not_called()
    d["monitor"].assert_not_called()


def test_monitoring_stage_changed_completed_evidence(
    monitoring_stage_dependencies,
):
    d = monitoring_stage_dependencies

    prepare_completed_monitoring_fixture(d)

    d["verify"].return_value = {
        **d["completed_evidence"],
        "run_id": 999,
    }

    with pytest.raises(
        RuntimeError,
        match="Completed execution run ID mismatch",
    ):
        run_test_monitoring(d)

    d["monitor"].assert_not_called()


# ============================================================
# FAILURE PROPAGATION AND NO AUTOMATIC RETRY
# ============================================================


def test_monitoring_stage_uncertain_outcome_not_retried(
    monitoring_stage_dependencies,
):
    d = monitoring_stage_dependencies

    d["monitor"].side_effect = e.job_monitor.JobMonitorError(
        "Synthetic uncertain monitoring outcome"
    )

    with pytest.raises(
        e.job_monitor.JobMonitorError,
        match="Synthetic uncertain monitoring outcome",
    ):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


def test_monitoring_stage_interruption_not_retried(
    monitoring_stage_dependencies,
):
    d = monitoring_stage_dependencies

    d["monitor"].side_effect = KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


def test_monitoring_stage_terminal_ledger_failure(
    monitoring_stage_dependencies,
):
    d = monitoring_stage_dependencies

    d["owned_ledger"].snapshot.side_effect = RuntimeError("Synthetic ledger failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic ledger failure",
    ):
        run_test_monitoring(d)

    d["monitor"].assert_called_once()


def test_monitoring_stage_authorization_revoked(
    monitoring_stage_dependencies,
):
    d = monitoring_stage_dependencies

    d["transport_authorize"].side_effect = RuntimeError(
        "Synthetic authorization revoked"
    )

    with pytest.raises(
        RuntimeError,
        match="Synthetic authorization revoked",
    ):
        run_test_monitoring(d)

    d["validate_submission"].assert_not_called()
    d["monitor"].assert_not_called()
