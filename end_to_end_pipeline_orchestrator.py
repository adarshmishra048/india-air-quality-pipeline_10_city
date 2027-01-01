"""Safety foundation for end-to-end daily air quality orchestration."""

from __future__ import annotations

import json
import math
import os
import uuid

from datetime import datetime, timezone
from pathlib import Path

from daily_pipeline_orchestrator import (
    resolve_extraction_date,
    validate_coverage_threshold,
)

from supabase_integration import daily_transport
from supabase_integration.daily_ingestion_ledger import (
    DailyIngestionLedger,
)

from databricks_integration import job_transport
from databricks_integration import job_ledger

from databricks_integration import job_monitor
from notifications.pipeline_control import require_pipeline_unpaused

# ============================================================
# CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parent

END_TO_END_RUN_DIR = PROJECT_ROOT / "data/metadata/end_to_end_pipeline_runs"

END_TO_END_LOCK_PATH = PROJECT_ROOT / "data/metadata/locks/end_to_end_pipeline.lock"

SCHEMA_VERSION = 1

PARAMETER = "pm25"

DEFAULT_MIN_COVERAGE = 75.0

EXECUTION_MODES = frozenset(
    {
        "dry_run",
        "extraction_only",
        "extraction_and_ingestion",
        "end_to_end",
    }
)

SUPABASE_BLOCKING_STATES = frozenset(
    {
        "IN_PROGRESS",
        "FAILED",
    }
)

SUPABASE_KNOWN_STATES = frozenset(
    {
        "AVAILABLE",
        "IN_PROGRESS",
        "FAILED",
        "COMPLETED",
    }
)

DATABRICKS_KNOWN_STATES = (
    job_ledger.BLOCKING_STATES | job_ledger.TERMINAL_STATES | frozenset({"AVAILABLE"})
)


# ============================================================
# CUSTOM EXCEPTION
# ============================================================


class EndToEndPipelineError(RuntimeError):
    """Raised when orchestration safety validation fails."""


# ============================================================
# GENERAL UTILITIES
# ============================================================


def require(condition, message):
    if not condition:
        raise EndToEndPipelineError(message)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def validate_execution_mode(mode):
    require(
        isinstance(mode, str) and mode in EXECUTION_MODES,
        "Invalid end-to-end execution mode.",
    )

    return mode


def build_date_scope(extraction_date):
    day = resolve_extraction_date(extraction_date)

    return f"{PARAMETER}:{day}"


# ============================================================
# AUTHORIZATION VALIDATION
# ============================================================


def validate_authorizations(
    mode,
    *,
    authorize_openaq=False,
    authorize_supabase=False,
    authorize_databricks=False,
):
    """Validate provider authorization before any cloud operation."""

    mode = validate_execution_mode(mode)

    for value in (
        authorize_openaq,
        authorize_supabase,
        authorize_databricks,
    ):
        require(
            type(value) is bool,
            "Authorization flags must be boolean.",
        )

    if mode == "dry_run":
        require(
            not any(
                (
                    authorize_openaq,
                    authorize_supabase,
                    authorize_databricks,
                )
            ),
            "Dry run must not authorize cloud operations.",
        )

        return

    require(
        authorize_openaq is True,
        "Explicit OpenAQ authorization required.",
    )

    if mode == "extraction_only":
        require(
            not authorize_supabase and not authorize_databricks,
            "Unexpected downstream authorization.",
        )

        return

    require(
        authorize_supabase is True,
        "Explicit Supabase authorization required.",
    )

    if mode == "extraction_and_ingestion":
        require(
            not authorize_databricks,
            "Unexpected Databricks authorization.",
        )

        daily_transport.authorize(authorize_supabase)

        return

    require(
        authorize_databricks is True,
        "Explicit Databricks authorization required.",
    )

    # Validate downstream readiness before extraction.
    daily_transport.authorize(authorize_supabase)

    # Preserves the existing development interlock.
    job_transport.authorize(authorize_databricks)


# ============================================================
# SUPABASE LEDGER INSPECTION
# ============================================================


def inspect_supabase_state(snapshot, date_scope):
    """Inspect ingestion state without modifying the ledger."""

    require(
        isinstance(snapshot, dict),
        "Invalid Supabase ledger snapshot.",
    )

    batches = snapshot.get("batches")

    require(
        isinstance(batches, dict),
        "Invalid Supabase batch collection.",
    )

    for scope, batch in batches.items():
        require(
            isinstance(batch, dict),
            "Invalid Supabase batch record.",
        )

        status = batch.get("status")

        require(
            isinstance(status, str) and status in SUPABASE_KNOWN_STATES,
            "Unknown Supabase batch state.",
        )

        require(
            status not in SUPABASE_BLOCKING_STATES,
            f"Unresolved Supabase execution: {scope}",
        )

    current = batches.get(date_scope)

    if current is None:
        return "NOT_REGISTERED"

    return current["status"]


# ============================================================
# DATABRICKS LEDGER INSPECTION
# ============================================================


def inspect_databricks_state(snapshot, date_scope):
    """Inspect Databricks execution state without modifying it."""

    require(
        isinstance(snapshot, dict),
        "Invalid Databricks ledger snapshot.",
    )

    jobs = snapshot.get("jobs")

    require(
        isinstance(jobs, dict),
        "Invalid Databricks job collection.",
    )

    for scope, job in jobs.items():
        require(
            isinstance(job, dict),
            "Invalid Databricks job record.",
        )

        status = job.get("status")

        require(
            isinstance(status, str) and status in DATABRICKS_KNOWN_STATES,
            "Unknown Databricks job state.",
        )

        require(
            status not in job_ledger.BLOCKING_STATES,
            f"Unresolved Databricks execution: {scope}",
        )

    current = jobs.get(date_scope)

    if current is None:
        return "NOT_REGISTERED"

    return current["status"]


# ============================================================
# READ-ONLY DOWNSTREAM INSPECTION
# ============================================================


def inspect_downstream_ledgers(extraction_date):
    """Inspect both existing ledgers without initializing them."""

    date_scope = build_date_scope(extraction_date)

    supabase_snapshot = DailyIngestionLedger().snapshot()

    databricks_snapshot = job_ledger.DatabricksJobLedger().snapshot()

    supabase_status = inspect_supabase_state(
        supabase_snapshot,
        date_scope,
    )

    databricks_status = inspect_databricks_state(
        databricks_snapshot,
        date_scope,
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "date_scope": date_scope,
        "supabase_status": supabase_status,
        "databricks_status": databricks_status,
        "cloud_requests_made": 0,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# READ-ONLY EXECUTION PLANNING
# ============================================================


def prepare_execution_plan(
    registry_dir,
    extraction_date=None,
    min_coverage=DEFAULT_MIN_COVERAGE,
):
    """Prepare an offline candidate execution plan."""

    from daily_pipeline_orchestrator import run_daily_pipeline

    from supabase_integration.daily_ingestion import (
        prepare_daily_batch,
        plan_sha256,
    )

    validate_authorizations("dry_run")

    extraction_date = resolve_extraction_date(extraction_date)

    min_coverage = validate_coverage_threshold(min_coverage)

    registry_dir = Path(registry_dir).resolve()

    require(
        registry_dir.is_dir(),
        "Registry directory does not exist.",
    )

    date_scope = build_date_scope(extraction_date)

    # Inspect downstream execution history first.
    downstream = inspect_downstream_ledgers(extraction_date)

    # Reuse the existing read-only extraction validation.
    extraction = run_daily_pipeline(
        registry_dir=registry_dir,
        extraction_date=extraction_date,
        min_coverage=min_coverage,
        execute=False,
        authorize_openaq=False,
    )

    require(
        isinstance(extraction, dict),
        "Invalid extraction planning result.",
    )

    require(
        extraction.get("date_utc") == extraction_date,
        "Extraction planning date mismatch.",
    )

    require(
        type(extraction.get("api_requests_made")) is int
        and extraction["api_requests_made"] == 0,
        "Unexpected API request accounting.",
    )

    extraction_status = extraction.get("status")

    require(
        extraction_status in ("dry_run", "skipped"),
        "Unexpected extraction planning status.",
    )

    supabase_status = downstream["supabase_status"]
    databricks_status = downstream["databricks_status"]

    live_manifest = None
    ingestion_checksum = None
    ingestion_summary = None

    if extraction_status == "skipped":

        live_manifest = extraction.get("live_run_manifest")

        require(
            isinstance(live_manifest, str) and bool(live_manifest),
            "Existing extraction manifest missing.",
        )

        plan, objects = prepare_daily_batch(live_manifest)

        require(
            plan["date_scope"] == date_scope,
            "Ingestion plan date scope mismatch.",
        )

        ingestion_checksum = plan_sha256(plan)

        ingestion_summary = {
            "date_scope": plan["date_scope"],
            "object_count": len(objects),
            "total_measurements": (plan["total_measurements"]),
            "total_compressed_bytes": (plan["total_compressed_bytes"]),
            "max_cloud_requests": (plan["max_cloud_requests"]),
            "plan_sha256": ingestion_checksum,
        }

        extraction_action = "REUSE_VALIDATED_EXTRACTION"

    else:

        require(
            supabase_status == "NOT_REGISTERED"
            and databricks_status == "NOT_REGISTERED",
            "Downstream state exists without validated extraction.",
        )

        extraction_action = "EXTRACTION_REQUIRED"

    # Determine candidate ingestion action.
    if supabase_status == "NOT_REGISTERED":

        ingestion_action = (
            "INGESTION_REQUIRED"
            if ingestion_checksum is not None
            else "WAITING_FOR_EXTRACTION"
        )

    elif supabase_status == "AVAILABLE":

        ingestion_action = "MANUAL_RECOVERY_REQUIRED"

    elif supabase_status == "COMPLETED":

        ingestion_action = "VERIFY_COMPLETED_INGESTION"

    else:

        raise EndToEndPipelineError("Unexpected Supabase planning state.")

    # Determine candidate Databricks action.
    if databricks_status == "NOT_REGISTERED":

        databricks_action = (
            "HANDOFF_VALIDATION_REQUIRED"
            if supabase_status == "COMPLETED"
            else "WAITING_FOR_INGESTION"
        )

    elif databricks_status == "COMPLETED":

        require(
            supabase_status == "COMPLETED",
            "Completed Databricks job lacks completed ingestion.",
        )

        databricks_action = "VERIFY_COMPLETED_JOB"

    else:

        databricks_action = "MANUAL_REVIEW_REQUIRED"

    return {
        "schema_version": SCHEMA_VERSION,
        "plan_type": "end_to_end_candidate",
        "execution_mode": "dry_run",
        "status": "planned",
        "planned_at_utc": utc_now(),
        "date_utc": extraction_date,
        "date_scope": date_scope,
        "registry_dir": str(registry_dir),
        "minimum_coverage_percentage": min_coverage,
        "extraction_status": extraction_status,
        "extraction_action": extraction_action,
        "live_run_manifest": live_manifest,
        "supabase_status": supabase_status,
        "ingestion_action": ingestion_action,
        "ingestion_plan_sha256": ingestion_checksum,
        "ingestion_summary": ingestion_summary,
        "databricks_status": databricks_status,
        "databricks_action": databricks_action,
        "databricks_transport_ready": (job_transport.LIVE_TRANSPORT_READY is True),
        "cloud_requests_made": 0,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# COMPLETED EXECUTION EVIDENCE VALIDATION
# ============================================================


def validate_sha256(value):
    """Validate a canonical lowercase SHA-256 checksum."""

    require(
        isinstance(value, str)
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value),
        "Invalid SHA-256 checksum.",
    )

    return value


def verify_completed_ingestion(plan, snapshot):
    """Verify completed ingestion against a reconstructed plan."""

    from supabase_integration.daily_ingestion import (
        plan_sha256,
    )

    from supabase_integration.daily_ingestion_ledger import (
        validate_plan,
    )

    plan = validate_plan(plan)

    scope = plan["date_scope"]

    checksum = validate_sha256(plan_sha256(plan))

    status = inspect_supabase_state(
        snapshot,
        scope,
    )

    require(
        status == "COMPLETED",
        "Supabase ingestion is not completed.",
    )

    batch = snapshot["batches"][scope]

    require(
        batch.get("plan_sha256") == checksum,
        "Completed ingestion plan checksum mismatch.",
    )

    expected_states = {obj["key"]: "VERIFIED" for obj in plan["objects"]}

    require(
        bool(expected_states),
        "Ingestion plan contains no objects.",
    )

    require(
        batch.get("object_states") == expected_states,
        "Completed ingestion object evidence mismatch.",
    )

    return {
        "date_scope": scope,
        "status": "COMPLETED",
        "plan_sha256": checksum,
        "verified_object_count": len(expected_states),
        "ledger_evidence_verified": True,
        "execution_report_verified": False,
        "cloud_requests_made": 0,
    }


def verify_completed_databricks_job(handoff, snapshot):
    """Verify completed job against a validated offline handoff."""

    job_ledger.validate_handoff(handoff)

    scope = handoff["date_scope"]

    status = inspect_databricks_state(
        snapshot,
        scope,
    )

    require(
        status == "COMPLETED",
        "Databricks job is not completed.",
    )

    job = snapshot["jobs"][scope]

    require(
        job.get("scope") == scope,
        "Completed job date scope mismatch.",
    )

    for field in (
        "plan_sha256",
        "request_sha256",
        "report_sha256",
    ):
        expected = validate_sha256(handoff[field])

        require(
            job.get(field) == expected,
            f"Completed job {field} mismatch.",
        )

    run_id = job.get("run_id")

    job_ledger.validate_run_id(run_id)

    require(
        type(job.get("submission_attempts")) is int and job["submission_attempts"] == 1,
        "Invalid completed job submission count.",
    )

    require(
        type(job.get("monitor_attempts")) is int
        and 1 <= job["monitor_attempts"] <= job_ledger.MAX_MONITOR_REQUESTS_PER_RUN,
        "Invalid completed job monitoring count.",
    )

    require(
        job.get("monitor_pending") is False and job.get("cancel_pending") is False,
        "Completed job contains unresolved operations.",
    )

    require(
        "manual_reconciliation" not in job,
        "Manually reconciled execution requires review.",
    )

    return {
        "date_scope": scope,
        "status": "COMPLETED",
        "job_id": handoff["job_id"],
        "run_id": run_id,
        "plan_sha256": handoff["plan_sha256"],
        "request_sha256": handoff["request_sha256"],
        "report_sha256": handoff["report_sha256"],
        "ledger_evidence_verified": True,
        "cloud_requests_made": 0,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ============================================================
# EXTRACTION STAGE INTEGRATION
# ============================================================


def execute_extraction_stage(
    registry_dir,
    extraction_date=None,
    min_coverage=DEFAULT_MIN_COVERAGE,
    *,
    mode="extraction_only",
    authorize_openaq=False,
    authorize_supabase=False,
    authorize_databricks=False,
):
    """Coordinate the existing guarded daily extraction pipeline.

    This function must be called under the end-to-end execution
    lock when used by the complete orchestrator.

    No automatic retries or downstream execution are performed.
    """

    from daily_pipeline_orchestrator import run_daily_pipeline

    mode = validate_execution_mode(mode)

    require(
        mode != "dry_run",
        "Extraction execution cannot use dry-run mode.",
    )

    validate_authorizations(
        mode,
        authorize_openaq=authorize_openaq,
        authorize_supabase=authorize_supabase,
        authorize_databricks=authorize_databricks,
    )

    # Persistent pipeline pause protection.
    require_pipeline_unpaused()

    extraction_date = resolve_extraction_date(extraction_date)

    min_coverage = validate_coverage_threshold(min_coverage)

    registry_dir = Path(registry_dir).resolve()

    require(
        registry_dir.is_dir(),
        "Registry directory does not exist.",
    )

    date_scope = build_date_scope(extraction_date)

    # --------------------------------------------------------
    # CHECK DOWNSTREAM EXECUTION HISTORY
    # --------------------------------------------------------

    downstream = None

    if mode != "extraction_only":

        downstream = inspect_downstream_ledgers(extraction_date)

        require(
            downstream["date_scope"] == date_scope,
            "Downstream date scope mismatch.",
        )

        require(
            downstream["supabase_status"] in {"NOT_REGISTERED", "COMPLETED"},
            "Supabase execution requires manual review.",
        )

        require(
            downstream["databricks_status"] in {"NOT_REGISTERED", "COMPLETED"},
            "Databricks execution requires manual review.",
        )

        require(
            downstream["databricks_status"] != "COMPLETED"
            or downstream["supabase_status"] == "COMPLETED",
            "Inconsistent downstream execution history.",
        )

    # --------------------------------------------------------
    # READ-ONLY EXTRACTION PREFLIGHT
    # --------------------------------------------------------

    preflight = run_daily_pipeline(
        registry_dir=registry_dir,
        extraction_date=extraction_date,
        min_coverage=min_coverage,
        execute=False,
        authorize_openaq=False,
    )

    require(
        isinstance(preflight, dict),
        "Invalid extraction preflight result.",
    )

    require(
        preflight.get("date_utc") == extraction_date,
        "Extraction preflight date mismatch.",
    )

    require(
        type(preflight.get("api_requests_made")) is int
        and preflight["api_requests_made"] == 0,
        "Invalid extraction preflight request accounting.",
    )

    preflight_status = preflight.get("status")

    require(
        preflight_status in {"dry_run", "skipped"},
        "Unexpected extraction preflight status.",
    )

    if preflight_status == "dry_run" and downstream is not None:

        require(
            downstream["supabase_status"] == "NOT_REGISTERED"
            and downstream["databricks_status"] == "NOT_REGISTERED",
            "Downstream state exists without validated extraction.",
        )

    # --------------------------------------------------------
    # RECHECK AUTHORIZATION BEFORE EXECUTION
    # --------------------------------------------------------

    validate_authorizations(
        mode,
        authorize_openaq=authorize_openaq,
        authorize_supabase=authorize_supabase,
        authorize_databricks=authorize_databricks,
    )

    # --------------------------------------------------------
    # GUARDED DAILY EXTRACTION
    # --------------------------------------------------------

    result = run_daily_pipeline(
        registry_dir=registry_dir,
        extraction_date=extraction_date,
        min_coverage=min_coverage,
        execute=True,
        authorize_openaq=authorize_openaq,
    )

    require(
        isinstance(result, dict),
        "Invalid extraction execution result.",
    )

    require(
        result.get("date_utc") == extraction_date,
        "Extraction execution date mismatch.",
    )

    status = result.get("status")

    require(
        status in {"success", "skipped"},
        "Extraction did not complete successfully.",
    )

    api_requests = result.get("api_requests_made")

    require(
        type(api_requests) is int and api_requests >= 0,
        "Invalid extraction request accounting.",
    )

    if status == "skipped":

        require(
            api_requests == 0,
            "Skipped extraction consumed API requests.",
        )

        require(
            result.get("reason") == "already_processed",
            "Unexpected extraction skip reason.",
        )

    live_manifest = result.get("live_run_manifest")

    require(
        isinstance(live_manifest, str) and bool(live_manifest.strip()),
        "Validated live run manifest missing.",
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "stage": "extraction",
        "status": ("REUSED" if status == "skipped" else "COMPLETED"),
        "date_utc": extraction_date,
        "date_scope": date_scope,
        "live_run_manifest": live_manifest,
        "daily_run_manifest": result.get("daily_run_manifest"),
        "openaq_api_requests_made": api_requests,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# PERSISTENT SUPABASE INGESTION EVIDENCE
# ============================================================


def verify_persistent_ingestion(
    plan,
    snapshot,
    *,
    project_root=PROJECT_ROOT,
):
    """Verify persistent ledger and original execution report.

    No cloud operations are performed.
    """

    from databricks_integration import daily_handoff

    evidence = verify_completed_ingestion(
        plan,
        snapshot,
    )

    checksum = evidence["plan_sha256"]

    current_batch = daily_handoff.validate_ledger_snapshot(
        snapshot,
        plan,
        checksum,
    )

    report, report_checksum, report_path = daily_handoff.load_execution_report(
        Path(project_root),
        plan,
    )

    report_checksum = validate_sha256(report_checksum)

    daily_handoff.validate_execution_report(
        report,
        plan,
        checksum,
        current_batch,
    )

    return {
        **evidence,
        "execution_report_verified": True,
        "report_sha256": report_checksum,
        "report_path": str(report_path),
        "extraction_run_id": plan["extraction_run_id"],
        "live_run_id": plan["live_run_id"],
        "databricks_ingestion_eligible": True,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# SUPABASE INGESTION STAGE INTEGRATION
# ============================================================


def execute_ingestion_stage(
    extraction_result,
    *,
    expected_plan_sha256,
    authorize_supabase=False,
):
    """Coordinate guarded Supabase ingestion or verified reuse.

    The complete orchestrator must hold its execution lock.

    No automatic recovery, retry, overwrite, deletion,
    or Databricks submission is performed.
    """

    from supabase_integration.daily_ingestion import (
        prepare_daily_batch,
        plan_sha256,
    )

    from supabase_integration.daily_ingestion_ledger import (
        validate_plan,
    )

    # --------------------------------------------------------
    # AUTHORIZATION AND APPROVED PLAN CHECKSUM
    # --------------------------------------------------------

    require(
        authorize_supabase is True,
        "Supabase ingestion authorization required.",
    )

    # Persistent pipeline pause protection.
    require_pipeline_unpaused()

    daily_transport.authorize(authorize_supabase)

    expected_checksum = validate_sha256(expected_plan_sha256)

    # --------------------------------------------------------
    # VALIDATE EXTRACTION RESULT
    # --------------------------------------------------------

    require(
        isinstance(extraction_result, dict),
        "Invalid extraction stage result.",
    )

    require(
        extraction_result.get("stage") == "extraction",
        "Unexpected upstream stage.",
    )

    require(
        extraction_result.get("status") in {"COMPLETED", "REUSED"},
        "Extraction stage is not completed.",
    )

    extraction_date = resolve_extraction_date(extraction_result.get("date_utc"))

    scope = build_date_scope(extraction_date)

    require(
        extraction_result.get("date_utc") == extraction_date,
        "Invalid extraction result date.",
    )

    require(
        extraction_result.get("date_scope") == scope,
        "Extraction result date scope mismatch.",
    )

    require(
        extraction_result.get("production_enabled") is False,
        "Unexpected production authorization.",
    )

    live_manifest = extraction_result.get("live_run_manifest")

    require(
        isinstance(live_manifest, str) and bool(live_manifest.strip()),
        "Validated extraction manifest missing.",
    )

    # --------------------------------------------------------
    # RECONSTRUCT IMMUTABLE INGESTION PLAN
    # --------------------------------------------------------

    plan, objects = prepare_daily_batch(live_manifest)

    plan = validate_plan(plan)

    require(
        plan["date_scope"] == scope,
        "Ingestion plan date scope mismatch.",
    )

    require(
        plan["measurement_date_utc"] == extraction_date,
        "Ingestion measurement date mismatch.",
    )

    checksum = validate_sha256(plan_sha256(plan))

    require(
        checksum == expected_checksum,
        "Approved ingestion plan checksum mismatch.",
    )

    require(
        len(objects) == len(plan["objects"]) and len(objects) > 0,
        "Ingestion object count mismatch.",
    )

    # --------------------------------------------------------
    # INSPECT PERSISTENT EXECUTION HISTORY
    # --------------------------------------------------------

    ledger = DailyIngestionLedger()

    before = ledger.snapshot()

    status = inspect_supabase_state(
        before,
        scope,
    )

    # --------------------------------------------------------
    # REUSE PREVIOUSLY COMPLETED INGESTION
    # --------------------------------------------------------

    if status == "COMPLETED":

        evidence = verify_persistent_ingestion(
            plan,
            before,
        )

        daily_transport.authorize(authorize_supabase)

        return {
            **evidence,
            "schema_version": SCHEMA_VERSION,
            "stage": "supabase_ingestion",
            "status": "REUSED",
            "date_utc": extraction_date,
            "live_run_manifest": live_manifest,
            "total_measurements": plan["total_measurements"],
            "new_cloud_requests_made": 0,
        }

    # --------------------------------------------------------
    # BLOCK UNCLAIMED OR UNRESOLVED EXECUTIONS
    # --------------------------------------------------------

    require(
        status == "NOT_REGISTERED",
        "Supabase ingestion requires manual review.",
    )

    # --------------------------------------------------------
    # RECHECK AUTHORIZATION
    # --------------------------------------------------------

    daily_transport.authorize(authorize_supabase)

    # --------------------------------------------------------
    # EXECUTE EXISTING GUARDED TRANSPORT
    # --------------------------------------------------------

    result = daily_transport.execute_daily(
        live_manifest,
        expected_plan_sha256=checksum,
        authorized=authorize_supabase,
        recover_unclaimed=False,
    )

    require(
        isinstance(result, dict),
        "Invalid Supabase execution result.",
    )

    require(
        result.get("status") == "success",
        "Supabase ingestion did not complete.",
    )

    require(
        result.get("date_scope") == scope,
        "Supabase execution date scope mismatch.",
    )

    require(
        result.get("plan_sha256") == checksum,
        "Supabase execution plan checksum mismatch.",
    )

    for field in (
        "extraction_run_id",
        "live_run_id",
    ):
        require(
            result.get(field) == plan[field],
            f"Supabase execution {field} mismatch.",
        )

    require(
        result.get("databricks_ingestion_eligible") is True,
        "Supabase execution is not eligible for handoff.",
    )

    # --------------------------------------------------------
    # RELOAD AND VERIFY PERSISTENT EVIDENCE
    # --------------------------------------------------------

    after = ledger.snapshot()

    evidence = verify_persistent_ingestion(
        plan,
        after,
    )

    require(
        isinstance(result.get("report_path"), str)
        and Path(result["report_path"]).resolve()
        == Path(evidence["report_path"]).resolve(),
        "Supabase execution report path mismatch.",
    )

    return {
        **evidence,
        "schema_version": SCHEMA_VERSION,
        "stage": "supabase_ingestion",
        "status": "COMPLETED",
        "date_utc": extraction_date,
        "live_run_manifest": live_manifest,
        "total_measurements": plan["total_measurements"],
        "new_cloud_requests_made": None,
    }


# ============================================================
# DATABRICKS HANDOFF STAGE INTEGRATION
# ============================================================


def prepare_databricks_stage(
    ingestion_result,
    *,
    expected_plan_sha256,
    authorize_databricks=False,
):
    """Prepare and validate an offline Databricks job handoff.

    This function does not submit, monitor, or cancel a job.
    No automatic retry or recovery is permitted.
    """

    from databricks_integration import daily_handoff

    # --------------------------------------------------------
    # AUTHORIZATION
    # --------------------------------------------------------

    require(
        authorize_databricks is True,
        "Databricks handoff authorization required.",
    )

    daily_handoff.authorize(authorize_databricks)

    expected_checksum = validate_sha256(expected_plan_sha256)

    # --------------------------------------------------------
    # VALIDATE UPSTREAM INGESTION RESULT
    # --------------------------------------------------------

    require(
        isinstance(ingestion_result, dict),
        "Invalid ingestion stage result.",
    )

    require(
        ingestion_result.get("stage") == "supabase_ingestion",
        "Unexpected upstream stage.",
    )

    require(
        ingestion_result.get("status") in {"COMPLETED", "REUSED"},
        "Supabase ingestion is not completed.",
    )

    require(
        ingestion_result.get("ledger_evidence_verified") is True,
        "Supabase ledger evidence is not verified.",
    )

    require(
        ingestion_result.get("execution_report_verified") is True,
        "Supabase execution report is not verified.",
    )

    require(
        ingestion_result.get("databricks_ingestion_eligible") is True,
        "Supabase ingestion is not eligible for handoff.",
    )

    for field in (
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "production_enabled",
    ):
        require(
            ingestion_result.get(field) is False,
            f"Unexpected ingestion safety flag: {field}.",
        )

    extraction_date = resolve_extraction_date(ingestion_result.get("date_utc"))

    require(
        ingestion_result.get("date_utc") == extraction_date,
        "Invalid ingestion result date.",
    )

    scope = build_date_scope(extraction_date)

    require(
        ingestion_result.get("date_scope") == scope,
        "Ingestion date scope mismatch.",
    )

    checksum = validate_sha256(ingestion_result.get("plan_sha256"))

    require(
        checksum == expected_checksum,
        "Approved handoff plan checksum mismatch.",
    )

    report_checksum = validate_sha256(ingestion_result.get("report_sha256"))

    live_manifest = ingestion_result.get("live_run_manifest")

    require(
        isinstance(live_manifest, str) and bool(live_manifest.strip()),
        "Validated live manifest missing.",
    )

    report_path = ingestion_result.get("report_path")

    require(
        isinstance(report_path, str) and bool(report_path.strip()),
        "Validated ingestion report path missing.",
    )

    # --------------------------------------------------------
    # CHECK DATABRICKS EXECUTION HISTORY
    # --------------------------------------------------------

    ledger = job_ledger.DatabricksJobLedger()

    before = ledger.snapshot()

    status = inspect_databricks_state(
        before,
        scope,
    )

    require(
        status in {"NOT_REGISTERED", "COMPLETED"},
        "Databricks execution requires manual review.",
    )

    # --------------------------------------------------------
    # PREPARE EXISTING OFFLINE HANDOFF
    # --------------------------------------------------------

    handoff = daily_handoff.prepare_daily_handoff(
        live_manifest,
        expected_plan_sha256=checksum,
        authorized=authorize_databricks,
        project_root=PROJECT_ROOT,
    )

    require(
        isinstance(handoff, dict),
        "Invalid Databricks handoff result.",
    )

    job_ledger.validate_handoff(handoff)

    require(
        handoff.get("date_scope") == scope,
        "Databricks handoff date scope mismatch.",
    )

    require(
        handoff.get("measurement_date_utc") == extraction_date,
        "Databricks measurement date mismatch.",
    )

    require(
        handoff.get("plan_sha256") == checksum,
        "Databricks handoff plan checksum mismatch.",
    )

    require(
        handoff.get("report_sha256") == report_checksum,
        "Databricks handoff report checksum mismatch.",
    )

    request_checksum = validate_sha256(handoff.get("request_sha256"))

    for field in (
        "extraction_run_id",
        "live_run_id",
        "total_measurements",
        "verified_object_count",
    ):
        require(
            handoff.get(field) == ingestion_result.get(field),
            f"Databricks handoff {field} mismatch.",
        )

    handoff_report_path = handoff.get("report_path")

    require(
        isinstance(handoff_report_path, str) and bool(handoff_report_path.strip()),
        "Databricks handoff report path missing.",
    )

    require(
        (PROJECT_ROOT / handoff_report_path).resolve() == Path(report_path).resolve(),
        "Databricks handoff report path mismatch.",
    )

    require(
        type(handoff.get("cloud_requests_made")) is int
        and handoff["cloud_requests_made"] == 0,
        "Unexpected handoff cloud request accounting.",
    )

    for field in (
        "automatic_retry_enabled",
        "job_submission_authorized",
        "production_enabled",
    ):
        require(
            handoff.get(field) is False,
            f"Unexpected handoff safety flag: {field}.",
        )

    # --------------------------------------------------------
    # RECHECK PERSISTENT EXECUTION STATE
    # --------------------------------------------------------

    after = ledger.snapshot()

    current_status = inspect_databricks_state(
        after,
        scope,
    )

    require(
        current_status == status,
        "Databricks execution state changed during handoff.",
    )

    completed_evidence = None

    if current_status == "COMPLETED":

        completed_evidence = verify_completed_databricks_job(
            handoff,
            after,
        )

    daily_handoff.authorize(authorize_databricks)

    # --------------------------------------------------------
    # RETURN VALIDATED STAGE RESULT
    # --------------------------------------------------------

    return {
        "schema_version": SCHEMA_VERSION,
        "stage": "databricks_handoff",
        "status": ("REUSED" if completed_evidence is not None else "PREPARED"),
        "date_utc": extraction_date,
        "date_scope": scope,
        "live_run_manifest": live_manifest,
        "plan_sha256": checksum,
        "report_sha256": report_checksum,
        "request_sha256": request_checksum,
        "job_id": handoff["job_id"],
        "auth_profile": handoff["auth_profile"],
        "verified_object_count": handoff["verified_object_count"],
        "total_measurements": handoff["total_measurements"],
        "databricks_ledger_status": current_status,
        "completed_job_evidence": completed_evidence,
        "handoff": handoff,
        "cloud_requests_made": 0,
        "job_submission_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# GUARDED DATABRICKS SUBMISSION STAGE
# ============================================================


def execute_databricks_submission_stage(
    handoff_result,
    *,
    expected_plan_sha256,
    expected_request_sha256,
    expected_report_sha256,
    authorize_databricks=False,
):
    """Submit one approved Databricks job or reuse completed evidence."""

    from databricks_integration import daily_handoff

    # --------------------------------------------------------
    # 1. Explicit authorization
    # --------------------------------------------------------

    require(
        authorize_databricks is True,
        "Databricks submission authorization required.",
    )

    daily_handoff.authorize(authorize_databricks)

    # Persistent pipeline pause protection.
    require_pipeline_unpaused()

    plan_checksum = validate_sha256(expected_plan_sha256)

    request_checksum = validate_sha256(expected_request_sha256)

    report_checksum = validate_sha256(expected_report_sha256)

    # --------------------------------------------------------
    # 2. Validate upstream orchestration evidence
    # --------------------------------------------------------

    require(
        isinstance(handoff_result, dict),
        "Invalid Databricks handoff stage result.",
    )

    require(
        type(handoff_result.get("schema_version")) is int
        and handoff_result["schema_version"] == SCHEMA_VERSION,
        "Unsupported handoff stage schema.",
    )

    require(
        handoff_result.get("stage") == "databricks_handoff",
        "Unexpected upstream stage.",
    )

    status = handoff_result.get("status")

    require(
        isinstance(status, str) and status in {"PREPARED", "REUSED"},
        "Databricks handoff is not ready.",
    )

    for field in (
        "job_submission_authorized",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "production_enabled",
    ):

        require(
            handoff_result.get(field) is False,
            f"Unexpected handoff safety flag: {field}.",
        )

    require(
        type(handoff_result.get("cloud_requests_made")) is int
        and handoff_result["cloud_requests_made"] == 0,
        "Unexpected handoff cloud request accounting.",
    )

    # --------------------------------------------------------
    # 3. Validate date and approved checksums
    # --------------------------------------------------------

    extraction_date = resolve_extraction_date(handoff_result.get("date_utc"))

    require(
        handoff_result.get("date_utc") == extraction_date,
        "Invalid handoff date.",
    )

    scope = build_date_scope(extraction_date)

    require(
        handoff_result.get("date_scope") == scope,
        "Handoff date scope mismatch.",
    )

    approvals = {
        "plan_sha256": plan_checksum,
        "request_sha256": request_checksum,
        "report_sha256": report_checksum,
    }

    for field, checksum in approvals.items():

        require(
            validate_sha256(handoff_result.get(field)) == checksum,
            f"Approved handoff {field} mismatch.",
        )

    live_manifest = handoff_result.get("live_run_manifest")

    require(
        isinstance(live_manifest, str) and bool(live_manifest.strip()),
        "Validated live manifest missing.",
    )

    # --------------------------------------------------------
    # 4. Validate embedded handoff
    # --------------------------------------------------------

    handoff = handoff_result.get("handoff")

    require(
        isinstance(handoff, dict),
        "Embedded Databricks handoff missing.",
    )

    job_ledger.validate_handoff(handoff)

    for field, checksum in approvals.items():

        require(
            handoff.get(field) == checksum,
            f"Embedded handoff {field} mismatch.",
        )

    require(
        handoff.get("date_scope") == scope,
        "Embedded handoff date scope mismatch.",
    )

    require(
        handoff.get("measurement_date_utc") == extraction_date,
        "Embedded handoff measurement date mismatch.",
    )

    require(
        type(handoff_result.get("job_id")) is int
        and handoff_result["job_id"] == daily_handoff.JOB_ID,
        "Unexpected Databricks job ID.",
    )

    require(
        handoff_result.get("auth_profile") == daily_handoff.AUTH_PROFILE,
        "Unexpected Databricks authentication profile.",
    )

    for field in (
        "verified_object_count",
        "total_measurements",
    ):

        require(
            type(handoff_result.get(field)) is int
            and handoff_result[field] == handoff.get(field),
            f"Handoff {field} mismatch.",
        )

    # --------------------------------------------------------
    # 5. Inspect persistent execution state
    # --------------------------------------------------------

    ledger = job_ledger.DatabricksJobLedger()

    snapshot = ledger.snapshot()

    current_status = inspect_databricks_state(
        snapshot,
        scope,
    )

    require(
        current_status == handoff_result.get("databricks_ledger_status"),
        "Databricks execution state changed after handoff.",
    )

    # --------------------------------------------------------
    # 6. Prepare common result metadata
    # --------------------------------------------------------

    result = {
        "schema_version": SCHEMA_VERSION,
        "stage": "databricks_submission",
        "date_utc": extraction_date,
        "date_scope": scope,
        "live_run_manifest": live_manifest,
        "plan_sha256": plan_checksum,
        "request_sha256": request_checksum,
        "report_sha256": report_checksum,
        "job_id": daily_handoff.JOB_ID,
        "auth_profile": daily_handoff.AUTH_PROFILE,
        "verified_object_count": handoff["verified_object_count"],
        "total_measurements": handoff["total_measurements"],
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }

    # --------------------------------------------------------
    # 7. Reuse previously completed execution
    # --------------------------------------------------------

    if status == "REUSED":

        require(
            current_status == "COMPLETED",
            "Completed Databricks execution missing.",
        )

        # Independently reconstruct the original evidence.

        fresh_handoff = daily_handoff.prepare_daily_handoff(
            live_manifest,
            expected_plan_sha256=plan_checksum,
            authorized=authorize_databricks,
            project_root=PROJECT_ROOT,
        )

        job_ledger.validate_handoff(fresh_handoff)

        require(
            fresh_handoff == handoff,
            "Completed handoff evidence changed.",
        )

        completed_evidence = verify_completed_databricks_job(
            fresh_handoff,
            ledger.snapshot(),
        )

        daily_handoff.authorize(authorize_databricks)

        return {
            **result,
            "status": "REUSED",
            "run_id": completed_evidence["run_id"],
            "databricks_ledger_status": "COMPLETED",
            "ledger_evidence_verified": True,
            "completed_job_evidence": completed_evidence,
            "submission_performed": False,
            "new_submission_requests": 0,
            "monitoring_required": False,
            "submission": None,
        }

    # --------------------------------------------------------
    # 8. Require a completely new execution
    # --------------------------------------------------------

    require(
        current_status == "NOT_REGISTERED",
        "Databricks job already registered. Do not retry.",
    )

    require(
        handoff_result.get("completed_job_evidence") is None,
        "Unexpected completed job evidence.",
    )

    # Actual submission requires the development interlock
    # and all transport authorization checks to pass.

    job_transport.authorize(authorize_databricks)

    # --------------------------------------------------------
    # 9. Submit using independently approved checksums
    # --------------------------------------------------------

    submission = job_transport.submit_daily_job(
        live_manifest,
        expected_plan_sha256=plan_checksum,
        expected_request_sha256=request_checksum,
        expected_report_sha256=report_checksum,
        authorized=authorize_databricks,
        project_root=PROJECT_ROOT,
    )

    # Never automatically resubmit if validation below fails.
    # The provider may already have accepted the execution.

    # --------------------------------------------------------
    # 10. Validate submission result
    # --------------------------------------------------------

    require(
        isinstance(
            submission,
            job_transport.SubmissionResult,
        ),
        "Invalid Databricks submission result. Inspect ledger.",
    )

    require(
        submission.status == "SUBMITTED",
        "Unexpected submission status. Inspect ledger.",
    )

    require(
        type(submission.job_id) is int and submission.job_id == daily_handoff.JOB_ID,
        "Submitted job ID mismatch. Inspect ledger.",
    )

    run_id = job_ledger.validate_run_id(submission.run_id)

    require(
        submission.date_scope == scope,
        "Submitted date scope mismatch. Inspect ledger.",
    )

    require(
        submission.plan_sha256 == plan_checksum,
        "Submitted plan checksum mismatch. Inspect ledger.",
    )

    require(
        submission.request_sha256 == request_checksum,
        "Submitted request checksum mismatch. Inspect ledger.",
    )

    require(
        submission.automatic_retry_enabled is False,
        "Unexpected submission retry flag.",
    )

    # --------------------------------------------------------
    # 11. Verify persistent submission evidence
    # --------------------------------------------------------

    require(
        submission.ledger.scope == scope,
        "Submission ledger ownership scope mismatch.",
    )

    require(
        submission.ledger.owner is not None,
        "Submission ledger ownership missing.",
    )

    submitted_snapshot = submission.ledger.snapshot()

    require(
        isinstance(submitted_snapshot, dict),
        "Invalid submission ledger snapshot.",
    )

    jobs = submitted_snapshot.get("jobs")

    require(
        isinstance(jobs, dict) and scope in jobs,
        "Persistent submission evidence missing.",
    )

    job = jobs[scope]

    require(
        isinstance(job, dict),
        "Invalid persistent submission evidence.",
    )

    require(
        job.get("status") == "SUBMITTED",
        "Persistent submission status mismatch.",
    )

    require(
        type(job.get("run_id")) is int and job["run_id"] == run_id,
        "Persistent run ID mismatch.",
    )

    for field, checksum in approvals.items():

        require(
            job.get(field) == checksum,
            f"Persistent submission {field} mismatch.",
        )

    require(
        type(job.get("submission_attempts")) is int and job["submission_attempts"] == 1,
        "Unexpected persistent submission attempt count.",
    )

    require(
        type(job.get("monitor_attempts")) is int and job["monitor_attempts"] == 0,
        "Unexpected monitoring activity.",
    )

    require(
        job.get("monitor_pending") is False,
        "Unexpected pending monitoring operation.",
    )

    require(
        job.get("cancel_pending") is False,
        "Unexpected pending cancellation operation.",
    )

    # --------------------------------------------------------
    # 12. Return verified submission evidence
    # --------------------------------------------------------

    return {
        **result,
        "status": "SUBMITTED",
        "run_id": run_id,
        "databricks_ledger_status": "SUBMITTED",
        "ledger_evidence_verified": True,
        "completed_job_evidence": None,
        "submission_performed": True,
        "new_submission_requests": 1,
        "monitoring_required": True,
        "submission": submission,
    }


# ============================================================
# GUARDED DATABRICKS MONITORING STAGE
# ============================================================


def execute_databricks_monitoring_stage(
    submission_result,
    *,
    expected_plan_sha256,
    expected_request_sha256,
    expected_report_sha256,
    authorize_databricks=False,
):
    """Monitor one confirmed job or reuse verified completion."""

    import math

    from databricks_integration import daily_handoff

    # --------------------------------------------------------
    # 1. Explicit authorization
    # --------------------------------------------------------

    require(
        authorize_databricks is True,
        "Databricks monitoring authorization required.",
    )

    daily_handoff.authorize(authorize_databricks)

    approvals = {
        "plan_sha256": validate_sha256(expected_plan_sha256),
        "request_sha256": validate_sha256(expected_request_sha256),
        "report_sha256": validate_sha256(expected_report_sha256),
    }

    # --------------------------------------------------------
    # 2. Validate upstream submission evidence
    # --------------------------------------------------------

    require(
        isinstance(submission_result, dict),
        "Invalid Databricks submission stage result.",
    )

    require(
        type(submission_result.get("schema_version")) is int
        and submission_result["schema_version"] == SCHEMA_VERSION,
        "Unsupported submission stage schema.",
    )

    require(
        submission_result.get("stage") == "databricks_submission",
        "Unexpected upstream stage.",
    )

    status = submission_result.get("status")

    require(
        isinstance(status, str) and status in {"SUBMITTED", "REUSED"},
        "Databricks submission is not ready.",
    )

    require(
        submission_result.get("ledger_evidence_verified") is True,
        "Submission ledger evidence is not verified.",
    )

    for field in (
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "production_enabled",
    ):
        require(
            submission_result.get(field) is False,
            f"Unexpected submission safety flag: {field}.",
        )

    # --------------------------------------------------------
    # 3. Validate date, scope and checksums
    # --------------------------------------------------------

    extraction_date = resolve_extraction_date(submission_result.get("date_utc"))

    require(
        submission_result.get("date_utc") == extraction_date,
        "Invalid submission date.",
    )

    scope = build_date_scope(extraction_date)

    require(
        submission_result.get("date_scope") == scope,
        "Submission date scope mismatch.",
    )

    for field, checksum in approvals.items():

        require(
            validate_sha256(submission_result.get(field)) == checksum,
            f"Approved submission {field} mismatch.",
        )

    require(
        type(submission_result.get("job_id")) is int
        and submission_result["job_id"] == daily_handoff.JOB_ID,
        "Unexpected Databricks job ID.",
    )

    require(
        submission_result.get("auth_profile") == daily_handoff.AUTH_PROFILE,
        "Unexpected Databricks authentication profile.",
    )

    run_id = submission_result.get("run_id")

    job_ledger.validate_run_id(run_id)

    live_manifest = submission_result.get("live_run_manifest")

    require(
        isinstance(live_manifest, str) and bool(live_manifest.strip()),
        "Validated live manifest missing.",
    )

    for field in (
        "verified_object_count",
        "total_measurements",
    ):
        require(
            type(submission_result.get(field)) is int and submission_result[field] > 0,
            f"Invalid submission {field}.",
        )

    # --------------------------------------------------------
    # 4. Prepare common result metadata
    # --------------------------------------------------------

    result = {
        "schema_version": SCHEMA_VERSION,
        "stage": "databricks_monitoring",
        "date_utc": extraction_date,
        "date_scope": scope,
        "live_run_manifest": live_manifest,
        **approvals,
        "job_id": daily_handoff.JOB_ID,
        "run_id": run_id,
        "auth_profile": daily_handoff.AUTH_PROFILE,
        "verified_object_count": (submission_result["verified_object_count"]),
        "total_measurements": (submission_result["total_measurements"]),
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_cancellation_enabled": False,
        "production_enabled": False,
    }

    # --------------------------------------------------------
    # 5. Reuse previously completed execution
    # --------------------------------------------------------

    if status == "REUSED":

        require(
            submission_result.get("submission_performed") is False,
            "Unexpected reused submission activity.",
        )

        require(
            type(submission_result.get("new_submission_requests")) is int
            and submission_result["new_submission_requests"] == 0,
            "Unexpected reused submission request count.",
        )

        require(
            submission_result.get("monitoring_required") is False,
            "Completed execution must not be monitored again.",
        )

        require(
            submission_result.get("submission") is None,
            "Unexpected retained submission object.",
        )

        require(
            submission_result.get("databricks_ledger_status") == "COMPLETED",
            "Completed execution state missing.",
        )

        require(
            isinstance(
                submission_result.get("completed_job_evidence"),
                dict,
            ),
            "Completed execution evidence missing.",
        )

        # Independently reconstruct the original handoff.

        handoff = daily_handoff.prepare_daily_handoff(
            live_manifest,
            expected_plan_sha256=approvals["plan_sha256"],
            authorized=authorize_databricks,
            project_root=PROJECT_ROOT,
        )

        job_ledger.validate_handoff(handoff)

        for field, checksum in approvals.items():

            require(
                handoff.get(field) == checksum,
                f"Reconstructed handoff {field} mismatch.",
            )

        require(
            handoff.get("date_scope") == scope,
            "Reconstructed handoff scope mismatch.",
        )

        for field in (
            "verified_object_count",
            "total_measurements",
        ):
            require(
                handoff.get(field) == result[field],
                f"Reconstructed handoff {field} mismatch.",
            )

        ledger = job_ledger.DatabricksJobLedger()

        completed_evidence = verify_completed_databricks_job(
            handoff,
            ledger.snapshot(),
        )

        require(
            completed_evidence["run_id"] == run_id,
            "Completed execution run ID mismatch.",
        )

        require(
            completed_evidence == submission_result["completed_job_evidence"],
            "Completed execution evidence changed.",
        )

        daily_handoff.authorize(authorize_databricks)

        return {
            **result,
            "status": "REUSED",
            "databricks_ledger_status": "COMPLETED",
            "ledger_evidence_verified": True,
            "completed_job_evidence": completed_evidence,
            "monitoring_performed": False,
            "new_monitor_requests": 0,
            "new_submission_requests": 0,
            "monitoring_elapsed_seconds": 0.0,
            "lifecycle_state": None,
            "result_state": None,
            "execution_successful": True,
            "manual_review_required": False,
        }

    # --------------------------------------------------------
    # 6. Require a newly confirmed submission
    # --------------------------------------------------------

    require(
        submission_result.get("submission_performed") is True,
        "Confirmed submission activity missing.",
    )

    require(
        type(submission_result.get("new_submission_requests")) is int
        and submission_result["new_submission_requests"] == 1,
        "Invalid submission request count.",
    )

    require(
        submission_result.get("monitoring_required") is True,
        "Monitoring is not authorized by submission evidence.",
    )

    require(
        submission_result.get("databricks_ledger_status") == "SUBMITTED",
        "Unexpected submission ledger state.",
    )

    require(
        submission_result.get("completed_job_evidence") is None,
        "Unexpected completed execution evidence.",
    )

    submission = submission_result.get("submission")

    require(
        type(submission) is job_transport.SubmissionResult,
        "Invalid retained submission object.",
    )

    require(
        submission.status == "SUBMITTED",
        "Retained submission is not confirmed.",
    )

    require(
        type(submission.job_id) is int and submission.job_id == result["job_id"],
        "Retained submission job ID mismatch.",
    )

    job_ledger.validate_run_id(submission.run_id)

    require(
        submission.run_id == run_id,
        "Retained submission run ID mismatch.",
    )

    require(
        submission.date_scope == scope,
        "Retained submission scope mismatch.",
    )

    require(
        submission.plan_sha256 == approvals["plan_sha256"],
        "Retained submission plan checksum mismatch.",
    )

    require(
        submission.request_sha256 == approvals["request_sha256"],
        "Retained submission request checksum mismatch.",
    )

    require(
        submission.automatic_retry_enabled is False,
        "Unexpected retained submission retry flag.",
    )

    # --------------------------------------------------------
    # 7. Verify authorization and persistent ownership
    # --------------------------------------------------------

    job_transport.authorize(authorize_databricks)

    current = job_monitor.validate_submission(submission)

    require(
        isinstance(current, dict),
        "Invalid persistent submission evidence.",
    )

    require(
        current.get("report_sha256") == approvals["report_sha256"],
        "Persistent submission report checksum mismatch.",
    )

    require(
        current.get("scope") == scope,
        "Persistent submission scope mismatch.",
    )

    require(
        type(current.get("submission_attempts")) is int
        and current["submission_attempts"] == 1,
        "Invalid persistent submission count.",
    )

    # --------------------------------------------------------
    # 8. Monitor using original execution ownership
    # --------------------------------------------------------

    monitoring = job_monitor.monitor_daily_job(
        submission,
        authorized=authorize_databricks,
    )

    # Never automatically retry monitoring if any
    # validation below fails.

    # --------------------------------------------------------
    # 9. Validate monitoring response
    # --------------------------------------------------------

    require(
        type(monitoring) is job_monitor.MonitoringResult,
        "Invalid Databricks monitoring result.",
    )

    require(
        type(monitoring.job_id) is int and monitoring.job_id == result["job_id"],
        "Monitored job ID mismatch.",
    )

    job_ledger.validate_run_id(monitoring.run_id)

    require(
        monitoring.run_id == run_id,
        "Monitored run ID mismatch.",
    )

    require(
        monitoring.date_scope == scope,
        "Monitored date scope mismatch.",
    )

    require(
        monitoring.automatic_retry_enabled is False,
        "Unexpected monitoring retry flag.",
    )

    require(
        monitoring.automatic_resume_enabled is False,
        "Unexpected monitoring resume flag.",
    )

    require(
        isinstance(monitoring.status, str)
        and monitoring.status in {"COMPLETED", "FAILED"},
        "Unexpected final monitoring status.",
    )

    require(
        isinstance(monitoring.lifecycle_state, str)
        and monitoring.lifecycle_state in job_monitor.TERMINAL_STATES,
        "Monitoring did not establish terminal state.",
    )

    if monitoring.status == "COMPLETED":

        require(
            monitoring.lifecycle_state == "TERMINATED"
            and monitoring.result_state == "SUCCESS",
            "Invalid successful monitoring evidence.",
        )

    else:

        require(
            monitoring.result_state is None
            or (
                isinstance(monitoring.result_state, str)
                and monitoring.result_state in job_monitor.UNSUCCESSFUL_RESULTS
            ),
            "Invalid failed monitoring evidence.",
        )

        require(
            monitoring.result_state is not None
            or monitoring.lifecycle_state in {"SKIPPED", "INTERNAL_ERROR"},
            "Missing terminal failure result.",
        )

    require(
        type(monitoring.monitor_attempts) is int
        and 1 <= monitoring.monitor_attempts <= job_monitor.MAX_MONITOR_ATTEMPTS,
        "Invalid monitoring request count.",
    )

    require(
        type(monitoring.elapsed_seconds) in (int, float)
        and math.isfinite(monitoring.elapsed_seconds)
        and monitoring.elapsed_seconds >= 0,
        "Invalid monitoring elapsed time.",
    )

    # --------------------------------------------------------
    # 10. Verify persistent terminal execution evidence
    # --------------------------------------------------------

    ledger = submission.ledger

    require(
        ledger.scope == scope and ledger.owner is not None,
        "Monitoring ledger ownership mismatch.",
    )

    snapshot = ledger.snapshot()

    require(
        isinstance(snapshot, dict),
        "Invalid monitoring ledger snapshot.",
    )

    jobs = snapshot.get("jobs")

    require(
        isinstance(jobs, dict) and scope in jobs,
        "Persistent monitoring evidence missing.",
    )

    job = jobs[scope]

    require(
        isinstance(job, dict),
        "Invalid persistent monitoring evidence.",
    )

    require(
        job.get("scope") == scope,
        "Persistent monitoring scope mismatch.",
    )

    require(
        job.get("owner") == ledger.owner,
        "Persistent monitoring owner mismatch.",
    )

    require(
        job.get("status") == monitoring.status,
        "Persistent monitoring status mismatch.",
    )

    require(
        type(job.get("run_id")) is int and job["run_id"] == run_id,
        "Persistent monitoring run ID mismatch.",
    )

    for field, checksum in approvals.items():

        require(
            job.get(field) == checksum,
            f"Persistent monitoring {field} mismatch.",
        )

    require(
        type(job.get("submission_attempts")) is int and job["submission_attempts"] == 1,
        "Unexpected persistent submission count.",
    )

    require(
        type(job.get("monitor_attempts")) is int
        and job["monitor_attempts"] == monitoring.monitor_attempts,
        "Persistent monitoring count mismatch.",
    )

    require(
        type(job.get("cancel_attempts")) is int and job["cancel_attempts"] == 0,
        "Unexpected cancellation activity.",
    )

    require(
        job.get("monitor_pending") is False,
        "Unresolved monitoring operation.",
    )

    require(
        job.get("cancel_pending") is False,
        "Unresolved cancellation operation.",
    )

    require(
        "manual_reconciliation" not in job,
        "Manually reconciled execution requires review.",
    )

    # --------------------------------------------------------
    # 11. Return verified terminal execution evidence
    # --------------------------------------------------------

    successful = monitoring.status == "COMPLETED"

    return {
        **result,
        "status": monitoring.status,
        "databricks_ledger_status": monitoring.status,
        "ledger_evidence_verified": True,
        "completed_job_evidence": None,
        "monitoring_performed": True,
        "new_monitor_requests": monitoring.monitor_attempts,
        "new_submission_requests": 1,
        "monitoring_elapsed_seconds": (monitoring.elapsed_seconds),
        "lifecycle_state": monitoring.lifecycle_state,
        "result_state": monitoring.result_state,
        "execution_successful": successful,
        "manual_review_required": not successful,
    }


# ============================================================
# FINAL END-TO-END EXECUTION REPORT
# ============================================================


REPORT_STAGE_ORDER = (
    "extraction",
    "supabase_ingestion",
    "databricks_handoff",
    "databricks_submission",
    "databricks_monitoring",
)


REPORT_STAGE_STATUSES = {
    "extraction": {"COMPLETED", "REUSED"},
    "supabase_ingestion": {"COMPLETED", "REUSED"},
    "databricks_handoff": {"PREPARED", "REUSED"},
    "databricks_submission": {"SUBMITTED", "REUSED"},
    "databricks_monitoring": {
        "COMPLETED",
        "FAILED",
        "REUSED",
    },
}


REPORT_STAGE_FIELDS = {
    "extraction": ("openaq_api_requests_made",),
    "supabase_ingestion": (
        "plan_sha256",
        "report_sha256",
        "verified_object_count",
        "total_measurements",
        "new_cloud_requests_made",
        "ledger_evidence_verified",
        "execution_report_verified",
    ),
    "databricks_handoff": (
        "plan_sha256",
        "request_sha256",
        "report_sha256",
        "job_id",
        "verified_object_count",
        "total_measurements",
        "databricks_ledger_status",
        "cloud_requests_made",
    ),
    "databricks_submission": (
        "plan_sha256",
        "request_sha256",
        "report_sha256",
        "job_id",
        "run_id",
        "databricks_ledger_status",
        "ledger_evidence_verified",
        "submission_performed",
        "new_submission_requests",
        "monitoring_required",
    ),
    "databricks_monitoring": (
        "plan_sha256",
        "request_sha256",
        "report_sha256",
        "job_id",
        "run_id",
        "databricks_ledger_status",
        "ledger_evidence_verified",
        "monitoring_performed",
        "new_monitor_requests",
        "new_submission_requests",
        "monitoring_elapsed_seconds",
        "lifecycle_state",
        "result_state",
        "execution_successful",
        "manual_review_required",
    ),
}


def validate_report_timestamp(value):
    """Validate an explicitly UTC execution timestamp."""

    require(
        isinstance(value, str) and bool(value),
        "Invalid execution timestamp.",
    )

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))

    except ValueError:
        raise RuntimeError("Invalid execution timestamp.") from None

    require(
        parsed.tzinfo is not None and parsed.utcoffset().total_seconds() == 0,
        "Execution timestamp must use UTC.",
    )

    return parsed


def validate_report_count(value, *, allow_unknown=False):
    """Validate request counts without inventing usage."""

    if value is None and allow_unknown:
        return None

    require(
        type(value) is int and value >= 0,
        "Invalid execution request count.",
    )

    return value


def build_final_execution_report(
    *,
    extraction_date,
    started_at_utc,
    completed_at_utc,
    stage_results,
    execution_mode="end_to_end",
    failure_stage=None,
    failure_code=None,
):
    """Build a sanitized report from validated stage results."""

    from databricks_integration import daily_handoff

    # --------------------------------------------------------
    # 1. Validate execution identity and chronology
    # --------------------------------------------------------

    validate_execution_mode(execution_mode)

    day = resolve_extraction_date(extraction_date)

    require(
        extraction_date == day,
        "Invalid report extraction date.",
    )

    scope = build_date_scope(day)

    started = validate_report_timestamp(started_at_utc)

    completed = validate_report_timestamp(completed_at_utc)

    require(
        started <= completed <= datetime.now(timezone.utc),
        "Invalid execution report chronology.",
    )

    require(
        isinstance(stage_results, dict),
        "Invalid pipeline stage results.",
    )

    required_stages = {
        "dry_run": (),
        "extraction_only": REPORT_STAGE_ORDER[:1],
        "extraction_and_ingestion": REPORT_STAGE_ORDER[:2],
        "end_to_end": REPORT_STAGE_ORDER,
    }[execution_mode]

    supplied_stages = tuple(stage_results)

    require(
        supplied_stages == required_stages[: len(supplied_stages)],
        "Invalid pipeline stage sequence.",
    )

    allowed_failure_codes = {
        "STAGE_FAILED",
        "VALIDATION_FAILED",
        "EXECUTION_UNCERTAIN",
        "EXECUTION_INTERRUPTED",
        "AUTHORIZATION_FAILED",
    }

    if failure_code is None:

        require(
            failure_stage is None,
            "Unexpected failure stage.",
        )

        require(
            supplied_stages == required_stages,
            "Incomplete execution evidence.",
        )

    else:

        require(
            isinstance(failure_code, str) and failure_code in allowed_failure_codes,
            "Invalid execution failure code.",
        )

        require(
            isinstance(failure_stage, str) and failure_stage in required_stages,
            "Invalid execution failure stage.",
        )

        expected_prefix = required_stages[: required_stages.index(failure_stage)]

        require(
            supplied_stages == expected_prefix
            or supplied_stages == (*expected_prefix, failure_stage),
            "Invalid partial execution evidence.",
        )

    # --------------------------------------------------------
    # 2. Validate and sanitize stage evidence
    # --------------------------------------------------------

    stages = {}
    checksums = {}
    live_manifest = None
    data_counts = {}
    run_id = None

    for stage_name, evidence in stage_results.items():

        require(
            isinstance(evidence, dict),
            "Invalid stage evidence.",
        )

        require(
            type(evidence.get("schema_version")) is int
            and evidence["schema_version"] == SCHEMA_VERSION,
            "Unsupported stage evidence schema.",
        )

        require(
            evidence.get("stage") == stage_name,
            "Stage identity mismatch.",
        )

        status = evidence.get("status")

        require(
            isinstance(status, str) and status in REPORT_STAGE_STATUSES[stage_name],
            "Invalid stage execution status.",
        )

        require(
            evidence.get("date_utc") == day and evidence.get("date_scope") == scope,
            "Stage date scope mismatch.",
        )

        for field in (
            "automatic_retry_enabled",
            "automatic_resume_enabled",
            "production_enabled",
        ):
            require(
                evidence.get(field) is False,
                f"Unsafe stage flag: {field}.",
            )

        manifest = evidence.get("live_run_manifest")

        require(
            isinstance(manifest, str) and bool(manifest.strip()),
            "Missing stage manifest identity.",
        )

        if live_manifest is None:
            live_manifest = manifest

        require(
            manifest == live_manifest,
            "Stage manifest identity mismatch.",
        )

        # Only explicitly approved fields are copied.
        # Never serialize the original stage dictionary.

        summary = {
            "status": status,
        }

        for field in REPORT_STAGE_FIELDS[stage_name]:

            require(
                field in evidence,
                f"Missing report evidence: {field}.",
            )

            value = evidence[field]

            require(
                value is None or type(value) in (str, int, float, bool),
                f"Non-scalar report evidence: {field}.",
            )

            if type(value) is float:
                require(
                    math.isfinite(value),
                    "Non-finite report evidence.",
                )

            summary[field] = value

        # Bind shared integrity checksums.

        for field in (
            "plan_sha256",
            "request_sha256",
            "report_sha256",
        ):

            if field not in summary:
                continue

            checksum = validate_sha256(summary[field])

            if field in checksums:

                require(
                    checksums[field] == checksum,
                    f"Stage {field} mismatch.",
                )

            else:
                checksums[field] = checksum

        # Bind measurement and object counts.

        for field in (
            "verified_object_count",
            "total_measurements",
        ):

            if field not in summary:
                continue

            value = summary[field]

            require(
                type(value) is int and value > 0,
                f"Invalid report {field}.",
            )

            if field in data_counts:

                require(
                    data_counts[field] == value,
                    f"Stage {field} mismatch.",
                )

            else:
                data_counts[field] = value

        if "job_id" in summary:

            require(
                type(summary["job_id"]) is int
                and summary["job_id"] == daily_handoff.JOB_ID,
                "Unexpected report job ID.",
            )

        if "run_id" in summary:

            candidate = summary["run_id"]

            job_ledger.validate_run_id(candidate)

            if run_id is None:
                run_id = candidate

            require(
                run_id == candidate,
                "Stage run ID mismatch.",
            )

        if "ledger_evidence_verified" in summary:

            require(
                summary["ledger_evidence_verified"] is True,
                "Unverified stage ledger evidence.",
            )

        stages[stage_name] = summary

    # --------------------------------------------------------
    # 3. Validate resource accounting
    # --------------------------------------------------------

    extraction = stages.get("extraction")
    ingestion = stages.get("supabase_ingestion")
    handoff = stages.get("databricks_handoff")
    submission = stages.get("databricks_submission")
    monitoring = stages.get("databricks_monitoring")

    openaq_requests = 0
    supabase_requests = 0
    submission_requests = 0
    monitoring_requests = 0

    if extraction is not None:

        openaq_requests = validate_report_count(extraction["openaq_api_requests_made"])

        if extraction["status"] == "REUSED":
            require(
                openaq_requests == 0,
                "Reused extraction contains new requests.",
            )

    if ingestion is not None:

        require(
            ingestion["execution_report_verified"] is True,
            "Unverified ingestion report.",
        )

        supabase_requests = validate_report_count(
            ingestion["new_cloud_requests_made"],
            allow_unknown=True,
        )

        if ingestion["status"] == "REUSED":
            require(
                supabase_requests == 0,
                "Reused ingestion contains new requests.",
            )

    if handoff is not None:

        require(
            validate_report_count(handoff["cloud_requests_made"]) == 0,
            "Offline handoff contains cloud requests.",
        )

    if submission is not None:

        submission_requests = validate_report_count(
            submission["new_submission_requests"]
        )

        reused = submission["status"] == "REUSED"

        require(
            submission_requests == (0 if reused else 1),
            "Invalid submission request accounting.",
        )

        require(
            submission["submission_performed"] is not reused
            and type(submission["submission_performed"]) is bool,
            "Invalid submission activity evidence.",
        )

        require(
            submission["monitoring_required"] is not reused
            and type(submission["monitoring_required"]) is bool,
            "Invalid monitoring requirement.",
        )

        require(
            submission["databricks_ledger_status"]
            == ("COMPLETED" if reused else "SUBMITTED"),
            "Invalid submission ledger status.",
        )

        require(
            handoff["status"] == ("REUSED" if reused else "PREPARED"),
            "Handoff and submission status mismatch.",
        )

    # --------------------------------------------------------
    # 4. Validate terminal execution evidence
    # --------------------------------------------------------

    if monitoring is not None:

        monitoring_requests = validate_report_count(monitoring["new_monitor_requests"])

        require(
            validate_report_count(monitoring["new_submission_requests"])
            == submission_requests,
            "Duplicate submission accounting mismatch.",
        )

        reused = monitoring["status"] == "REUSED"
        successful = monitoring["status"] in {
            "COMPLETED",
            "REUSED",
        }

        require(
            monitoring["execution_successful"] is successful,
            "Invalid terminal success evidence.",
        )

        require(
            monitoring["manual_review_required"] is not successful
            and type(monitoring["manual_review_required"]) is bool,
            "Invalid terminal review requirement.",
        )

        require(
            monitoring["monitoring_performed"] is not reused
            and type(monitoring["monitoring_performed"]) is bool,
            "Invalid monitoring activity evidence.",
        )

        require(
            reused == (submission["status"] == "REUSED"),
            "Submission and monitoring reuse mismatch.",
        )

        require(
            monitoring["databricks_ledger_status"]
            == ("COMPLETED" if reused else monitoring["status"]),
            "Invalid terminal ledger state.",
        )

        elapsed = monitoring["monitoring_elapsed_seconds"]

        require(
            type(elapsed) in (int, float) and math.isfinite(elapsed) and elapsed >= 0,
            "Invalid monitoring duration.",
        )

        if reused:

            require(
                monitoring_requests == 0
                and elapsed == 0
                and monitoring["lifecycle_state"] is None
                and monitoring["result_state"] is None,
                "Invalid reused monitoring evidence.",
            )

        else:

            require(
                1 <= monitoring_requests <= job_monitor.MAX_MONITOR_ATTEMPTS,
                "Invalid monitoring request accounting.",
            )

            lifecycle = monitoring["lifecycle_state"]
            result_state = monitoring["result_state"]

            require(
                isinstance(lifecycle, str) and lifecycle in job_monitor.TERMINAL_STATES,
                "Invalid terminal lifecycle state.",
            )

            if successful:

                require(
                    lifecycle == "TERMINATED" and result_state == "SUCCESS",
                    "Invalid successful terminal result.",
                )

            else:

                require(
                    (
                        isinstance(result_state, str)
                        and result_state in job_monitor.UNSUCCESSFUL_RESULTS
                    )
                    or (
                        result_state is None
                        and lifecycle
                        in {
                            "SKIPPED",
                            "INTERNAL_ERROR",
                        }
                    ),
                    "Invalid failed terminal result.",
                )

        if not successful:

            require(
                failure_code in (None, "STAGE_FAILED"),
                "Conflicting terminal failure evidence.",
            )

            failure_stage = "databricks_monitoring"
            failure_code = "STAGE_FAILED"

    # --------------------------------------------------------
    # 5. Determine overall execution outcome
    # --------------------------------------------------------

    if failure_code in {
        "EXECUTION_UNCERTAIN",
        "EXECUTION_INTERRUPTED",
    }:
        status = "UNCERTAIN"

    elif failure_code is not None:
        status = "FAILED"

    elif execution_mode == "dry_run":
        status = "DRY_RUN"

    elif all(item["status"] == "REUSED" for item in stages.values()):
        status = "REUSED"

    else:
        status = "COMPLETED"

    # Missing stage evidence does not prove zero usage
    # when that stage may have started before failing.

    if failure_stage == "extraction" and extraction is None:
        openaq_requests = None

    if failure_stage == "supabase_ingestion" and ingestion is None:
        supabase_requests = None

    if failure_stage == "databricks_submission" and submission is None:
        submission_requests = None

    if failure_stage == "databricks_monitoring" and monitoring is None:
        monitoring_requests = None

    request_counts = (
        openaq_requests,
        supabase_requests,
        submission_requests,
        monitoring_requests,
    )

    accounting_complete = all(value is not None for value in request_counts)

    known_requests = sum(value for value in request_counts if value is not None)

    # --------------------------------------------------------
    # 6. Construct credential-free report
    # --------------------------------------------------------

    return {
        "schema_version": SCHEMA_VERSION,
        "report_type": "end_to_end_pipeline_execution",
        "execution_id": uuid.uuid4().hex,
        "execution_mode": execution_mode,
        "status": status,
        "date_utc": day,
        "date_scope": scope,
        "parameter": PARAMETER,
        "started_at_utc": started.isoformat(),
        "completed_at_utc": completed.isoformat(),
        "elapsed_seconds": round(
            (completed - started).total_seconds(),
            6,
        ),
        "failure_stage": failure_stage,
        "failure_code": failure_code,
        "execution_successful": status
        in {
            "COMPLETED",
            "REUSED",
        },
        "manual_review_required": status
        in {
            "FAILED",
            "UNCERTAIN",
        },
        "checksums": checksums,
        "data_summary": {
            "verified_object_count": data_counts.get("verified_object_count"),
            "total_measurements": data_counts.get("total_measurements"),
        },
        "databricks": {
            "job_id": (daily_handoff.JOB_ID if handoff is not None else None),
            "run_id": run_id,
            "terminal_status": (
                monitoring["databricks_ledger_status"]
                if monitoring is not None
                else None
            ),
        },
        "resource_usage": {
            "openaq_api_requests": openaq_requests,
            "supabase_cloud_requests": supabase_requests,
            "databricks_submission_requests": (submission_requests),
            "databricks_monitor_requests": (monitoring_requests),
            "known_cloud_requests": known_requests,
            "total_cloud_requests": (known_requests if accounting_complete else None),
            "request_accounting_complete": (accounting_complete),
            "provider_usage_independently_verified": False,
        },
        "stages": stages,
        "completed_stage_count": len(stages),
        "required_stage_count": len(required_stages),
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_cancellation_enabled": False,
        "production_enabled": False,
    }


def persist_final_execution_report(
    report,
    *,
    report_dir=END_TO_END_RUN_DIR,
):
    """Publish a complete report without overwriting."""

    require(
        isinstance(report, dict),
        "Invalid final execution report.",
    )

    require(
        type(report.get("schema_version")) is int
        and report["schema_version"] == SCHEMA_VERSION,
        "Unsupported final report schema.",
    )

    require(
        report.get("report_type") == "end_to_end_pipeline_execution",
        "Unexpected final report type.",
    )

    execution_id = report.get("execution_id")

    require(
        isinstance(execution_id, str)
        and len(execution_id) == 32
        and all(character in "0123456789abcdef" for character in execution_id),
        "Invalid report execution ID.",
    )

    for field in (
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "automatic_cancellation_enabled",
        "production_enabled",
    ):
        require(
            report.get(field) is False,
            f"Unsafe final report flag: {field}.",
        )

    report_dir = Path(report_dir)

    require(
        report_dir.is_absolute(),
        "Report directory must be absolute.",
    )

    require(
        ".." not in report_dir.parts,
        "Invalid report directory.",
    )

    for ancestor in (
        report_dir,
        *report_dir.parents,
    ):
        require(
            not ancestor.is_symlink(),
            "Symbolic report directory prohibited.",
        )

    # Serialize before making filesystem changes.

    payload = (
        json.dumps(
            report,
            ensure_ascii=False,
            sort_keys=True,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")

    report_dir.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    path = report_dir / f"{execution_id}.json"

    require(
        not path.exists() and not path.is_symlink(),
        "Final execution report already exists.",
    )

    temporary_path = report_dir / (f".{execution_id}.{uuid.uuid4().hex}.tmp")

    descriptor = os.open(
        temporary_path,
        os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
        0o600,
    )

    try:

        with os.fdopen(descriptor, "wb") as stream:

            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())

        # Atomic publication without replacement.

        os.link(
            temporary_path,
            path,
        )

    finally:

        temporary_path.unlink(missing_ok=True)

    directory_descriptor = os.open(
        report_dir,
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
    )

    try:

        os.fsync(directory_descriptor)

    finally:

        os.close(directory_descriptor)

    return path


# ============================================================
# OUTER END-TO-END ORCHESTRATION
# ============================================================


EXECUTION_MODE_STAGES = {
    "dry_run": (),
    "extraction_only": ("extraction",),
    "extraction_and_ingestion": (
        "extraction",
        "supabase_ingestion",
    ),
    "end_to_end": (
        "extraction",
        "supabase_ingestion",
        "databricks_handoff",
        "databricks_submission",
        "databricks_monitoring",
    ),
}


def get_execution_stages(mode):
    """Return the ordered stages permitted by an execution mode."""

    validate_execution_mode(mode)

    return EXECUTION_MODE_STAGES[mode]


def validate_execution_approvals(
    mode,
    *,
    expected_plan_sha256=None,
    expected_request_sha256=None,
    expected_report_sha256=None,
):
    """Validate independent approvals before execution."""

    validate_execution_mode(mode)

    approvals = {
        "expected_plan_sha256": expected_plan_sha256,
        "expected_request_sha256": expected_request_sha256,
        "expected_report_sha256": expected_report_sha256,
    }

    required = {
        "dry_run": frozenset(),
        "extraction_only": frozenset(),
        "extraction_and_ingestion": frozenset(
            {
                "expected_plan_sha256",
            }
        ),
        "end_to_end": frozenset(
            {
                "expected_plan_sha256",
                "expected_request_sha256",
                "expected_report_sha256",
            }
        ),
    }[mode]

    for name, value in approvals.items():

        if name in required:

            require(
                value is not None,
                f"Missing required approval: {name}",
            )

            validate_sha256(value)

        else:

            require(
                value is None,
                f"Unexpected approval for execution mode: {name}",
            )

    return approvals


# ============================================================
# MAIN END-TO-END PIPELINE EXECUTION
# ============================================================run_end_to_end_pipeline(


def run_end_to_end_pipeline(
    registry_dir,
    extraction_date=None,
    min_coverage=DEFAULT_MIN_COVERAGE,
    *,
    mode="dry_run",
    authorize_openaq=False,
    authorize_supabase=False,
    authorize_databricks=False,
    expected_plan_sha256=None,
    expected_request_sha256=None,
    expected_report_sha256=None,
    authorize_telegram=False,
):
    """Coordinate independently authorized pipeline stages."""

    from pipeline_lock import acquire_pipeline_lock
    from notifications import lifecycle

    # --------------------------------------------------------
    # VALIDATE EXECUTION CONFIGURATION
    # --------------------------------------------------------

    mode = validate_execution_mode(mode)

    extraction_date = resolve_extraction_date(extraction_date)

    min_coverage = validate_coverage_threshold(min_coverage)

    registry_dir = Path(registry_dir).resolve()

    require(
        registry_dir.is_dir(),
        "Registry directory does not exist.",
    )

    required_stages = get_execution_stages(mode)

    approvals = validate_execution_approvals(
        mode,
        expected_plan_sha256=expected_plan_sha256,
        expected_request_sha256=expected_request_sha256,
        expected_report_sha256=expected_report_sha256,
    )

    authorizations = {
        "authorize_openaq": authorize_openaq,
        "authorize_supabase": authorize_supabase,
        "authorize_databricks": authorize_databricks,
    }

    validate_authorizations(
        mode,
        **authorizations,
    )

    # --------------------------------------------------------
    # READ-ONLY DRY RUN
    # --------------------------------------------------------

    if mode == "dry_run":

        return prepare_execution_plan(
            registry_dir=registry_dir,
            extraction_date=extraction_date,
            min_coverage=min_coverage,
        )

    # --------------------------------------------------------
    # EXCLUSIVE OUTER EXECUTION LOCK
    # --------------------------------------------------------

    with acquire_pipeline_lock(
        lock_path=END_TO_END_LOCK_PATH,
        extraction_date=extraction_date,
    ):

        # Persistent pipeline pause protection.
        require_pipeline_unpaused()

        started_at_utc = utc_now()

        stage_results = {}

        # Recheck authorization after acquiring the lock.
        validate_authorizations(
            mode,
            **authorizations,
        )

        # ----------------------------------------------------
        # DOWNSTREAM APPROVAL PREFLIGHT
        # ----------------------------------------------------

        if mode in {
            "extraction_and_ingestion",
            "end_to_end",
        }:

            candidate = prepare_execution_plan(
                registry_dir=registry_dir,
                extraction_date=extraction_date,
                min_coverage=min_coverage,
            )

            require(
                candidate["extraction_action"] == "REUSE_VALIDATED_EXTRACTION",
                "Validated extraction is required before "
                "downstream execution. Run extraction_only "
                "and independently approve the ingestion plan.",
            )

            require(
                candidate["ingestion_plan_sha256"] == expected_plan_sha256,
                "Approved ingestion plan checksum mismatch.",
            )

            require(
                candidate["supabase_status"] in {"NOT_REGISTERED", "COMPLETED"},
                "Supabase execution requires manual review.",
            )

            require(
                candidate["databricks_status"] in {"NOT_REGISTERED", "COMPLETED"},
                "Databricks execution requires manual review.",
            )

            if mode == "end_to_end":

                require(
                    candidate["supabase_status"] == "COMPLETED",
                    "Completed ingestion is required before "
                    "end-to-end execution. Independently "
                    "approve the report and job request.",
                )

        # ----------------------------------------------------
        # GUARDED EXECUTION CONTEXT
        # ----------------------------------------------------

        lifecycle.safe_notify(
            lifecycle.notify_pipeline_started,
            authorized=authorize_telegram,
        )

        execution_context = {
            "stage_results": stage_results,
            "extraction_date": extraction_date,
            "started_at_utc": started_at_utc,
            "execution_mode": mode,
            "authorize_telegram": authorize_telegram,
        }

        # ----------------------------------------------------
        # STAGE 1: EXTRACTION
        # ----------------------------------------------------

        execute_guarded_stage(
            "extraction",
            lambda: execute_extraction_stage(
                registry_dir=registry_dir,
                extraction_date=extraction_date,
                min_coverage=min_coverage,
                mode=mode,
                **authorizations,
            ),
            **execution_context,
        )

        # ----------------------------------------------------
        # STAGE 2: SUPABASE INGESTION
        # ----------------------------------------------------

        if "supabase_ingestion" in required_stages:

            execute_guarded_stage(
                "supabase_ingestion",
                lambda: execute_ingestion_stage(
                    stage_results["extraction"],
                    expected_plan_sha256=(approvals["expected_plan_sha256"]),
                    authorize_supabase=authorize_supabase,
                ),
                **execution_context,
            )

        # ----------------------------------------------------
        # STAGE 3: DATABRICKS HANDOFF
        # ----------------------------------------------------

        if "databricks_handoff" in required_stages:

            execute_guarded_stage(
                "databricks_handoff",
                lambda: prepare_databricks_stage(
                    stage_results["supabase_ingestion"],
                    expected_plan_sha256=(approvals["expected_plan_sha256"]),
                    authorize_databricks=authorize_databricks,
                ),
                **execution_context,
            )

        # ----------------------------------------------------
        # STAGE 4: DATABRICKS SUBMISSION
        # ----------------------------------------------------

        if "databricks_submission" in required_stages:

            execute_guarded_stage(
                "databricks_submission",
                lambda: execute_databricks_submission_stage(
                    stage_results["databricks_handoff"],
                    **approvals,
                    authorize_databricks=authorize_databricks,
                ),
                **execution_context,
            )

        # ----------------------------------------------------
        # STAGE 5: DATABRICKS MONITORING
        # ----------------------------------------------------

        if "databricks_monitoring" in required_stages:

            execute_guarded_stage(
                "databricks_monitoring",
                lambda: execute_databricks_monitoring_stage(
                    stage_results["databricks_submission"],
                    **approvals,
                    authorize_databricks=authorize_databricks,
                ),
                **execution_context,
            )

        # ----------------------------------------------------
        # FINAL EXECUTION REPORT
        # ----------------------------------------------------

        completed_at_utc = utc_now()

        report = build_final_execution_report(
            extraction_date=extraction_date,
            started_at_utc=started_at_utc,
            completed_at_utc=completed_at_utc,
            stage_results=stage_results,
            execution_mode=mode,
        )

        report_path = persist_final_execution_report(report)

        lifecycle.safe_notify(
            lifecycle.notify_final_report,
            report,
            authorized=authorize_telegram,
        )

        return {
            "schema_version": SCHEMA_VERSION,
            "execution_mode": mode,
            "status": report["status"],
            "date_utc": extraction_date,
            "date_scope": build_date_scope(extraction_date),
            "execution_id": report["execution_id"],
            "report_path": str(report_path),
            "report": report,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
            "production_enabled": False,
        }


# ============================================================
# GUARDED STAGE EXECUTION AND FAILURE REPORTING
# ============================================================


def persist_interrupted_execution_report(
    *,
    extraction_date,
    started_at_utc,
    stage_results,
    execution_mode,
    failure_stage,
    failure_code,
):
    """Persist known execution evidence without inventing usage."""

    report = build_final_execution_report(
        extraction_date=extraction_date,
        started_at_utc=started_at_utc,
        completed_at_utc=utc_now(),
        stage_results=stage_results,
        execution_mode=execution_mode,
        failure_stage=failure_stage,
        failure_code=failure_code,
    )

    return persist_final_execution_report(report)


def execute_guarded_stage(
    stage_name,
    operation,
    *,
    stage_results,
    extraction_date,
    started_at_utc,
    execution_mode,
    authorize_telegram=False,
):
    """Execute one stage and preserve evidence on interruption."""

    from notifications import lifecycle

    required_stages = get_execution_stages(execution_mode)

    completed_stages = tuple(stage_results)

    require(
        len(completed_stages) < len(required_stages),
        "No remaining execution stages.",
    )

    require(
        completed_stages == required_stages[: len(completed_stages)],
        "Invalid completed stage sequence.",
    )

    require(
        stage_name == required_stages[len(completed_stages)],
        "Unexpected execution stage.",
    )

    require(
        callable(operation),
        "Stage operation must be callable.",
    )

    lifecycle.safe_notify(
        lifecycle.notify_stage_started,
        stage_name,
        authorized=authorize_telegram,
    )

    try:

        result = operation()

    except BaseException as error:

        if isinstance(
            error,
            (KeyboardInterrupt, SystemExit),
        ):

            failure_code = "EXECUTION_INTERRUPTED"

        else:

            failure_code = "EXECUTION_UNCERTAIN"

        try:

            report_path = persist_interrupted_execution_report(
                extraction_date=extraction_date,
                started_at_utc=started_at_utc,
                stage_results=stage_results,
                execution_mode=execution_mode,
                failure_stage=stage_name,
                failure_code=failure_code,
            )

        except Exception:

            # Preserve the original execution exception.
            # Never retry report persistence automatically.
            error.add_note(
                "Automatic failure report persistence failed. "
                "Manual review is required. Do not retry "
                "or resume automatically."
            )

        else:

            error.add_note(f"Execution report: {report_path}")

            error.add_note(
                "Manual review is required. " "Automatic retry and resume are disabled."
            )

        lifecycle.safe_notify(
            lifecycle.notify_stage_exception,
            stage_name,
            failure_code,
            authorized=authorize_telegram,
        )

        raise

    stage_results[stage_name] = result

    lifecycle.safe_notify(
        lifecycle.notify_stage_result,
        stage_name,
        result,
        authorized=authorize_telegram,
    )

    return result
