"""Offline validation and preparation of daily Databricks job handoffs."""

from __future__ import annotations

import os
import re
from datetime import datetime, timezone
from pathlib import Path
from databricks_integration import notebook_approvals as approvals

from supabase_integration import daily_ingestion as planner
from supabase_integration.daily_ingestion_ledger import (
    DailyIngestionLedger,
    validate_plan,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

JOB_ID = 295409441281973
AUTH_PROFILE = "air-quality-pipeline"

AUTHORIZATION_ENV = "DATABRICKS_DAILY_HANDOFF_ENABLED"

REPORT_DIRECTORY = Path("data/metadata/supabase_daily_ingestion_reports")

LEDGER_RELATIVE_PATH = Path(
    "data/metadata/supabase_daily_ingestion_ledger/usage.sqlite3"
)

MAX_REPORT_BYTES = 2_000_000
MAX_PARAMETER_BYTES = 10_000
MAX_REQUEST_BYTES = 16_000

EXPECTED_OBJECT_COUNT = 10

SHA256_PATTERN = re.compile(r"[0-9a-f]{64}")

EXPECTED_REPORT_FIELDS = frozenset(
    {
        "schema_version",
        "status",
        "execution_mode",
        "date_scope",
        "plan_sha256",
        "extraction_run_id",
        "live_run_id",
        "started_at_utc",
        "completed_at_utc",
        "failure_code",
        "ledger",
        "automatic_retry_enabled",
        "production_enabled",
        "databricks_ingestion_eligible",
    }
)


class DailyHandoffError(RuntimeError):
    """Raised when a daily Databricks handoff cannot be trusted."""


def require(condition, message):
    """Reject invalid or incomplete handoff evidence."""

    if not condition:
        raise DailyHandoffError(message)


def authorize(authorized):
    """Require explicit caller and environment authorization."""

    require(
        authorized is True,
        "Explicit Databricks handoff authorization required.",
    )

    require(
        os.environ.get(AUTHORIZATION_ENV) == "true",
        "Databricks handoff environment authorization required.",
    )


def validate_checksum(value):
    """Require a canonical lowercase SHA-256 checksum."""

    require(
        isinstance(value, str) and SHA256_PATTERN.fullmatch(value) is not None,
        "Invalid SHA-256 checksum.",
    )

    return value


def parse_utc_timestamp(value):
    """Validate an explicitly UTC-aware timestamp."""

    require(
        isinstance(value, str) and bool(value),
        "Invalid report timestamp.",
    )

    try:
        timestamp = datetime.fromisoformat(value)

    except ValueError:
        raise DailyHandoffError("Invalid report timestamp.") from None

    require(
        timestamp.tzinfo is not None
        and timestamp.utcoffset() == timezone.utc.utcoffset(None),
        "Report timestamp must use UTC.",
    )

    return timestamp


def validate_batch_state(batch, plan, checksum):
    """Verify completion and the exact verified object inventory."""

    require(
        isinstance(batch, dict),
        "Missing or invalid ledger batch.",
    )

    require(
        batch.get("plan_sha256") == checksum,
        "Ledger plan checksum mismatch.",
    )

    require(
        batch.get("status") == "COMPLETED",
        "Supabase batch is not completed.",
    )

    owner = batch.get("owner")

    require(
        isinstance(owner, str) and re.fullmatch(r"[0-9a-f]{32}", owner) is not None,
        "Invalid ledger execution owner.",
    )

    objects = plan["objects"]

    require(
        len(objects) == EXPECTED_OBJECT_COUNT,
        "Unexpected plan object count.",
    )

    expected_keys = {obj["key"] for obj in objects}

    require(
        len(expected_keys) == EXPECTED_OBJECT_COUNT,
        "Duplicate object keys in plan.",
    )

    states = batch.get("object_states")

    require(
        isinstance(states, dict),
        "Missing ledger object states.",
    )

    require(
        set(states) == expected_keys,
        "Ledger object inventory mismatch.",
    )

    require(
        all(state == "VERIFIED" for state in states.values()),
        "Not all Supabase objects are verified.",
    )

    parse_utc_timestamp(batch.get("created"))

    return batch


def validate_ledger_snapshot(snapshot, plan, checksum):
    """Reject unresolved executions and verify the target batch."""

    require(
        isinstance(snapshot, dict),
        "Invalid ledger snapshot.",
    )

    require(
        snapshot.get("automatic_resume_enabled") is False,
        "Automatic ledger resume must remain disabled.",
    )

    batches = snapshot.get("batches")

    require(
        isinstance(batches, dict),
        "Missing ledger batches.",
    )

    for batch in batches.values():

        require(
            isinstance(batch, dict),
            "Invalid ledger batch structure.",
        )

        require(
            batch.get("status")
            in {
                "AVAILABLE",
                "IN_PROGRESS",
                "FAILED",
                "COMPLETED",
            },
            "Unknown ledger batch status.",
        )

        require(
            batch["status"] not in {"IN_PROGRESS", "FAILED"},
            "Unresolved Supabase execution blocks handoff.",
        )

    scope = plan["date_scope"]

    require(
        scope in batches,
        "Daily batch is not registered in the ledger.",
    )

    return validate_batch_state(
        batches[scope],
        plan,
        checksum,
    )


def load_execution_report(root, plan):
    """Read the original bounded execution report safely."""

    report_path = root / REPORT_DIRECTORY / f"{plan['measurement_date_utc']}.json"

    report, report_checksum = planner.read_json_file(
        root,
        report_path,
        limit=MAX_REPORT_BYTES,
    )

    validate_checksum(report_checksum)

    return report, report_checksum, report_path


def validate_execution_report(
    report,
    plan,
    checksum,
    current_batch,
):
    """Verify original successful execution evidence."""

    require(
        isinstance(report, dict),
        "Invalid execution report.",
    )

    require(
        set(report) == EXPECTED_REPORT_FIELDS,
        "Unexpected execution report schema.",
    )

    require(
        type(report["schema_version"]) is int and report["schema_version"] == 1,
        "Unsupported execution report schema.",
    )

    require(
        report["execution_mode"] == "controlled_daily_cloud_ingestion",
        "Only original execution reports are accepted.",
    )

    require(
        report["status"] == "success",
        "Supabase execution was not successful.",
    )

    require(
        report["failure_code"] is None,
        "Execution report contains a failure.",
    )

    require(
        report["databricks_ingestion_eligible"] is True,
        "Execution report does not permit Databricks ingestion.",
    )

    require(
        report["automatic_retry_enabled"] is False,
        "Automatic retries must remain disabled.",
    )

    require(
        report["production_enabled"] is False,
        "Unexpected production execution authorization.",
    )

    for field in (
        "date_scope",
        "extraction_run_id",
        "live_run_id",
    ):
        require(
            report[field] == plan[field],
            f"Execution report {field} mismatch.",
        )

    require(
        report["plan_sha256"] == checksum,
        "Execution report plan checksum mismatch.",
    )

    started = parse_utc_timestamp(report["started_at_utc"])

    completed = parse_utc_timestamp(report["completed_at_utc"])

    created = parse_utc_timestamp(current_batch["created"])

    require(
        started <= completed <= datetime.now(timezone.utc),
        "Invalid execution report chronology.",
    )

    require(
        created <= completed,
        "Execution report predates ledger registration.",
    )

    report_batch = validate_ledger_snapshot(
        report["ledger"],
        plan,
        checksum,
    )

    require(
        planner.canonical(report_batch) == planner.canonical(current_batch),
        "Report and persistent ledger batch evidence differ.",
    )


def build_job_request(plan, checksum, *, execution_approvals=None):
    """Construct a bounded, deterministic Jobs API request."""

    validate_checksum(checksum)

    require(
        planner.plan_sha256(plan) == checksum,
        "Job request plan checksum mismatch.",
    )

    canonical_plan = planner.canonical(plan).decode("utf-8")

    parameters = {
        "measurement_date_utc": plan["measurement_date_utc"],
        "date_scope": plan["date_scope"],
        "plan_sha256": checksum,
        "daily_ingestion_plan": canonical_plan,
    }

    if execution_approvals is not None:
        try:
            approvals.parse_bundle(execution_approvals, plan, checksum)
        except approvals.ApprovalError:
            raise DailyHandoffError("Invalid signed approval envelope.") from None
        parameters[approvals.PARAMETER] = execution_approvals

    for value in parameters.values():

        require(
            isinstance(value, str)
            and 0 < len(value.encode("utf-8")) <= MAX_PARAMETER_BYTES,
            "Databricks parameter exceeds local size limit.",
        )

    request = {
        "job_id": JOB_ID,
        "idempotency_token": checksum,
        "job_parameters": parameters,
    }

    require(
        len(planner.canonical(request)) <= MAX_REQUEST_BYTES,
        "Databricks request exceeds local size limit.",
    )

    return request


def prepare_daily_handoff(
    live_manifest,
    *,
    expected_plan_sha256,
    authorized=False,
    project_root=PROJECT_ROOT,
    execution_approvals=None,
):
    """Prepare a validated handoff without executing a cloud operation."""

    authorize(authorized)

    checksum = validate_checksum(expected_plan_sha256)

    root = Path(project_root).absolute()

    require(
        root.is_dir() and not any(path.is_symlink() for path in (root, *root.parents)),
        "Unsafe project root.",
    )

    plan, _prepared_objects = planner.prepare_daily_batch(
        live_manifest,
        project_root=root,
    )

    plan = validate_plan(plan)

    require(
        planner.plan_sha256(plan) == checksum,
        "Reconstructed plan checksum mismatch.",
    )

    require(
        plan["historical_pilot_date"] is False
        and plan["measurement_date_utc"] not in planner.HISTORICAL_PILOT_DATES,
        "Historical pilot batches cannot be submitted.",
    )

    require(
        plan["execution_authorized"] is False and plan["production_enabled"] is False,
        "Unexpected ingestion plan authorization.",
    )

    ledger_path = root / LEDGER_RELATIVE_PATH

    require(
        not any(path.is_symlink() for path in (ledger_path, *ledger_path.parents)),
        "Unsafe persistent ledger path.",
    )

    ledger = DailyIngestionLedger(ledger_path)

    snapshot = ledger.snapshot()

    current_batch = validate_ledger_snapshot(
        snapshot,
        plan,
        checksum,
    )

    report, report_checksum, report_path = load_execution_report(root, plan)

    validate_execution_report(
        report,
        plan,
        checksum,
        current_batch,
    )

    request = build_job_request(
        plan,
        checksum,
        **({"execution_approvals": execution_approvals} if execution_approvals is not None else {}),
    )
    if execution_approvals is not None:
        approvals.verify(execution_approvals, plan, checksum)

    # Recheck authorization immediately before returning.
    authorize(authorized)

    return {
        "schema_version": 1,
        "status": "validated",
        "execution_mode": "offline_databricks_handoff",
        "job_id": JOB_ID,
        "auth_profile": AUTH_PROFILE,
        "date_scope": plan["date_scope"],
        "measurement_date_utc": plan["measurement_date_utc"],
        "plan_sha256": checksum,
        "report_sha256": report_checksum,
        "report_path": str(report_path.relative_to(root)),
        "extraction_run_id": plan["extraction_run_id"],
        "live_run_id": plan["live_run_id"],
        "verified_object_count": EXPECTED_OBJECT_COUNT,
        "total_measurements": plan["total_measurements"],
        "request_sha256": planner.sha256(planner.canonical(request)),
        "request_size_bytes": len(planner.canonical(request)),
        "request": request,
        "cloud_requests_made": 0,
        "automatic_retry_enabled": False,
        "job_submission_authorized": False,
        "production_enabled": False,
    }
