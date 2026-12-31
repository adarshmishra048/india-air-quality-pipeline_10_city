"""Guarded daily pipeline scheduling integration."""

from __future__ import annotations

import os
import re

from datetime import date, datetime, timezone
from pathlib import Path

import end_to_end_pipeline_orchestrator as orchestrator

from notifications import pipeline_control as pc
from notifications import scheduler as s
from notifications import scheduler_ledger as ledger

PROJECT_ROOT = Path(__file__).resolve().parents[1]

REGISTRY_ROOT = PROJECT_ROOT / "data/discovery/refreshed_pilot_registries"

LIVE_SCHEDULED_PIPELINE_READY = False

LIVE_RESOURCE_ENFORCEMENT_READY = False

AUTHORIZATION_ENV = "PIPELINE_SCHEDULED_EXECUTION_ENABLED"

REGISTRY_ENV = "PIPELINE_SCHEDULED_REGISTRY_DIRECTORY"

SCHEMA_VERSION = 1

MIN_COVERAGE = 75.0

REGISTRY_NAME_PATTERN = re.compile(r"\d{8}T\d{12}Z_[a-f0-9]{12}")

REQUIRED_REGISTRY_FILES = (
    "cities.json",
    "locations.json",
    "sensors.json",
    "manifest.json",
)


class ScheduledPipelineError(RuntimeError):
    """Invalid scheduled pipeline operation."""


def require(condition, message):

    if not condition:
        raise ScheduledPipelineError(message)


def utc_now():

    return datetime.now(timezone.utc)


def scheduled_pipeline_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_SCHEDULED_PIPELINE_READY is True
        and LIVE_RESOURCE_ENFORCEMENT_READY is True
        and s.LIVE_SCHEDULER_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and ledger.ledger_authorized(authorized=True)
    )


def validate_measurement_date(value):

    require(
        type(value) is str,
        "Invalid measurement date type.",
    )

    try:

        parsed = date.fromisoformat(value)

    except ValueError as exc:

        raise ScheduledPipelineError("Invalid measurement date.") from exc

    require(
        parsed.isoformat() == value,
        "Noncanonical measurement date.",
    )

    require(
        parsed < utc_now().date(),
        "Measurement date must be completed.",
    )

    return value


def resolve_registry_directory():

    configured = os.environ.get(REGISTRY_ENV)

    require(
        type(configured) is str
        and bool(configured)
        and configured == configured.strip(),
        "Explicit registry configuration required.",
    )

    candidate = Path(configured)

    require(
        candidate.is_absolute(),
        "Registry path must be absolute.",
    )

    root = REGISTRY_ROOT.resolve(strict=True)

    require(
        root == REGISTRY_ROOT,
        "Symbolic registry root prohibited.",
    )

    resolved = candidate.resolve(strict=True)

    require(
        candidate == resolved,
        "Symbolic or noncanonical registry path prohibited.",
    )

    require(
        resolved.parent == root,
        "Registry outside approved directory.",
    )

    require(
        REGISTRY_NAME_PATTERN.fullmatch(resolved.name) is not None,
        "Invalid registry directory name.",
    )

    require(
        resolved.is_dir(),
        "Registry directory unavailable.",
    )

    for filename in REQUIRED_REGISTRY_FILES:

        artifact = resolved / filename

        require(
            not artifact.is_symlink() and artifact.is_file(),
            f"Invalid registry artifact: {filename}",
        )

    return resolved


def validate_scheduled_task(task):

    require(
        type(task) is s.ScheduledTask,
        "Invalid scheduled task.",
    )

    require(
        task.operation is s.ScheduledOperation.DAILY_PIPELINE,
        "Invalid scheduled operation.",
    )

    require(
        task.requires_unpaused_pipeline is True,
        "Pipeline pause protection required.",
    )

    ledger.validate_task(
        task,
        now=s.utc_now(),
    )

    validate_measurement_date(
        task.measurement_date,
    )

    return task


def build_result(task):

    return {
        "schema_version": SCHEMA_VERSION,
        "slot_id": task.slot_id,
        "measurement_date": task.measurement_date,
        "execution_mode": "extraction_only",
        "status": "BLOCKED",
        "reason": None,
        "started_at_utc": utc_now().isoformat(),
        "completed_at_utc": None,
        "registry_directory": None,
        "execution_result": None,
        "pipeline_invoked": False,
        "manual_review_required": False,
        "independent_ingestion_approval_required": True,
        "independent_databricks_approval_required": True,
        "supabase_authorized": False,
        "databricks_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "automatic_catchup_enabled": False,
        "production_enabled": False,
    }


def finish_result(result, *, status, reason=None):

    result["status"] = status
    result["reason"] = reason

    result["completed_at_utc"] = utc_now().isoformat()

    return result


def prepare_scheduled_pipeline(task):

    validate_scheduled_task(task)

    registry_directory = resolve_registry_directory()

    plan = orchestrator.prepare_execution_plan(
        registry_dir=registry_directory,
        extraction_date=task.measurement_date,
        min_coverage=MIN_COVERAGE,
    )

    require(
        type(plan) is dict,
        "Invalid execution plan.",
    )

    return {
        "registry_directory": str(registry_directory),
        "measurement_date": task.measurement_date,
        "plan": plan,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


def resource_execution_allowed():

    # Fail closed until provider resource enforcement
    # has been implemented and independently verified.
    return False


def execute_scheduled_pipeline(
    task,
    *,
    authorized=False,
):

    require(
        type(task) is s.ScheduledTask,
        "Invalid scheduled task.",
    )

    result = build_result(task)

    if not scheduled_pipeline_authorized(
        authorized=authorized,
    ):

        return finish_result(
            result,
            status="BLOCKED",
            reason="SCHEDULED_EXECUTION_NOT_AUTHORIZED",
        )

    try:

        validate_scheduled_task(task)

        pc.require_pipeline_unpaused()

        if not resource_execution_allowed():

            return finish_result(
                result,
                status="BLOCKED",
                reason="RESOURCE_ENFORCEMENT_BLOCKED",
            )

        preparation = prepare_scheduled_pipeline(task)

        result["registry_directory"] = preparation["registry_directory"]

        if not scheduled_pipeline_authorized(
            authorized=authorized,
        ):

            return finish_result(
                result,
                status="BLOCKED",
                reason="AUTHORIZATION_REVOKED",
            )

        validate_scheduled_task(task)

        pc.require_pipeline_unpaused()

        if not resource_execution_allowed():

            return finish_result(
                result,
                status="BLOCKED",
                reason="RESOURCE_ENFORCEMENT_BLOCKED",
            )

        result["pipeline_invoked"] = True

        execution = orchestrator.run_end_to_end_pipeline(
            registry_dir=preparation["registry_directory"],
            extraction_date=task.measurement_date,
            min_coverage=MIN_COVERAGE,
            mode="extraction_only",
            authorize_openaq=True,
            authorize_supabase=False,
            authorize_databricks=False,
            expected_plan_sha256=None,
            expected_request_sha256=None,
            expected_report_sha256=None,
            authorize_telegram=False,
        )

        require(
            type(execution) is dict,
            "Invalid pipeline execution result.",
        )

        result["execution_result"] = execution

        execution_status = execution.get("status")

        if execution_status == "COMPLETED":

            return finish_result(
                result,
                status="COMPLETED",
                reason="EXTRACTION_COMPLETED_APPROVAL_REQUIRED",
            )

        if execution_status == "FAILED":

            result["manual_review_required"] = True

            return finish_result(
                result,
                status="FAILED",
                reason="EXTRACTION_FAILED",
            )

        result["manual_review_required"] = True

        return finish_result(
            result,
            status="UNCERTAIN",
            reason="EXTRACTION_OUTCOME_REQUIRES_REVIEW",
        )

    except Exception:

        if result["pipeline_invoked"]:

            result["manual_review_required"] = True

            return finish_result(
                result,
                status="UNCERTAIN",
                reason="PIPELINE_EXECUTION_EXCEPTION",
            )

        return finish_result(
            result,
            status="BLOCKED",
            reason="PIPELINE_PREFLIGHT_FAILED",
        )
