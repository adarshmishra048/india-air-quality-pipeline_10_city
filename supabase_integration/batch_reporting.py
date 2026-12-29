"""Durable, credential-free reporting for controlled batch ingestion."""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

from supabase_integration.batch_ingestion import (
    EXPECTED_PLAN_SHA256,
    require,
)

from supabase_integration.batch_ingestion_ledger import (
    EXTRACTION_RUN_ID,
    batch_plan_sha256,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

REPORT_DIRECTORY = (
    PROJECT_ROOT / "data" / "metadata" / "supabase_batch_ingestion_reports"
)

REPORT_PATH = REPORT_DIRECTORY / f"{EXTRACTION_RUN_ID}.json"

ALLOWED_FAILURE_CODES = frozenset(
    {
        "CLIENT_INITIALIZATION_FAILED",
        "UPLOAD_FAILED",
        "DOWNLOAD_VERIFICATION_FAILED",
        "AUTHORIZATION_FAILED",
        "LEDGER_FINALIZATION_FAILED",
        "EXECUTION_INTERRUPTED",
        "UNEXPECTED_EXECUTION_FAILURE",
    }
)


def utc_now():
    """Return an offset-aware UTC timestamp."""

    return datetime.now(timezone.utc).isoformat()


def validate_timestamp(value):
    """Require a valid UTC timestamp."""

    require(
        isinstance(value, str),
        "Invalid report timestamp.",
    )

    parsed = datetime.fromisoformat(value)

    require(
        parsed.tzinfo is not None
        and parsed.utcoffset() == timezone.utc.utcoffset(None),
        "Report timestamp must use UTC.",
    )

    return parsed


def build_execution_report(
    *,
    plan,
    snapshot,
    started_at_utc,
    completed_at_utc,
    status,
    failure_code=None,
    cleanup_failed=False,
):
    """Build a credential-free execution report."""

    require(
        batch_plan_sha256(plan) == EXPECTED_PLAN_SHA256,
        "Unexpected report plan fingerprint.",
    )

    require(
        status in {"success", "failed", "uncertain"},
        "Invalid execution report status.",
    )

    require(
        type(cleanup_failed) is bool,
        "Invalid cleanup status.",
    )

    started = validate_timestamp(started_at_utc)
    completed = validate_timestamp(completed_at_utc)

    require(
        completed >= started,
        "Invalid execution timestamp order.",
    )

    if status == "success":
        require(
            failure_code is None,
            "Successful execution cannot contain a failure code.",
        )
    else:
        require(
            failure_code in ALLOWED_FAILURE_CODES,
            "Invalid execution failure code.",
        )

    ledger_summary = None
    object_states = {}

    if snapshot is not None:
        require(
            isinstance(snapshot, dict),
            "Invalid ledger snapshot.",
        )

        require(
            snapshot["plan_sha256"] == EXPECTED_PLAN_SHA256,
            "Unexpected ledger fingerprint.",
        )

        object_states = snapshot["object_states"]

        require(
            isinstance(object_states, dict),
            "Invalid ledger object states.",
        )

        expected_keys = {item["key"] for item in plan["objects"]}

        require(
            set(object_states) == expected_keys,
            "Ledger object inventory mismatch.",
        )

        ledger_summary = {
            field: snapshot[field]
            for field in (
                "plan_sha256",
                "status",
                "execution_id",
                "upload_attempts_reserved",
                "download_attempts_reserved",
                "cloud_requests_reserved",
                "upload_bytes_reserved",
                "download_read_bytes_reserved",
                "remaining_upload_attempts",
                "remaining_download_attempts",
                "remaining_cloud_requests",
                "verified_objects",
                "event_count",
                "execution_claim_available",
                "automatic_resume_enabled",
            )
        }

    if status == "success":
        require(
            ledger_summary is not None,
            "Successful execution requires ledger evidence.",
        )

        require(
            ledger_summary["status"] == "COMPLETED",
            "Successful execution requires a completed ledger.",
        )

        require(
            ledger_summary["verified_objects"] == len(plan["objects"]),
            "Incomplete object verification.",
        )

        require(
            all(state == "VERIFIED" for state in object_states.values()),
            "Unverified object detected.",
        )

        require(
            ledger_summary["remaining_cloud_requests"] == 0,
            "Unexpected remaining request allowance.",
        )

    elif status == "failed":
        require(
            ledger_summary is not None and ledger_summary["status"] == "FAILED",
            "Failed execution requires a failed ledger.",
        )

    inventory = []

    for item in plan["objects"]:
        state = object_states.get(item["key"], "UNKNOWN")

        inventory.append(
            {
                "city_id": item["city_id"],
                "location_id": item["location_id"],
                "sensor_id": item["sensor_id"],
                "page_number": item["page_number"],
                "object_key": item["key"],
                "measurement_count": item["measurement_count"],
                "original_size_bytes": item["original_size_bytes"],
                "compressed_size_bytes": item["compressed_size_bytes"],
                "original_sha256": item["original_sha256"],
                "compressed_sha256": item["compressed_sha256"],
                "ledger_state": state,
                "verified": state == "VERIFIED",
            }
        )

    return {
        "schema_version": 1,
        "report_type": "supabase_batch_ingestion",
        "execution_mode": "controlled_cloud_batch",
        "status": status,
        "failure_code": failure_code,
        "cleanup_failed": cleanup_failed,
        "started_at_utc": started_at_utc,
        "completed_at_utc": completed_at_utc,
        "elapsed_seconds": round((completed - started).total_seconds(), 6),
        "provider": "supabase",
        "bucket": plan["bucket"],
        "extraction_run_id": plan["extraction_run_id"],
        "measurement_date_utc": plan["measurement_date_utc"],
        "parameter": plan["parameter"],
        "unit": plan["unit"],
        "plan_sha256": EXPECTED_PLAN_SHA256,
        "extraction_manifest_sha256": (plan["extraction_manifest_sha256"]),
        "processing_manifest_sha256": (plan["processing_manifest_sha256"]),
        "summary": {
            "planned_objects": len(inventory),
            "verified_objects": sum(item["verified"] for item in inventory),
            "planned_measurements": plan["total_measurements"],
            "verified_measurements": sum(
                item["measurement_count"] for item in inventory if item["verified"]
            ),
            "original_size_bytes": plan["total_original_bytes"],
            "compressed_size_bytes": sum(
                item["compressed_size_bytes"] for item in inventory
            ),
        },
        "ledger": ledger_summary,
        "objects": inventory,
        "databricks_ingestion_eligible": (status == "success" and not cleanup_failed),
        "production_enabled": False,
        "automatic_retry_enabled": False,
        "overwrite_enabled": False,
        "delete_enabled": False,
        "provider_usage_independently_verified": False,
    }


def write_execution_report(report, *, path=REPORT_PATH):
    """Persist a report without replacing an existing report.

    Publish the completed file using an exclusive hard link.
    """

    require(
        isinstance(report, dict),
        "Invalid execution report.",
    )

    require(
        report.get("plan_sha256") == EXPECTED_PLAN_SHA256,
        "Unexpected report fingerprint.",
    )

    require(
        report.get("extraction_run_id") == EXTRACTION_RUN_ID,
        "Unexpected report extraction run.",
    )

    path = Path(path)

    require(
        path.is_absolute(),
        "Report path must be absolute.",
    )

    require(
        ".." not in path.parts,
        "Invalid report path.",
    )

    for ancestor in path.parents:
        require(
            not ancestor.is_symlink(),
            "Symbolic report directory prohibited.",
        )

    path.parent.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    require(
        not path.exists() and not path.is_symlink(),
        "Execution report already exists.",
    )

    payload = (
        json.dumps(
            report,
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
        + "\n"
    ).encode("utf-8")

    temporary_path = path.with_name(f".{path.name}.{os.urandom(12).hex()}.tmp")

    flags = os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW

    descriptor = os.open(
        temporary_path,
        flags,
        0o600,
    )

    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())

        # Unlike os.replace(), os.link() refuses to
        # replace an existing destination.
        os.link(temporary_path, path)

    finally:
        temporary_path.unlink(missing_ok=True)

    directory_descriptor = os.open(
        path.parent,
        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
    )

    try:
        os.fsync(directory_descriptor)
    finally:
        os.close(directory_descriptor)

    return path
