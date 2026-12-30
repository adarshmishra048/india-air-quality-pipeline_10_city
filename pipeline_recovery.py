import json

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

# ============================================================
# CONFIGURATION
# ============================================================

LIVE_RUN_DIR = Path("data/metadata/live_pipeline_runs")

DAILY_RUN_DIR = Path("data/metadata/daily_pipeline_runs")

EXTRACTION_DIR = Path("data/metadata/extraction_manifests")

VALID_STATUSES = {
    "success",
    "failed",
    "interrupted",
    "running",
}


# ============================================================
# CUSTOM EXCEPTION
# ============================================================


class PipelineRecoveryError(RuntimeError):
    """Raised when a previous run requires manual recovery."""


# ============================================================
# RUN MANIFEST VALIDATION
# ============================================================


def read_run_manifest(path):

    path = Path(path)

    try:
        with path.open(
            "r",
            encoding="utf-8",
        ) as file:
            manifest = json.load(file)

    except (OSError, ValueError) as error:
        raise PipelineRecoveryError(f"Cannot read run manifest: {path}") from error

    if not isinstance(manifest, dict):
        raise PipelineRecoveryError(f"Invalid manifest structure: {path}")

    run_id = manifest.get("run_id")

    if not isinstance(run_id, str) or not run_id:
        raise PipelineRecoveryError(f"Missing or invalid run ID: {path}")

    date_utc = manifest.get("date_utc")

    try:
        parsed_date = date.fromisoformat(date_utc)

        if parsed_date.isoformat() != date_utc:
            raise ValueError("Non-standard date format.")

    except (ValueError, TypeError) as error:
        raise PipelineRecoveryError(f"Invalid extraction date: {path}") from error

    return manifest


# ============================================================
# PREVIOUS RUN INSPECTION
# ============================================================


def inspect_previous_runs(
    extraction_date,
    *,
    live_run_dir=LIVE_RUN_DIR,
    daily_run_dir=DAILY_RUN_DIR,
):
    """
    Inspect existing live and daily manifests.

    This function is read-only and makes no API requests.
    """

    successful_runs = []
    unresolved_runs = []
    reconciled_runs = []

    directories = (
        ("live", Path(live_run_dir)),
        ("daily", Path(daily_run_dir)),
    )

    for run_type, directory in directories:

        if not directory.exists():
            continue

        if not directory.is_dir():
            raise PipelineRecoveryError(f"Invalid run directory: {directory}")

        for path in sorted(directory.glob("*.json")):

            manifest = read_run_manifest(path)

            if manifest["date_utc"] != extraction_date:
                continue

            status = manifest.get("status")

            record = {
                "run_type": run_type,
                "run_id": manifest["run_id"],
                "manifest_path": str(path),
                "date_utc": manifest["date_utc"],
                "status": status,
                "started_at": manifest.get("started_at"),
                "completed_at": manifest.get("completed_at"),
                "error": manifest.get("error"),
                "extraction_manifest": manifest.get("extraction_manifest"),
                "live_run_manifest": manifest.get("live_run_manifest"),
                "silver_file": manifest.get("silver_file"),
                "gold_file": manifest.get("gold_file"),
            }

            if status == "success":

                successful_runs.append(record)

            else:

                # Only a strictly verified, explicitly approved local receipt
                # can reconcile a failed daily run. All other failures remain blocked.
                if run_type == "daily" and status == "failed":
                    from pipeline_manual_recovery import verified_receipt

                    receipt = verified_receipt(path, live_run_dir)
                    if receipt is not None:
                        record["recovery_reason"] = "approved_zero_request_failure"
                        reconciled_runs.append(record)
                        continue

                record["recovery_reason"] = (
                    "incomplete_or_failed_run"
                    if isinstance(status, str) and status in VALID_STATUSES
                    else "unknown_run_status"
                )

                unresolved_runs.append(record)

    return {
        "date_utc": extraction_date,
        "successful_runs": successful_runs,
        "unresolved_runs": unresolved_runs,
        "successful_count": len(successful_runs),
        "unresolved_count": len(unresolved_runs),
        "recovery_required": bool(unresolved_runs),
        **({"reconciled_runs": reconciled_runs, "reconciled_count": len(reconciled_runs)}
           if reconciled_runs else {}),
    }


# ============================================================
# PREVIOUS RUN RECOVERY SAFETY GUARD
# ============================================================


def ensure_no_unresolved_runs(
    extraction_date,
    *,
    live_run_dir=LIVE_RUN_DIR,
    daily_run_dir=DAILY_RUN_DIR,
):
    """
    Block execution when previous live or daily runs
    require manual recovery.
    """

    report = inspect_previous_runs(
        extraction_date,
        live_run_dir=live_run_dir,
        daily_run_dir=daily_run_dir,
    )

    if report["recovery_required"]:

        details = "\n".join(
            f"- {record['run_type']} | "
            f"{record['status']} | "
            f"{record['manifest_path']}"
            for record in report["unresolved_runs"]
        )

        raise PipelineRecoveryError(
            f"Unresolved previous runs detected for "
            f"{extraction_date}.\n"
            f"{details}\n"
            "Automatic re-extraction is blocked.\n"
            "Manual recovery is required."
        )

    return report


# ============================================================
# EXTRACTION TIMESTAMP VALIDATION
# ============================================================


def parse_extraction_timestamp(value):
    """
    Parse a timezone-aware timestamp and normalize it
    to UTC.
    """

    if not isinstance(value, str):
        raise PipelineRecoveryError(f"Invalid extraction timestamp: {value}")

    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))

    except ValueError as error:
        raise PipelineRecoveryError(f"Invalid extraction timestamp: {value}") from error

    if timestamp.tzinfo is None:
        raise PipelineRecoveryError(f"Timestamp has no timezone: {value}")

    return timestamp.astimezone(timezone.utc)


# ============================================================
# EXTRACTION MANIFEST VALIDATION
# ============================================================


def read_extraction_manifest(path):
    """
    Read and validate the basic structure of an
    extraction manifest.

    Supports legacy and current extraction manifests.
    """

    path = Path(path)

    try:
        with path.open(
            "r",
            encoding="utf-8",
        ) as file:
            manifest = json.load(file)

    except (OSError, ValueError) as error:
        raise PipelineRecoveryError(
            f"Cannot read extraction manifest: {path}"
        ) from error

    if not isinstance(manifest, dict):
        raise PipelineRecoveryError(f"Invalid extraction manifest: {path}")

    run_id = manifest.get("run_id")

    if not isinstance(run_id, str) or not run_id:
        raise PipelineRecoveryError(f"Invalid extraction run ID: {path}")

    records = manifest.get("extractions")

    if not isinstance(records, list) or not records:
        raise PipelineRecoveryError(f"Missing extraction records: {path}")

    total_sensors = manifest.get("total_sensors")

    if type(total_sensors) is not int or total_sensors != len(records):
        raise PipelineRecoveryError(f"Extraction sensor count mismatch: {path}")

    for record in records:

        if not isinstance(record, dict):
            raise PipelineRecoveryError(f"Invalid extraction record: {path}")

    return manifest


# ============================================================
# EXTRACTION WINDOW VALIDATION
# ============================================================


def get_requested_window(extraction_date):
    """
    Convert an extraction date into a complete UTC
    daily window.

    Example:
        2026-12-20T00:00:00Z
        to
        2026-12-21T00:00:00Z
    """

    try:
        parsed_date = date.fromisoformat(extraction_date)

        if parsed_date.isoformat() != extraction_date:
            raise ValueError("Invalid date format.")

    except (ValueError, TypeError) as error:
        raise PipelineRecoveryError(
            f"Invalid extraction date: {extraction_date}"
        ) from error

    start = datetime.combine(
        parsed_date,
        datetime.min.time(),
        tzinfo=timezone.utc,
    )

    end = start + timedelta(days=1)

    return start, end


# ============================================================
# EXTRACTION HISTORY INSPECTION
# ============================================================


def inspect_extraction_history(
    extraction_date,
    *,
    extraction_dir=EXTRACTION_DIR,
    validated_extraction_manifest=None,
    parameter="pm25",
):
    """
    Inspect extraction manifests for overlapping
    extraction windows.

    An existing extraction is considered protected only
    when its path matches an independently validated
    successful live extraction manifest.

    This function is read-only and makes no API requests.
    """

    extraction_dir = Path(extraction_dir)

    if not isinstance(parameter, str) or not parameter.strip():
        raise PipelineRecoveryError("Invalid requested parameter.")

    requested_start, requested_end = get_requested_window(extraction_date)

    validated_path = (
        Path(validated_extraction_manifest).resolve()
        if validated_extraction_manifest is not None
        else None
    )

    matching_extractions = []
    protected_extractions = []
    unresolved_extractions = []

    # --------------------------------------------------------
    # Validate supplied extraction manifest path
    # --------------------------------------------------------

    if validated_path is not None:

        if not validated_path.is_file():
            raise PipelineRecoveryError(
                "Validated extraction manifest is missing: " f"{validated_path}"
            )

    # --------------------------------------------------------
    # Inspect existing extraction manifests
    # --------------------------------------------------------

    if extraction_dir.exists():

        if not extraction_dir.is_dir():
            raise PipelineRecoveryError(
                f"Invalid extraction directory: " f"{extraction_dir}"
            )

        for path in sorted(extraction_dir.glob("*.json")):

            manifest = read_extraction_manifest(path)

            matching_records = []

            # ------------------------------------------------
            # Inspect individual extraction records
            # ------------------------------------------------

            for record in manifest["extractions"]:

                record_parameter = record.get("parameter")

                if (
                    not isinstance(record_parameter, str)
                    or not record_parameter.strip()
                ):
                    raise PipelineRecoveryError(f"Invalid parameter: {path}")

                start = parse_extraction_timestamp(record.get("datetime_from"))

                end = parse_extraction_timestamp(record.get("datetime_to"))

                if start >= end:
                    raise PipelineRecoveryError(f"Invalid extraction window: {path}")

                # Check whether the existing extraction
                # overlaps the requested UTC daily window.

                overlaps = start < requested_end and end > requested_start

                if (
                    record_parameter.strip().lower() == parameter.strip().lower()
                    and overlaps
                ):
                    matching_records.append(record)

            # Ignore manifests with no overlapping
            # extraction records for the target parameter.

            if not matching_records:
                continue

            # ------------------------------------------------
            # Build extraction history information
            # ------------------------------------------------

            information = {
                "run_id": manifest["run_id"],
                "manifest_path": str(path),
                "matching_records": len(matching_records),
                "total_measurements": manifest.get("total_measurements"),
                "sensor_ids": [record.get("sensor_id") for record in matching_records],
                "statuses": [record.get("status") for record in matching_records],
            }

            matching_extractions.append(information)

            # ------------------------------------------------
            # Classify extraction history
            # ------------------------------------------------

            if path.resolve() == validated_path:

                information["classification"] = "validated_live_extraction"

                protected_extractions.append(information)

            else:

                information["classification"] = "unresolved_existing_extraction"

                unresolved_extractions.append(information)

    # --------------------------------------------------------
    # Ensure the validated extraction was recognized
    # --------------------------------------------------------

    if validated_path is not None and not protected_extractions:
        raise PipelineRecoveryError(
            "Validated extraction was not found in " "the requested extraction history."
        )

    # --------------------------------------------------------
    # Return extraction history report
    # --------------------------------------------------------

    return {
        "date_utc": extraction_date,
        "parameter": parameter,
        "matching_extractions": matching_extractions,
        "protected_extractions": protected_extractions,
        "unresolved_extractions": unresolved_extractions,
        "matching_count": len(matching_extractions),
        "protected_count": len(protected_extractions),
        "unresolved_count": len(unresolved_extractions),
        "recovery_required": bool(unresolved_extractions),
    }


# ============================================================
# EXTRACTION HISTORY SAFETY GUARD
# ============================================================


def ensure_no_unresolved_extractions(
    extraction_date,
    *,
    extraction_dir=EXTRACTION_DIR,
    validated_extraction_manifest=None,
    parameter="pm25",
):
    """
    Block automatic re-extraction when unresolved
    overlapping extraction manifests already exist.
    """

    report = inspect_extraction_history(
        extraction_date=extraction_date,
        extraction_dir=extraction_dir,
        validated_extraction_manifest=(validated_extraction_manifest),
        parameter=parameter,
    )

    if report["recovery_required"]:

        details = "\n".join(
            f"- {record['run_id']} | "
            f"{record['manifest_path']} | "
            f"{record['matching_records']} records"
            for record in report["unresolved_extractions"]
        )

        raise PipelineRecoveryError(
            f"Existing unresolved extractions detected "
            f"for {extraction_date}.\n"
            f"{details}\n"
            "Automatic re-extraction is blocked.\n"
            "Manual investigation is required."
        )

    return report
