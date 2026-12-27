"""Persistent execution protection for controlled Supabase ingestion."""

from __future__ import annotations

import json
import os

from datetime import datetime, timezone
from pathlib import Path

from supabase_integration.s3_keys import (
    validate_run_id,
    SupabaseKeyError,
)

# ============================================================
# PERSISTENT STORAGE CONFIGURATION
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

LEDGER_DIRECTORY = PROJECT_ROOT / "data" / "metadata" / "supabase_ingestion_ledger"

REPORT_DIRECTORY = PROJECT_ROOT / "data" / "metadata" / "supabase_ingestion_reports"

RESERVATION_FILENAME = "pilot_reservation.json"

LEDGER_SCHEMA_VERSION = 1

PILOT_ID = "historical-delhi-pm25-2026-12-15-12234778"

EXPECTED_PROVIDER = "supabase"

EXPECTED_BUCKET = "air-quality-raw"

MAX_PILOT_EXECUTIONS = 1

MAX_RESERVED_UPLOAD_ATTEMPTS = 1
MAX_RESERVED_DOWNLOAD_ATTEMPTS = 1
MAX_RESERVED_CLOUD_REQUESTS = 2

MAX_RESERVED_UPLOAD_BYTES = 100_000
MAX_RESERVED_DOWNLOAD_BYTES = 100_001

MAX_RESERVED_DELETE_REQUESTS = 0
MAX_RESERVED_AUTOMATIC_RETRIES = 0


# ============================================================
# PERSISTENT LEDGER EXCEPTIONS
# ============================================================


class IngestionLedgerError(RuntimeError):
    """Base exception for persistent ledger failures."""


class LedgerValidationError(IngestionLedgerError):
    """Raised when ledger data fails validation."""


class LedgerPersistenceError(IngestionLedgerError):
    """Raised when durable persistence cannot be confirmed."""


class PilotAlreadyReservedError(IngestionLedgerError):
    """Raised when the one-time pilot is already reserved."""


class IngestionReportError(IngestionLedgerError):
    """Raised when an ingestion report cannot be persisted."""


# ============================================================
# RESERVATION DATA VALIDATION
# ============================================================


def validate_ledger_run_id(run_id: str) -> None:
    """Validate a run ID before using it in persistent storage."""

    try:
        validate_run_id(run_id)

    except SupabaseKeyError:
        raise LedgerValidationError("Invalid ingestion ledger run ID.") from None


def build_reserved_budget() -> dict:
    """Return the maximum resource allocation for one pilot."""

    return {
        "pilot_executions": MAX_PILOT_EXECUTIONS,
        "upload_attempts": MAX_RESERVED_UPLOAD_ATTEMPTS,
        "download_attempts": MAX_RESERVED_DOWNLOAD_ATTEMPTS,
        "cloud_requests": MAX_RESERVED_CLOUD_REQUESTS,
        "upload_bytes": MAX_RESERVED_UPLOAD_BYTES,
        "download_bytes": MAX_RESERVED_DOWNLOAD_BYTES,
        "delete_requests": MAX_RESERVED_DELETE_REQUESTS,
        "automatic_retries": MAX_RESERVED_AUTOMATIC_RETRIES,
    }


def build_pilot_reservation(*, run_id: str) -> dict:
    """Build a conservative one-time pilot reservation."""

    validate_ledger_run_id(run_id)

    return {
        "schema_version": LEDGER_SCHEMA_VERSION,
        "pilot_id": PILOT_ID,
        "run_id": run_id,
        "provider": EXPECTED_PROVIDER,
        "bucket": EXPECTED_BUCKET,
        "status": "reserved",
        "reserved_at": datetime.now(timezone.utc).isoformat(),
        "reserved_budget": build_reserved_budget(),
        "allow_overwrite": False,
        "production_enabled": False,
        "automatic_release_enabled": False,
    }


# ============================================================
# DURABLE FILE PERSISTENCE
# ============================================================


def _sync_directory(directory: Path) -> None:
    """Synchronize directory entries to persistent storage."""

    descriptor = os.open(
        directory,
        os.O_RDONLY | os.O_DIRECTORY,
    )

    try:
        os.fsync(descriptor)

    finally:
        os.close(descriptor)


def _ensure_durable_directory(directory: Path) -> None:
    """Create missing directories and synchronize their entries."""

    if directory.is_symlink():
        raise LedgerPersistenceError("Symbolic link directories are not permitted.")

    if directory.exists():
        if not directory.is_dir():
            raise LedgerPersistenceError("Persistence path is not a directory.")

        return

    _ensure_durable_directory(directory.parent)

    directory.mkdir(
        mode=0o700,
        exist_ok=True,
    )

    if directory.is_symlink() or not directory.is_dir():
        raise LedgerPersistenceError("Invalid persistence directory.")

    _sync_directory(directory)
    _sync_directory(directory.parent)


def _serialize_record(record: dict) -> str:
    """Serialize a record using strict JSON."""

    if not isinstance(record, dict):
        raise LedgerValidationError("Persistence record must be a dictionary.")

    try:
        return (
            json.dumps(
                record,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )

    except (TypeError, ValueError):
        raise LedgerValidationError("Record serialization failed.") from None


def _write_exclusive_json(
    *,
    path: Path,
    record: dict,
) -> Path:
    """Persist a JSON record without replacing an existing file."""

    serialized = _serialize_record(record)

    try:
        _ensure_durable_directory(path.parent)

        descriptor = os.open(
            path,
            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
            0o600,
        )

        with os.fdopen(
            descriptor,
            "w",
            encoding="utf-8",
        ) as file:
            file.write(serialized)
            file.flush()

            os.fsync(file.fileno())

        _sync_directory(path.parent)

    except FileExistsError:
        raise

    except OSError:
        # Never remove an incomplete reservation automatically.
        # Its existence must continue to block future executions.
        raise LedgerPersistenceError("Durable record persistence failed.") from None

    return path


# ============================================================
# EXCLUSIVE PILOT RESERVATION
# ============================================================


def get_reservation_path() -> Path:
    """Return the fixed reservation path for this pilot."""

    return LEDGER_DIRECTORY / RESERVATION_FILENAME


def reserve_pilot_execution(*, run_id: str) -> dict:
    """Reserve the entire pilot budget exactly once."""

    reservation = build_pilot_reservation(
        run_id=run_id,
    )

    path = get_reservation_path()

    try:
        _write_exclusive_json(
            path=path,
            record=reservation,
        )

    except FileExistsError:
        raise PilotAlreadyReservedError(
            "The historical ingestion pilot is already "
            "reserved. Automatic re-execution is prohibited."
        ) from None

    return reservation


def get_pilot_reservation_status() -> dict:
    """Inspect reservation presence without modifying it."""

    path = get_reservation_path()

    try:
        path.lstat()

    except FileNotFoundError:
        reserved = False

    except OSError:
        raise LedgerPersistenceError(
            "Pilot reservation status could not be determined."
        ) from None

    else:
        reserved = True

    return {
        "pilot_id": PILOT_ID,
        "reservation_exists": reserved,
        "reservation_path": str(path),
        "maximum_pilot_executions": MAX_PILOT_EXECUTIONS,
        "remaining_pilot_executions": (0 if reserved else MAX_PILOT_EXECUTIONS),
        "automatic_release_enabled": False,
    }


# ============================================================
# PERSISTENT INGESTION REPORTS
# ============================================================


def save_ingestion_report(report: dict) -> Path:
    """Persist an ingestion report without overwriting."""

    if not isinstance(report, dict):
        raise IngestionReportError("Invalid ingestion report.")

    run_id = report.get("run_id")

    try:
        validate_ledger_run_id(run_id)

    except LedgerValidationError:
        raise IngestionReportError("Invalid ingestion report run ID.") from None

    if report.get("provider") != EXPECTED_PROVIDER:
        raise IngestionReportError("Invalid ingestion report provider.")

    if report.get("bucket") != EXPECTED_BUCKET:
        raise IngestionReportError("Invalid ingestion report bucket.")

    status = report.get("status")

    if not isinstance(status, str) or status not in {
        "success",
        "failed",
    }:
        raise IngestionReportError("Invalid ingestion report status.")

    if report.get("mode") != "controlled_cloud":
        raise IngestionReportError("Invalid ingestion report execution mode.")

    if report.get("cloud_authorized") is not True:
        raise IngestionReportError("Cloud authorization was not confirmed.")

    if report.get("production_enabled") is not False:
        raise IngestionReportError("Production execution is prohibited.")

    if report.get("allow_overwrite") is not False:
        raise IngestionReportError("Object overwriting is prohibited.")

    if status == "success" and report.get("cloud_integrity_verified") is not True:
        raise IngestionReportError("Successful report requires verified integrity.")

    path = REPORT_DIRECTORY / f"{run_id}.json"

    try:
        return _write_exclusive_json(
            path=path,
            record=report,
        )

    except FileExistsError:
        raise IngestionReportError("Ingestion report already exists.") from None

    except IngestionLedgerError:
        raise IngestionReportError("Ingestion report persistence failed.") from None
