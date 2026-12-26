"""Local report persistence for Supabase compatibility testing."""

import json
import os

from pathlib import Path

from supabase_integration.s3_keys import (
    validate_run_id,
    SupabaseKeyError,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

REPORT_DIRECTORY = PROJECT_ROOT / "data" / "metadata" / "supabase_compatibility_reports"


class CompatibilityReportError(RuntimeError):
    """Raised when a report cannot be safely persisted."""


def save_compatibility_report(report: dict) -> Path:
    """Persist a compatibility report without overwriting."""

    if not isinstance(report, dict):
        raise CompatibilityReportError("Invalid compatibility report.")

    run_id = report.get("run_id")

    try:
        validate_run_id(run_id)

    except SupabaseKeyError:
        raise CompatibilityReportError("Invalid compatibility report run ID.") from None

    if report.get("provider") != "supabase":
        raise CompatibilityReportError("Invalid compatibility report provider.")

    status = report.get("execution_status")

    if not isinstance(status, str) or status not in {
        "success",
        "failed",
    }:
        raise CompatibilityReportError("Invalid compatibility execution status.")

    try:
        serialized = (
            json.dumps(
                report,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            )
            + "\n"
        )

    except (TypeError, ValueError):
        raise CompatibilityReportError("Report serialization failed.") from None

    path = REPORT_DIRECTORY / f"{run_id}.json"

    created = False

    try:
        REPORT_DIRECTORY.mkdir(
            parents=True,
            exist_ok=True,
        )

        with path.open(
            "x",
            encoding="utf-8",
        ) as file:
            created = True

            file.write(serialized)
            file.flush()

            os.fsync(file.fileno())

    except FileExistsError:
        raise CompatibilityReportError("Compatibility report already exists.") from None

    except OSError:
        if created:
            try:
                path.unlink(missing_ok=True)
            except OSError:
                pass

        raise CompatibilityReportError(
            "Compatibility report persistence failed."
        ) from None

    return path
