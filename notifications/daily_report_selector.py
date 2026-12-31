"""Date-aware selection of daily pipeline reporting artifacts."""

from __future__ import annotations

import hashlib
import json
import re
import stat

from datetime import date, datetime, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

METADATA_DIRECTORY = Path("data/metadata")

DAILY_DIRECTORY = METADATA_DIRECTORY / "daily_pipeline_runs"

EXECUTION_DIRECTORY = METADATA_DIRECTORY / "end_to_end_pipeline_runs"

INGESTION_DIRECTORY = METADATA_DIRECTORY / "supabase_daily_ingestion_reports"

SCHEMA_VERSION = 1

MAX_ARTIFACT_BYTES = 20_000_000
MAX_DIRECTORY_ARTIFACTS = 10_000

LIVE_SELECTOR_READY = False

SHA256_PATTERN = re.compile(r"[a-f0-9]{64}")

RUN_ID_PATTERN = re.compile(r"\d{8}T\d{12}Z_[a-f0-9]{12}")

EXECUTION_ID_PATTERN = re.compile(r"[a-f0-9]{32}")


class DailyReportSelectionError(RuntimeError):
    """Invalid or ambiguous daily report evidence."""


def require(condition, message):

    if not condition:
        raise DailyReportSelectionError(message)


def validate_measurement_date(value):

    require(
        type(value) is str,
        "Invalid measurement date.",
    )

    try:

        parsed = date.fromisoformat(value)

    except ValueError as exc:

        raise DailyReportSelectionError("Invalid measurement date.") from exc

    require(
        parsed.isoformat() == value,
        "Noncanonical measurement date.",
    )

    require(
        parsed < datetime.now(timezone.utc).date(),
        "Measurement date must be a completed UTC day.",
    )

    return value


def validate_checksum(value):

    require(
        type(value) is str and SHA256_PATTERN.fullmatch(value) is not None,
        "Invalid SHA256 checksum.",
    )

    return value


def validate_artifact_path(path, *, project_root):

    root = Path(project_root).resolve(strict=True)

    candidate = Path(path).absolute()

    require(
        candidate.is_relative_to(root),
        "Artifact is outside the project.",
    )

    relative = candidate.relative_to(root)

    require(
        relative.parts[:2] == ("data", "metadata"),
        "Artifact is outside the metadata directory.",
    )

    current = root

    for part in relative.parts:

        require(
            part not in ("", ".", ".."),
            "Invalid artifact path component.",
        )

        current = current / part

        require(
            not current.is_symlink(),
            "Symbolic artifact paths are prohibited.",
        )

    require(
        candidate.resolve(strict=True) == candidate,
        "Artifact path resolution mismatch.",
    )

    return candidate


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate JSON field.",
        )

        result[key] = value

    return result


def reject_nonfinite(value):

    raise DailyReportSelectionError("Nonfinite JSON value.")


def read_artifact(path, *, project_root):

    path = validate_artifact_path(
        path,
        project_root=project_root,
    )

    before = path.stat()

    require(
        stat.S_ISREG(before.st_mode),
        "Artifact is not a regular file.",
    )

    require(
        0 < before.st_size <= MAX_ARTIFACT_BYTES,
        "Invalid artifact size.",
    )

    with path.open("rb") as handle:

        raw = handle.read(MAX_ARTIFACT_BYTES + 1)

    after = path.stat()

    require(
        len(raw) == before.st_size and len(raw) <= MAX_ARTIFACT_BYTES,
        "Artifact size changed during reading.",
    )

    require(
        (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
        )
        == (
            after.st_dev,
            after.st_ino,
            after.st_size,
            after.st_mtime_ns,
            after.st_ctime_ns,
        ),
        "Artifact changed during reading.",
    )

    data = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=reject_duplicate_keys,
        parse_constant=reject_nonfinite,
    )

    require(
        type(data) is dict,
        "Invalid artifact structure.",
    )

    return {
        "path": path,
        "data": data,
        "sha256": hashlib.sha256(raw).hexdigest(),
    }


def list_artifacts(directory, *, project_root):

    root = Path(project_root).resolve(strict=True)

    directory = validate_artifact_path(
        root / directory,
        project_root=root,
    )

    require(
        directory.is_dir(),
        "Invalid artifact directory.",
    )

    paths = []

    for path in directory.iterdir():

        if path.suffix != ".json":
            continue

        paths.append(path)

        require(
            len(paths) <= MAX_DIRECTORY_ARTIFACTS,
            "Artifact directory limit exceeded.",
        )

    return tuple(sorted(paths))


def select_daily_report_artifacts(
    *,
    measurement_date,
    project_root=PROJECT_ROOT,
):

    measurement_date = validate_measurement_date(measurement_date)

    root = Path(project_root).resolve(strict=True)

    expected_scope = f"pm25:{measurement_date}"

    result = {
        "schema_version": SCHEMA_VERSION,
        "status": "EVIDENCE_UNAVAILABLE",
        "measurement_date": measurement_date,
        "date_scope": expected_scope,
        "daily_manifest_path": None,
        "execution_report_path": None,
        "ingestion_report_path": None,
        "daily_manifest_sha256": None,
        "execution_report_sha256": None,
        "ingestion_report_sha256": None,
        "plan_sha256": None,
        "execution_status": None,
        "live_run_id": None,
        "execution_id": None,
        "relationship_verified": False,
        "provider_authenticated": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "live_selector_ready": LIVE_SELECTOR_READY,
        "cloud_requests": 0,
    }

    execution_matches = []

    try:

        for path in list_artifacts(
            EXECUTION_DIRECTORY,
            project_root=root,
        ):

            artifact = read_artifact(
                path,
                project_root=root,
            )

            data = artifact["data"]

            if data.get("date_utc") == measurement_date:

                execution_matches.append(artifact)

        if not execution_matches:

            result["reason"] = "EXECUTION_REPORT_MISSING"

            return result

        if len(execution_matches) != 1:

            result["status"] = "AMBIGUOUS"

            result["reason"] = "MULTIPLE_EXECUTION_REPORTS"

            return result

        execution = execution_matches[0]
        execution_data = execution["data"]

        execution_id = execution_data.get("execution_id")

        require(
            type(execution_id) is str
            and EXECUTION_ID_PATTERN.fullmatch(execution_id) is not None,
            "Invalid execution identity.",
        )

        require(
            execution["path"].stem == execution_id,
            "Execution filename identity mismatch.",
        )

        require(
            execution_data.get("schema_version") == 1,
            "Unsupported execution report schema.",
        )

        require(
            execution_data.get("date_scope") == expected_scope,
            "Execution date scope mismatch.",
        )

        require(
            execution_data.get("parameter") == "pm25",
            "Execution parameter mismatch.",
        )

        execution_status = execution_data.get("status")

        require(
            execution_status
            in {
                "COMPLETED",
                "SUCCESS",
                "FAILED",
                "BLOCKED",
                "UNCERTAIN",
                "PARTIAL",
            },
            "Unknown execution status.",
        )

        result["execution_status"] = execution_status

        result["execution_id"] = execution_id

        checksums = execution_data.get("checksums")

        require(
            type(checksums) is dict,
            "Missing execution checksums.",
        )

        expected_report_sha256 = validate_checksum(checksums.get("report_sha256"))

        expected_plan_sha256 = validate_checksum(checksums.get("plan_sha256"))

        ingestion_path = root / INGESTION_DIRECTORY / f"{measurement_date}.json"

        if not ingestion_path.exists():

            result["reason"] = "INGESTION_REPORT_MISSING"

            return result

        ingestion = read_artifact(
            ingestion_path,
            project_root=root,
        )

        ingestion_data = ingestion["data"]

        require(
            ingestion["sha256"] == expected_report_sha256,
            "Ingestion report checksum mismatch.",
        )

        require(
            ingestion_data.get("schema_version") == 1,
            "Unsupported ingestion report schema.",
        )

        require(
            ingestion_data.get("date_scope") == expected_scope,
            "Ingestion date scope mismatch.",
        )

        require(
            ingestion_data.get("plan_sha256") == expected_plan_sha256,
            "Ingestion plan checksum mismatch.",
        )

        require(
            ingestion_data.get("status") == "success",
            "Successful ingestion evidence unavailable.",
        )

        live_run_id = ingestion_data.get("live_run_id")

        require(
            type(live_run_id) is str
            and RUN_ID_PATTERN.fullmatch(live_run_id) is not None,
            "Invalid ingestion live run identity.",
        )

        daily_matches = []

        for path in list_artifacts(
            DAILY_DIRECTORY,
            project_root=root,
        ):

            artifact = read_artifact(
                path,
                project_root=root,
            )

            data = artifact["data"]

            if (
                data.get("date_utc") == measurement_date
                and data.get("live_run_id") == live_run_id
            ):

                daily_matches.append(artifact)

        if not daily_matches:

            result["reason"] = "DAILY_MANIFEST_MISSING"

            return result

        if len(daily_matches) != 1:

            result["status"] = "AMBIGUOUS"

            result["reason"] = "MULTIPLE_DAILY_MANIFESTS"

            return result

        daily = daily_matches[0]
        daily_data = daily["data"]

        run_id = daily_data.get("run_id")

        require(
            type(run_id) is str and RUN_ID_PATTERN.fullmatch(run_id) is not None,
            "Invalid daily manifest identity.",
        )

        require(
            daily["path"].stem == run_id,
            "Daily manifest filename mismatch.",
        )

        require(
            daily_data.get("status") == "success",
            "Successful daily processing evidence unavailable.",
        )

        require(
            daily_data.get("parameter") == "pm25",
            "Daily manifest parameter mismatch.",
        )

        result.update(
            {
                "status": "SELECTED",
                "reason": None,
                "daily_manifest_path": str(daily["path"]),
                "execution_report_path": str(execution["path"]),
                "ingestion_report_path": str(ingestion["path"]),
                "daily_manifest_sha256": daily["sha256"],
                "execution_report_sha256": execution["sha256"],
                "ingestion_report_sha256": ingestion["sha256"],
                "plan_sha256": expected_plan_sha256,
                "live_run_id": live_run_id,
                "relationship_verified": True,
            }
        )

        return result

    except FileNotFoundError:

        result["reason"] = "ARTIFACT_NOT_FOUND"

        return result

    except (
        DailyReportSelectionError,
        OSError,
        ValueError,
        TypeError,
        RecursionError,
    ):

        result["status"] = "EVIDENCE_INVALID"

        result["reason"] = "ARTIFACT_VALIDATION_FAILED"

        return result
