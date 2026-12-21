import json

from pathlib import Path
from datetime import datetime, timezone
from collections import Counter
from uuid import uuid4

MANIFEST_DIR = Path("data/metadata/extraction_manifests")

VALID_STATUSES = {
    "success",
    "no_data",
    "failed",
    "interrupted",
    "not_processed",
}


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def validate_records(records):

    if not isinstance(records, list):
        raise ValueError("Manifest records must be a list.")

    if not records:
        raise ValueError("Cannot save an empty extraction manifest.")

    for record in records:

        if not isinstance(record, dict):
            raise ValueError("Manifest records must be objects.")

        status = record.get("status")

        if status not in VALID_STATUSES:

            raise ValueError(f"Unknown extraction status: {status}")

        count = record.get("measurement_count")

        if type(count) is not int or count < 0:

            raise ValueError("Invalid measurement count.")

        pages = record.get("pages_retrieved")

        if type(pages) is not int or pages < 0:

            raise ValueError("Invalid retrieved page count.")

        raw_paths = record.get("raw_file_paths")

        if not isinstance(raw_paths, list):

            raise ValueError("Raw file paths must be a list.")

        if len(raw_paths) != pages:

            raise ValueError("Raw file and page count mismatch.")

        if status in {"no_data", "not_processed"}:

            if count != 0:

                raise ValueError(f"Unexpected measurements for {status}.")


def save_extraction_manifest(records):

    validate_records(records)

    MANIFEST_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    status_counts = Counter(record["status"] for record in records)

    total_sensors = len(records)

    if sum(status_counts.values()) != total_sensors:

        raise ValueError("Manifest status reconciliation failed.")

    successful_measurements = sum(
        record["measurement_count"]
        for record in records
        if record["status"] == "success"
    )

    partial_measurements = sum(
        record["measurement_count"]
        for record in records
        if record["status"]
        in {
            "failed",
            "interrupted",
        }
    )

    total_measurements = sum(record["measurement_count"] for record in records)

    if successful_measurements + partial_measurements != total_measurements:

        raise ValueError("Measurement count reconciliation failed.")

    request_counts = [record.get("api_requests_made") for record in records]

    if all(type(count) is int and count >= 0 for count in request_counts):

        total_api_requests = sum(request_counts)

    else:

        # Older extraction scripts do not track attempts.
        total_api_requests = None

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    run_id = f"{timestamp}_{uuid4().hex[:12]}"

    manifest = {
        "run_id": run_id,
        "created_at": utc_now(),
        "total_sensors": total_sensors,
        "processed_sensors": (total_sensors - status_counts["not_processed"]),
        "successful_sensors": (status_counts["success"]),
        "no_data_sensors": (status_counts["no_data"]),
        "failed_sensors": (status_counts["failed"]),
        "interrupted_sensors": (status_counts["interrupted"]),
        "unprocessed_sensors": (status_counts["not_processed"]),
        "status_counts": dict(status_counts),
        "total_measurements": total_measurements,
        "successful_measurements": (successful_measurements),
        "partial_measurements": (partial_measurements),
        "total_pages_retrieved": sum(record["pages_retrieved"] for record in records),
        "total_api_requests": total_api_requests,
        "extractions": records,
    }

    file_path = MANIFEST_DIR / f"{run_id}.json"

    with file_path.open(
        "x",
        encoding="utf-8",
    ) as file:

        json.dump(
            manifest,
            file,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        )

    return file_path
