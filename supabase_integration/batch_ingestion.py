"""Controlled ten-city Supabase batch ingestion."""

import hashlib
import json
from pathlib import Path

from supabase_integration.batch_ingestion_ledger import (
    INVENTORY,
    EXTRACTION_RUN_ID,
    MEASUREMENT_DATE,
    ENDPOINT,
    REGION,
    BUCKET,
    build_batch_plan,
    batch_plan_sha256,
)

from supabase_integration.s3_config import SupabaseS3Config
from supabase_integration.s3_keys import build_measurement_key
from supabase_integration.s3_storage import SupabaseS3StorageAdapter

PROJECT_ROOT = Path(__file__).resolve().parents[1]

EXTRACTION_PATH = (
    PROJECT_ROOT / "data/metadata/extraction_manifests" / f"{EXTRACTION_RUN_ID}.json"
)

PROCESSING_PATH = (
    PROJECT_ROOT
    / "data/metadata/live_pipeline_runs"
    / "20261229T082856555264Z_b5368cd2a72a"
    / "processing"
    / "20261229T082929973429Z_fe9253af7c98.json"
)

BRONZE_ROOT = PROJECT_ROOT / "data/bronze/openaq/measurements"

EXPECTED_EXTRACTION_SHA256 = (
    "6b5bdbcaf89c0a49f52547a988efde2c5" "f93b23b9d11cb5d794885e3065f7875"
)

EXPECTED_PROCESSING_SHA256 = (
    "dd8be3744d5eeea275115af98d05330824" "b35aca962f9ed3ba37758fc36c8312"
)

EXPECTED_PLAN_SHA256 = (
    "84176b09f4e951518f70b1c4fa70f2d35" "a9f2faacc5a1535745b48dfa049f94a"
)

MAX_MANIFEST_BYTES = 2_000_000


class BatchIngestionError(RuntimeError):
    """Raised when batch preparation or execution fails."""


def require(condition, message):
    if not condition:
        raise BatchIngestionError(message)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def read_local_file(path, *, max_bytes):
    """Read a bounded local file without accepting symlink paths."""

    path = Path(path)

    if not path.is_absolute():
        path = PROJECT_ROOT / path

    require(
        path.is_relative_to(PROJECT_ROOT),
        "File is outside the project.",
    )

    require(
        ".." not in path.parts,
        "Unsafe path traversal.",
    )

    for component in (path, *path.parents):
        require(
            not component.is_symlink(),
            "Symbolic links are prohibited.",
        )

    require(path.is_file(), "Required local file is missing.")

    with path.open("rb") as stream:
        data = stream.read(max_bytes + 1)

    require(
        0 < len(data) <= max_bytes,
        "Invalid file size.",
    )

    return data


def read_manifest(path, expected_sha256):
    """Read and verify a pinned JSON manifest."""

    data = read_local_file(
        path,
        max_bytes=MAX_MANIFEST_BYTES,
    )

    require(
        sha256(data) == expected_sha256,
        "Manifest checksum mismatch.",
    )

    document = json.loads(data)

    require(
        isinstance(document, dict),
        "Manifest must contain a JSON object.",
    )

    return document


def load_verified_manifests():
    """Verify extraction and processing lineage."""

    extraction = read_manifest(
        EXTRACTION_PATH,
        EXPECTED_EXTRACTION_SHA256,
    )

    processing = read_manifest(
        PROCESSING_PATH,
        EXPECTED_PROCESSING_SHA256,
    )

    require(
        extraction["run_id"] == EXTRACTION_RUN_ID,
        "Extraction run ID mismatch.",
    )

    require(
        processing["source_extraction_run_id"] == EXTRACTION_RUN_ID,
        "Processing lineage mismatch.",
    )

    require(
        processing["status"] == "success",
        "Processing was unsuccessful.",
    )

    require(
        processing["production_approved"] is False,
        "Unexpected production approval.",
    )

    require(
        processing["execution_mode"] == "offline_replay",
        "Unexpected processing mode.",
    )

    require(
        processing["api_requests_made"] == 0,
        "Unexpected processing API requests.",
    )

    snapshot = processing["input_snapshot"]

    require(
        snapshot["extraction_manifest_sha256"] == EXPECTED_EXTRACTION_SHA256,
        "Extraction snapshot mismatch.",
    )

    summary = processing["summary"]

    for field in (
        "bronze_records",
        "silver_records",
        "accepted_silver_records",
    ):
        require(
            summary[field] == 696,
            f"Unexpected record count: {field}",
        )

    require(
        summary["excluded_silver_records"] == 0,
        "Unexpected excluded records.",
    )

    require(
        summary["gold_daily_summaries"] == 10,
        "Unexpected Gold summary count.",
    )

    require(
        summary["gold_date_utc"] == MEASUREMENT_DATE,
        "Measurement date mismatch.",
    )

    for field in (
        "lineage_validation",
        "count_reconciliation",
        "production_safety_validation",
    ):
        require(
            summary[field] == "passed",
            f"Processing validation failed: {field}",
        )

    return extraction, processing


def build_offline_config():
    """Create configuration without real credentials."""

    return SupabaseS3Config(
        endpoint=ENDPOINT,
        region=REGION,
        bucket=BUCKET,
        access_key_id="offline-test-only",
        secret_access_key="offline-test-only",
    )


def prepare_batch():
    """Prepare and validate all ten objects locally."""

    extraction, processing = load_verified_manifests()

    records = extraction["extractions"]
    snapshot = processing["input_snapshot"]["bronze_files"]

    require(len(records) == 10, "Expected ten extractions.")
    require(len(snapshot) == 10, "Expected ten snapshot files.")

    extractions = {record["city_id"]: record for record in records}

    snapshot_files = {item["sha256"]: Path(item["path"]) for item in snapshot}

    require(
        set(extractions) == {row[0] for row in INVENTORY},
        "Extraction city inventory mismatch.",
    )

    require(
        len(snapshot_files) == 10,
        "Duplicate snapshot checksums.",
    )

    adapter = SupabaseS3StorageAdapter(
        config=build_offline_config(),
    )

    prepared_objects = []
    compressed_hashes = {}

    for (
        city,
        sensor,
        location,
        count,
        raw_size,
        gzip_size,
        raw_hash,
    ) in INVENTORY:

        record = extractions[city]

        require(record["status"] == "success", "Extraction failed.")
        require(record["sensor_id"] == sensor, "Sensor mismatch.")
        require(record["location_id"] == location, "Location mismatch.")
        require(record["parameter"] == "pm25", "Parameter mismatch.")
        require(record["unit"] == "µg/m³", "Unit mismatch.")

        require(
            record["datetime_from"] == "2026-12-28T00:00:00Z"
            and record["datetime_to"] == "2026-12-29T00:00:00Z",
            "Extraction date range mismatch.",
        )

        require(
            record["measurement_count"] == count,
            "Measurement count mismatch.",
        )

        require(
            record["pages_retrieved"] == 1
            and record["pages_validated"] == 1
            and record["api_reported_total"] == count,
            "Pagination mismatch.",
        )

        paths = record["raw_file_paths"]

        require(len(paths) == 1, "Expected one raw file.")

        source_path = Path(paths[0])

        if not source_path.is_absolute():
            source_path = PROJECT_ROOT / source_path

        require(
            source_path == snapshot_files[raw_hash],
            "Extraction and snapshot paths differ.",
        )

        require(
            source_path.parent == BRONZE_ROOT / f"sensor_id={sensor}",
            "Unexpected Bronze directory.",
        )

        require(
            source_path.suffix == ".json",
            "Unexpected source file type.",
        )

        raw = read_local_file(
            source_path,
            max_bytes=raw_size,
        )

        require(len(raw) == raw_size, "Original size mismatch.")
        require(sha256(raw) == raw_hash, "Original checksum mismatch.")

        payload = json.loads(raw)

        require(
            len(payload["results"]) == count,
            "Raw measurement count mismatch.",
        )

        require(
            payload["meta"]["page"] == 1 and payload["meta"]["found"] == count,
            "Raw pagination metadata mismatch.",
        )

        key = build_measurement_key(
            parameter="pm25",
            measurement_date=MEASUREMENT_DATE,
            city=city,
            sensor_id=sensor,
            run_id=EXTRACTION_RUN_ID,
            page_number=1,
        )

        prepared = adapter.prepare_json_bytes(
            key=key,
            data=raw,
        )

        adapter.validate_prepared_upload(prepared)

        require(
            prepared.original_sha256_hex == raw_hash
            and prepared.original_size_bytes == raw_size
            and prepared.size_bytes == gzip_size,
            "Prepared payload differs from inventory.",
        )

        compressed_hashes[city] = prepared.sha256_hex
        prepared_objects.append(prepared)

    plan = build_batch_plan(
        compressed_sha256_by_city=compressed_hashes,
        extraction_manifest_sha256=EXPECTED_EXTRACTION_SHA256,
        processing_manifest_sha256=EXPECTED_PROCESSING_SHA256,
    )

    require(
        batch_plan_sha256(plan) == EXPECTED_PLAN_SHA256,
        "Batch plan fingerprint mismatch.",
    )

    for prepared, planned in zip(
        prepared_objects,
        plan["objects"],
        strict=True,
    ):
        require(
            prepared.key == planned["key"]
            and prepared.sha256_hex == planned["compressed_sha256"],
            "Prepared object differs from approved plan.",
        )

    return plan, tuple(prepared_objects)


def run_dry_run():
    """Inspect the batch without ledger or cloud operations."""

    plan, prepared_objects = prepare_batch()

    report = {
        "status": "success",
        "execution_mode": "offline_dry_run",
        "extraction_run_id": EXTRACTION_RUN_ID,
        "measurement_date_utc": MEASUREMENT_DATE,
        "plan_sha256": batch_plan_sha256(plan),
        "objects_verified": len(prepared_objects),
        "measurements": plan["total_measurements"],
        "original_bytes": sum(item.original_size_bytes for item in prepared_objects),
        "compressed_bytes": sum(item.size_bytes for item in prepared_objects),
        "maximum_upload_attempts": plan["max_upload_attempts"],
        "maximum_download_attempts": plan["max_download_attempts"],
        "maximum_cloud_requests": plan["max_cloud_requests"],
        "download_read_allowance": plan["max_download_read_bytes"],
        "ledger_initialized": False,
        "cloud_requests_made": 0,
        "production_enabled": False,
        "overwrite_enabled": False,
        "automatic_retry_enabled": False,
    }

    return report


def main():
    report = run_dry_run()
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
