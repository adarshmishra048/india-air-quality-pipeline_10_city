"""Offline preparation of a bounded ten-city daily Supabase candidate plan.

This module deliberately has NO transport, credentials, ledger initialization,
scheduler or execution authorization. It reads existing local artifacts only.
Use a separate, reviewed daily ledger and guarded client before any cloud send.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import gzip
import hashlib
import io
import json
import os
from pathlib import Path
import re
import stat

from supabase_integration.registry_identity import (
    decode_registry,
    validate_registry,
    validate_identity,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]
CITIES = frozenset(
    {
        "delhi",
        "mumbai",
        "kolkata",
        "chennai",
        "bengaluru",
        "hyderabad",
        "lucknow",
        "jaipur",
        "pune",
        "ahmedabad",
    }
)
PARAMETER = "pm25"
UNIT = "µg/m³"
ENDPOINT = "https://rardtflenoaiknactbkr.storage.supabase.co/storage/v1/s3"
REGION = "ap-northeast-1"
BUCKET = "air-quality-raw"
MAX_OBJECTS = 10
MAX_MEASUREMENTS_PER_OBJECT = 100
MAX_RAW_PER_OBJECT = 100_000
MAX_COMPRESSED_PER_OBJECT = 10_000
MAX_RAW_TOTAL = 1_000_000
MAX_COMPRESSED_TOTAL = 100_000
MAX_UPLOADS = 10
MAX_DOWNLOADS = 10
MAX_CLOUD_REQUESTS = 20
MAX_DOWNLOAD_READ_BYTES = MAX_COMPRESSED_TOTAL + MAX_OBJECTS
MAX_MANIFEST_BYTES = 2_000_000
MAX_PROCESSED_ARTIFACT_BYTES = 16_000_000
HISTORICAL_PILOT_DATES = frozenset({"2026-12-15", "2026-12-28"})
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{12}Z_[0-9a-f]{12}")
SHA256 = re.compile(r"[0-9a-f]{64}")


class DailyIngestionError(RuntimeError):
    """An offline validation or preparation failure."""


def require(condition, message):
    if not condition:
        raise DailyIngestionError(message)


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def digest(value):
    require(type(value) is str and SHA256.fullmatch(value), "Invalid SHA-256.")
    return value


def integer(value, minimum, maximum, label):
    require(type(value) is int and minimum <= value <= maximum, f"Invalid {label}.")
    return value


def equal_int(value, expected, label):
    integer(value, expected, expected, label)


def object_dict(value, label):
    require(type(value) is dict, f"Expected JSON object: {label}.")
    return value


def list_of_size(value, size, label):
    require(type(value) is list and len(value) == size, f"Invalid {label} count.")
    return value


def canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def plan_sha256(plan):
    return sha256(canonical(plan))


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "Duplicate JSON key.")
        result[key] = value
    return result


def _bad_constant(_value):
    raise DailyIngestionError("Non-finite JSON constant.")


def parse_json(data, label):
    return object_dict(
        json.loads(data, object_pairs_hook=_pairs, parse_constant=_bad_constant), label
    )


def local_path(root, value, prefix):
    require(isinstance(value, (str, Path)) and bool(str(value)), "Invalid local path.")
    path = Path(value)
    if not path.is_absolute():
        path = root / path
    require(
        ".." not in path.parts
        and path.is_relative_to(root / prefix)
        and path != root / prefix,
        "Unexpected artifact path.",
    )
    return path


def read_bounded(root, path, max_bytes):
    """Open project-relative regular files without following symlinks (Linux)."""
    require(
        path.is_relative_to(root) and ".." not in path.parts, "Path outside project."
    )
    parts = path.relative_to(root).parts
    require(bool(parts), "Expected a file.")
    flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
    dir_fd = os.open(root, flags)
    try:
        for component in parts[:-1]:
            new_fd = os.open(component, flags, dir_fd=dir_fd)
            os.close(dir_fd)
            dir_fd = new_fd
        fd = os.open(
            parts[-1],
            os.O_RDONLY | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
            dir_fd=dir_fd,
        )
        with os.fdopen(fd, "rb") as stream:
            before = os.fstat(stream.fileno())
            require(
                stat.S_ISREG(before.st_mode) and 0 < before.st_size <= max_bytes,
                "Artifact is not a bounded regular file.",
            )
            data = stream.read(max_bytes + 1)
            after = os.fstat(stream.fileno())
            require(
                len(data) == before.st_size == after.st_size
                and before.st_mtime_ns == after.st_mtime_ns
                and before.st_ctime_ns == after.st_ctime_ns,
                "Artifact changed while reading.",
            )
            require(len(data) <= max_bytes, "Artifact exceeds byte limit.")
            return data
    finally:
        os.close(dir_fd)


def read_json_file(root, path, limit=MAX_MANIFEST_BYTES):
    data = read_bounded(root, path, limit)
    return parse_json(data, path.name), sha256(data)


def _run_id(value):
    require(type(value) is str and RUN_ID.fullmatch(value), "Invalid run ID.")
    return value


def _completed_date(value):
    require(type(value) is str, "Invalid UTC date.")
    day = date.fromisoformat(value)
    require(
        day.isoformat() == value and day < datetime.now(timezone.utc).date(),
        "Date must be a completed UTC day.",
    )
    return day


def _successful_stages(manifest, names):
    stages = object_dict(manifest["stages"], "stages")
    for name in names:
        require(
            object_dict(stages[name], name)["status"] == "success",
            f"Unsuccessful stage: {name}.",
        )


def _summary(summary, total, day):
    summary = object_dict(summary, "summary")
    for field in ("bronze_records", "silver_records"):
        equal_int(summary[field], total, field)
    # Initial daily scope is intentionally restricted to fully accepted batches.
    equal_int(summary["accepted_silver_records"], total, "accepted Silver count")
    equal_int(summary["excluded_silver_records"], 0, "excluded Silver count")
    equal_int(summary["gold_daily_summaries"], MAX_OBJECTS, "Gold summary count")
    require(summary["gold_date_utc"] == day, "Gold date mismatch.")
    for field in (
        "lineage_validation",
        "count_reconciliation",
        "production_safety_validation",
    ):
        require(summary[field] == "passed", f"Failed validation: {field}.")


@dataclass(frozen=True)
class PreparedObject:
    key: str
    body: bytes
    original_size_bytes: int
    original_sha256_hex: str

    @property
    def size_bytes(self):
        return len(self.body)

    @property
    def sha256_hex(self):
        return sha256(self.body)


def _compress(raw):
    # Explicit header fields: deterministic for this Python/zlib implementation.
    result = io.BytesIO()
    with gzip.GzipFile(
        filename="", fileobj=result, mode="wb", compresslevel=9, mtime=0
    ) as stream:
        stream.write(raw)
    body = result.getvalue()
    require(
        0 < len(body) <= MAX_COMPRESSED_PER_OBJECT,
        "Compressed object exceeds byte ceiling.",
    )
    require(gzip.decompress(body) == raw, "Compression verification failed.")
    return body


def prepare_daily_batch(live_manifest, *, project_root=PROJECT_ROOT):
    """Return an offline candidate plan and immutable local compressed objects.

    Only the live manifest is supplied by the caller. The extraction and
    processing manifest paths come from its verified lineage. No files are
    created, no SDK is imported, and no ledger is opened.
    """
    try:
        return _prepare(live_manifest, Path(project_root).resolve(strict=True))
    except DailyIngestionError:
        raise
    except (
        KeyError,
        TypeError,
        ValueError,
        OSError,
        OverflowError,
        RecursionError,
    ) as exc:
        # Don't print untrusted artifact contents or a full traceback in the CLI.
        raise DailyIngestionError(
            f"Malformed, missing or unreadable artifact ({type(exc).__name__})."
        ) from exc


def _prepare(live_manifest, root):
    live_prefix = Path("data/metadata/live_pipeline_runs")
    live_path = local_path(root, live_manifest, live_prefix)
    require(
        live_path.parent == root / live_prefix and live_path.suffix == ".json",
        "Expected a top-level live run manifest.",
    )
    live, live_hash = read_json_file(root, live_path)
    live_id = _run_id(live["run_id"])
    require(live_path.stem == live_id, "Live manifest filename mismatch.")
    require(
        live["status"] == "success"
        and live["execution_mode"] == "live_development"
        and live["production_approved"] is False
        and live["error"] is None
        and live["request_budget_protected"] is True
        and live["request_budget_reconciled"] is True,
        "Live run was not successful and budget-protected.",
    )
    _successful_stages(live, ("preflight", "extraction", "processing"))
    require(
        live["parameter"] == PARAMETER and live["unit"] == UNIT,
        "Live pollutant mismatch.",
    )
    equal_int(live["planned_sensors"], MAX_OBJECTS, "planned sensors")
    day = _completed_date(live["date_utc"])
    day_text = day.isoformat()
    start = f"{day_text}T00:00:00Z"
    end = f"{(day + timedelta(days=1)).isoformat()}T00:00:00Z"
    extraction_id = _run_id(live["extraction_run_id"])
    extraction_path = local_path(
        root, live["extraction_manifest"], Path("data/metadata/extraction_manifests")
    )
    require(
        extraction_path
        == root / "data/metadata/extraction_manifests" / f"{extraction_id}.json",
        "Extraction manifest filename mismatch.",
    )
    extraction, extraction_hash = read_json_file(root, extraction_path)
    require(
        extraction_hash == digest(live["extraction_manifest_sha256"])
        and extraction["run_id"] == extraction_id,
        "Extraction lineage mismatch.",
    )

    processing_prefix = live_prefix / live_id / "processing"
    processing_path = local_path(
        root, live["processing_run_manifest"], processing_prefix
    )
    require(
        processing_path.parent == root / processing_prefix
        and processing_path.suffix == ".json",
        "Processing manifest path mismatch.",
    )
    processing, processing_hash = read_json_file(root, processing_path)
    require(
        processing_path.stem == _run_id(processing["run_id"])
        and processing["status"] == "success"
        and processing["execution_mode"] == "offline_replay"
        and processing["production_approved"] is False
        and processing["error"] is None
        and processing["source_extraction_run_id"] == extraction_id,
        "Processing manifest is not eligible.",
    )
    equal_int(processing["api_requests_made"], 0, "processing requests")
    _successful_stages(
        processing, ("input_snapshot", "silver", "gold", "reconciliation")
    )
    require(
        local_path(
            root,
            processing["source_extraction_manifest"],
            Path("data/metadata/extraction_manifests"),
        )
        == extraction_path,
        "Processing source path mismatch.",
    )
    snapshot = object_dict(processing["input_snapshot"], "input snapshot")
    require(
        digest(snapshot["extraction_manifest_sha256"]) == extraction_hash,
        "Extraction snapshot checksum mismatch.",
    )

    for field in (
        "total_sensors",
        "processed_sensors",
        "successful_sensors",
        "total_pages_retrieved",
    ):
        equal_int(extraction[field], MAX_OBJECTS, field)
    for field in (
        "no_data_sensors",
        "failed_sensors",
        "interrupted_sensors",
        "unprocessed_sensors",
        "partial_measurements",
    ):
        equal_int(extraction[field], 0, field)
    total = integer(
        extraction["total_measurements"],
        MAX_OBJECTS,
        MAX_OBJECTS * MAX_MEASUREMENTS_PER_OBJECT,
        "total measurements",
    )
    total_requests = integer(
        extraction["total_api_requests"], MAX_OBJECTS, 30, "extraction request count"
    )
    equal_int(live["api_requests_made"], total_requests, "live request count")
    request_usage = object_dict(live["request_budget_usage"], "request usage")
    for field in ("measurement_requests_consumed", "total_requests_consumed"):
        equal_int(request_usage[field], total_requests, field)
    _summary(live["summary"], total, day_text)
    _summary(processing["summary"], total, day_text)
    require(
        canonical(live["summary"]) == canonical(processing["summary"]),
        "Live and processing summaries differ.",
    )

    # Verify the existing processed artifact bytes, not just recorded success.
    for field, prefix, expected_hash in (
        ("silver_file", Path("data/silver/openaq"), processing["silver_sha256"]),
        (
            "gold_file",
            Path("data/gold/openaq"),
            processing["summary"]["gold_file_sha256"],
        ),
    ):
        path = local_path(root, processing[field], prefix)
        require(
            path == local_path(root, live[field], prefix) and path.suffix == ".json",
            "Processed artifact path mismatch.",
        )
        require(
            sha256(read_bounded(root, path, MAX_PROCESSED_ARTIFACT_BYTES))
            == digest(expected_hash),
            "Processed artifact checksum mismatch.",
        )

    bronze_prefix = Path("data/bronze/openaq/measurements")
    snapshot_files = {}
    for item in list_of_size(snapshot["bronze_files"], MAX_OBJECTS, "snapshot"):
        path = local_path(root, item["path"], bronze_prefix)
        require(path not in snapshot_files, "Duplicate snapshot path.")
        snapshot_files[path] = digest(item["sha256"])

    registry_prefix = Path("data/discovery")
    registry_path = local_path(root, live["registry_dir"], registry_prefix)
    # Bind the exact registry artifacts without calling a loader or an API.
    registry_sha256 = {}
    registry_documents = {}
    for filename in ("cities.json", "locations.json", "sensors.json", "manifest.json"):
        data = read_bounded(root, registry_path / filename, MAX_MANIFEST_BYTES)
        registry_sha256[filename] = sha256(data)
        registry_documents[filename] = decode_registry(data)
    registry_inventory = validate_registry(registry_documents)

    records = list_of_size(extraction["extractions"], MAX_OBJECTS, "extractions")
    cities = set()
    sensors = set()
    locations = set()
    used_paths = set()
    prepared = []
    objects = []
    request_count = 0
    for row in records:
        row = object_dict(row, "extraction row")
        city = row["city_id"]
        require(
            type(city) is str and city in CITIES and city not in cities,
            "Unexpected or duplicate city.",
        )
        sensor = integer(row["sensor_id"], 1, 2**63 - 1, "sensor ID")
        location = integer(row["location_id"], 1, 2**63 - 1, "location ID")
        require(
            sensor not in sensors and location not in locations,
            "Duplicate sensor or location.",
        )
        validate_identity(registry_inventory, city, sensor, location)
        cities.add(city)
        sensors.add(sensor)
        locations.add(location)
        require(
            row["status"] == "success"
            and row["parameter"] == PARAMETER
            and row["unit"] == UNIT
            and row["registry_type"] == "development_pilot"
            and row["datetime_from"] == start
            and row["datetime_to"] == end
            and row["request_budget_protected"] is True
            and row["request_budget_reconciled"] is True,
            "Extraction row metadata mismatch.",
        )
        require(
            local_path(root, row["registry_dir"], registry_prefix) == registry_path,
            "Extraction registry path mismatch.",
        )
        count = integer(
            row["measurement_count"],
            1,
            MAX_MEASUREMENTS_PER_OBJECT,
            "measurement count",
        )
        request_count += integer(row["api_requests_made"], 1, 30, "row requests")
        for field in ("pages_retrieved", "pages_validated"):
            equal_int(row[field], 1, field)
        equal_int(row["api_reported_total"], count, "API reported count")
        source_path = local_path(
            root, list_of_size(row["raw_file_paths"], 1, "raw paths")[0], bronze_prefix
        )
        require(
            source_path.parent == root / bronze_prefix / f"sensor_id={sensor}"
            and source_path.suffix == ".json"
            and source_path in snapshot_files
            and source_path not in used_paths,
            "Bronze source path mismatch.",
        )
        used_paths.add(source_path)
        raw = read_bounded(root, source_path, MAX_RAW_PER_OBJECT)
        raw_hash = sha256(raw)
        require(raw_hash == snapshot_files[source_path], "Bronze checksum mismatch.")
        payload = parse_json(raw, "raw payload")
        list_of_size(payload["results"], count, "raw measurements")
        meta = object_dict(payload["meta"], "raw metadata")
        equal_int(meta["page"], 1, "raw page")
        equal_int(meta["found"], count, "raw total")
        key = (
            f"raw/openaq/measurements/parameter={PARAMETER}/date={day_text}/"
            f"city={city}/sensor_id={sensor}/run_id={extraction_id}/page_0001.json.gz"
        )
        obj = PreparedObject(key, _compress(raw), len(raw), raw_hash)
        prepared.append(obj)
        objects.append(
            {
                "city_id": city,
                "sensor_id": sensor,
                "location_id": location,
                "page_number": 1,
                "key": key,
                "measurement_count": count,
                "original_size_bytes": obj.original_size_bytes,
                "compressed_size_bytes": obj.size_bytes,
                "original_sha256": obj.original_sha256_hex,
                "compressed_sha256": obj.sha256_hex,
            }
        )

    require(
        cities == CITIES and used_paths == set(snapshot_files), "Incomplete inventory."
    )
    require(
        request_count == total_requests
        and sum(o["measurement_count"] for o in objects) == total,
        "Measurement or request reconciliation failed.",
    )
    original_bytes = sum(o["original_size_bytes"] for o in objects)
    compressed_bytes = sum(o["compressed_size_bytes"] for o in objects)
    read_allowance = compressed_bytes + len(objects)
    require(
        original_bytes <= MAX_RAW_TOTAL
        and compressed_bytes <= MAX_COMPRESSED_TOTAL
        and read_allowance <= MAX_DOWNLOAD_READ_BYTES,
        "Batch byte ceiling exceeded.",
    )
    objects.sort(key=lambda o: o["city_id"])
    prepared.sort(key=lambda o: o.key)
    # The exact candidate budget is separate from independent hard ceilings.
    plan = {
        "schema_version": 1,
        "plan_type": "daily_ingestion_candidate",
        "provider": "supabase",
        "endpoint": ENDPOINT,
        "region": REGION,
        "bucket": BUCKET,
        "extraction_run_id": extraction_id,
        "live_run_id": live_id,
        "measurement_date_utc": day_text,
        "parameter": PARAMETER,
        "unit": UNIT,
        "date_scope": f"{PARAMETER}:{day_text}",
        "historical_pilot_date": day_text in HISTORICAL_PILOT_DATES,
        "live_manifest_sha256": live_hash,
        "extraction_manifest_sha256": extraction_hash,
        "processing_manifest_sha256": processing_hash,
        "registry_file_sha256": registry_sha256,
        "total_measurements": total,
        "total_original_bytes": original_bytes,
        "total_compressed_bytes": compressed_bytes,
        "max_upload_attempts": len(objects),
        "max_download_attempts": len(objects),
        "max_cloud_requests": 2 * len(objects),
        "max_upload_bytes": compressed_bytes,
        "max_download_read_bytes": read_allowance,
        "hard_ceilings": {
            "objects": MAX_OBJECTS,
            "measurements_per_object": MAX_MEASUREMENTS_PER_OBJECT,
            "raw_bytes_per_object": MAX_RAW_PER_OBJECT,
            "compressed_bytes_per_object": MAX_COMPRESSED_PER_OBJECT,
            "raw_bytes_total": MAX_RAW_TOTAL,
            "compressed_bytes_total": MAX_COMPRESSED_TOTAL,
            "upload_attempts": MAX_UPLOADS,
            "download_attempts": MAX_DOWNLOADS,
            "cloud_requests": MAX_CLOUD_REQUESTS,
            "download_read_bytes": MAX_DOWNLOAD_READ_BYTES,
        },
        "allow_overwrite": False,
        "allow_delete": False,
        "allow_automatic_retry": False,
        "execution_authorized": False,
        "production_enabled": False,
        "objects": objects,
    }
    require(
        [o.key for o in prepared] == [o["key"] for o in objects],
        "Prepared inventory order mismatch.",
    )
    return plan, tuple(prepared)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--live-manifest",
        required=True,
        help="Successful local live run manifest; offline only.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        required=True,
        help="Required; no live execution mode exists.",
    )
    args = parser.parse_args(argv)
    try:
        plan, _ = prepare_daily_batch(args.live_manifest)
    except DailyIngestionError as error:
        print(
            json.dumps(
                {
                    "status": "blocked",
                    "reason": str(error),
                    "cloud_requests_made": 0,
                    "ledger_initialized": False,
                },
                ensure_ascii=False,
            )
        )
        return 1
    print(
        json.dumps(
            {
                "status": "success",
                "execution_mode": "offline_dry_run",
                "plan_sha256": plan_sha256(plan),
                "plan": plan,
                "cloud_requests_made": 0,
                "ledger_initialized": False,
                "live_execution_available": False,
            },
            ensure_ascii=False,
            indent=2,
            allow_nan=False,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
