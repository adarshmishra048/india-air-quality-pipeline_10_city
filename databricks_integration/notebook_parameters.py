"""Offline validation of Databricks notebook job parameters."""

from __future__ import annotations

import hashlib
import json
import re

from datetime import date, datetime, timezone
from databricks_integration import notebook_approvals as approvals

# ============================================================
# INDEPENDENT SAFETY LIMITS
# ============================================================

MAX_PARAMETER_BYTES = 10_000

MAX_OBJECTS = 10

MAX_MEASUREMENTS_PER_OBJECT = 100

MAX_RAW_PER_OBJECT = 100_000
MAX_COMPRESSED_PER_OBJECT = 10_000

MAX_RAW_TOTAL = 1_000_000
MAX_COMPRESSED_TOTAL = 100_000

HISTORICAL_PILOT_DATES = frozenset(
    {
        "2026-12-15",
        "2026-12-28",
    }
)

EXPECTED_CITIES = frozenset(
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

PARAMETER_NAMES = frozenset(
    {
        "measurement_date_utc",
        "date_scope",
        "plan_sha256",
        "daily_ingestion_plan",
    }
)


class NotebookParameterError(RuntimeError):
    """Invalid or unsafe notebook parameters."""


def require(condition, message):

    if not condition:
        raise NotebookParameterError(message)


# ============================================================
# CANONICAL SERIALIZATION
# ============================================================


def canonical(value):

    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=False,
        separators=(",", ":"),
        allow_nan=False,
    ).encode("utf-8")


def sha256(value):

    return hashlib.sha256(value).hexdigest()


def validate_checksum(value):

    require(
        isinstance(value, str) and re.fullmatch(r"[0-9a-f]{64}", value) is not None,
        "Invalid SHA-256 checksum.",
    )

    return value


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate JSON key.",
        )

        result[key] = value

    return result


def reject_json_constant(value):

    raise NotebookParameterError("Non-finite JSON constants are prohibited.")


# ============================================================
# DATE AND SCOPE VALIDATION
# ============================================================


def validate_measurement_date(value):

    require(
        isinstance(value, str),
        "Measurement date must be a string.",
    )

    try:

        selected = date.fromisoformat(value)

    except ValueError as error:

        raise NotebookParameterError("Invalid measurement date.") from error

    require(
        selected.isoformat() == value,
        "Measurement date must use YYYY-MM-DD.",
    )

    require(
        selected < datetime.now(timezone.utc).date(),
        "Measurement date must be a completed UTC day.",
    )

    require(
        value not in HISTORICAL_PILOT_DATES,
        "Historical pilot dates are protected.",
    )

    return value


# ============================================================
# JOB PARAMETER VALIDATION
# ============================================================


def validate_notebook_parameters(parameters):
    """Validate parameter integrity without executing cloud operations."""

    require(
        type(parameters) is dict,
        "Notebook parameters must be a dictionary.",
    )

    require(
        set(parameters) in (PARAMETER_NAMES, PARAMETER_NAMES | {approvals.PARAMETER}),
        "Unexpected or missing notebook parameters.",
    )

    for value in parameters.values():

        require(
            isinstance(value, str),
            "Notebook parameter must be a string.",
        )

        try:

            size = len(value.encode("utf-8"))

        except UnicodeError as error:

            raise NotebookParameterError("Invalid parameter encoding.") from error

        require(
            0 < size <= MAX_PARAMETER_BYTES,
            "Notebook parameter size limit exceeded.",
        )

    measurement_date = validate_measurement_date(parameters["measurement_date_utc"])

    date_scope = f"pm25:{measurement_date}"

    require(
        parameters["date_scope"] == date_scope,
        "Notebook date scope mismatch.",
    )

    checksum = validate_checksum(parameters["plan_sha256"])

    raw_plan = parameters["daily_ingestion_plan"].encode("utf-8")

    require(
        sha256(raw_plan) == checksum,
        "Ingestion plan checksum mismatch.",
    )

    try:

        plan = json.loads(
            raw_plan,
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_json_constant,
        )

        require(
            type(plan) is dict,
            "Ingestion plan must be a JSON object.",
        )

        require(
            canonical(plan) == raw_plan,
            "Ingestion plan is not canonical JSON.",
        )

    except (
        ValueError,
        TypeError,
        UnicodeError,
        RecursionError,
        OverflowError,
    ) as error:

        raise NotebookParameterError("Invalid ingestion plan JSON.") from error

    require(
        type(plan.get("schema_version")) is int and plan["schema_version"] == 1,
        "Unsupported ingestion plan schema.",
    )

    expected_fields = {
        "plan_type": "daily_ingestion_candidate",
        "provider": "supabase",
        "bucket": "air-quality-raw",
        "parameter": "pm25",
        "unit": "µg/m³",
        "measurement_date_utc": measurement_date,
        "date_scope": date_scope,
    }

    for field, expected in expected_fields.items():

        require(
            plan.get(field) == expected,
            f"Ingestion plan field mismatch: {field}.",
        )

    for field in (
        "historical_pilot_date",
        "allow_overwrite",
        "allow_delete",
        "allow_automatic_retry",
        "execution_authorized",
        "production_enabled",
    ):

        require(
            plan.get(field) is False,
            f"Unsafe ingestion plan flag: {field}.",
        )

    optional = {}
    if approvals.PARAMETER in parameters:
        try:
            approvals.parse_bundle(parameters[approvals.PARAMETER], plan, checksum)
        except approvals.ApprovalError as error:
            raise NotebookParameterError("Invalid signed approval envelope.") from error
        optional[approvals.PARAMETER] = parameters[approvals.PARAMETER]

    return {
        **optional,
        "schema_version": 1,
        "status": "PARAMETERS_VALIDATED",
        "measurement_date_utc": measurement_date,
        "date_scope": date_scope,
        "plan_sha256": checksum,
        "plan": plan,
        "cloud_requests_made": 0,
        "live_download_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# DYNAMIC OBJECT INVENTORY VALIDATION
# ============================================================

EXPECTED_OBJECT_FIELDS = frozenset(
    {
        "city_id",
        "sensor_id",
        "location_id",
        "page_number",
        "key",
        "measurement_count",
        "original_size_bytes",
        "compressed_size_bytes",
        "original_sha256",
        "compressed_sha256",
    }
)


def validate_integer(value, minimum, maximum, field):

    require(
        type(value) is int and minimum <= value <= maximum,
        f"Invalid integer field: {field}.",
    )

    return value


def validate_run_id(value):

    require(
        isinstance(value, str)
        and re.fullmatch(
            r"[0-9]{8}T[0-9]{12}Z_[0-9a-f]{12}",
            value,
        )
        is not None,
        "Invalid run identifier.",
    )

    return value


def validate_object_inventory(plan):
    """Validate the complete daily object inventory offline."""

    require(
        type(plan) is dict,
        "Expected an ingestion plan dictionary.",
    )

    measurement_date = validate_measurement_date(plan.get("measurement_date_utc"))

    extraction_run_id = validate_run_id(plan.get("extraction_run_id"))

    validate_run_id(plan.get("live_run_id"))

    require(
        plan.get("parameter") == "pm25",
        "Unexpected inventory pollutant.",
    )

    objects = plan.get("objects")

    require(
        type(objects) is list and len(objects) == MAX_OBJECTS,
        "Expected exactly ten inventory objects.",
    )

    cities = set()
    sensors = set()
    locations = set()
    keys = set()

    total_measurements = 0
    total_original_bytes = 0
    total_compressed_bytes = 0

    ordered_cities = []

    for obj in objects:

        require(
            type(obj) is dict and set(obj) == EXPECTED_OBJECT_FIELDS,
            "Unexpected object inventory schema.",
        )

        city = obj["city_id"]

        require(
            type(city) is str and city in EXPECTED_CITIES and city not in cities,
            "Unexpected or duplicate city.",
        )

        sensor = validate_integer(
            obj["sensor_id"],
            1,
            2**63 - 1,
            "sensor_id",
        )

        location = validate_integer(
            obj["location_id"],
            1,
            2**63 - 1,
            "location_id",
        )

        require(
            sensor not in sensors,
            "Duplicate sensor identifier.",
        )

        require(
            location not in locations,
            "Duplicate location identifier.",
        )

        validate_integer(
            obj["page_number"],
            1,
            1,
            "page_number",
        )

        count = validate_integer(
            obj["measurement_count"],
            1,
            MAX_MEASUREMENTS_PER_OBJECT,
            "measurement_count",
        )

        original_bytes = validate_integer(
            obj["original_size_bytes"],
            1,
            MAX_RAW_PER_OBJECT,
            "original_size_bytes",
        )

        compressed_bytes = validate_integer(
            obj["compressed_size_bytes"],
            1,
            MAX_COMPRESSED_PER_OBJECT,
            "compressed_size_bytes",
        )

        validate_checksum(obj["original_sha256"])

        validate_checksum(obj["compressed_sha256"])

        expected_key = (
            "raw/openaq/measurements/"
            f"parameter=pm25/date={measurement_date}/"
            f"city={city}/sensor_id={sensor}/"
            f"run_id={extraction_run_id}/"
            "page_0001.json.gz"
        )

        key = obj["key"]

        require(
            type(key) is str and key == expected_key,
            "Unexpected Supabase object key.",
        )

        require(
            key not in keys,
            "Duplicate object key.",
        )

        cities.add(city)
        sensors.add(sensor)
        locations.add(location)
        keys.add(key)

        ordered_cities.append(city)

        total_measurements += count
        total_original_bytes += original_bytes
        total_compressed_bytes += compressed_bytes

    require(
        cities == EXPECTED_CITIES,
        "Incomplete city inventory.",
    )

    require(
        ordered_cities == sorted(ordered_cities),
        "Inventory must be ordered by city.",
    )

    require(
        total_original_bytes <= MAX_RAW_TOTAL,
        "Total original byte limit exceeded.",
    )

    require(
        total_compressed_bytes <= MAX_COMPRESSED_TOTAL,
        "Total compressed byte limit exceeded.",
    )

    expected_totals = {
        "total_measurements": total_measurements,
        "total_original_bytes": total_original_bytes,
        "total_compressed_bytes": total_compressed_bytes,
    }

    for field, expected in expected_totals.items():

        require(
            type(plan.get(field)) is int and plan[field] == expected,
            f"Inventory total mismatch: {field}.",
        )

    return {
        "schema_version": 1,
        "status": "INVENTORY_VALIDATED",
        "measurement_date_utc": measurement_date,
        "extraction_run_id": extraction_run_id,
        "object_count": len(objects),
        "city_count": len(cities),
        "sensor_count": len(sensors),
        "location_count": len(locations),
        "total_measurements": total_measurements,
        "total_original_bytes": total_original_bytes,
        "total_compressed_bytes": total_compressed_bytes,
        "cloud_requests_made": 0,
        "live_download_authorized": False,
        "automatic_retry_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# INDEPENDENT RESOURCE BUDGET VALIDATION
# ============================================================

MAX_UPLOADS = 10
MAX_DOWNLOADS = 10
MAX_CLOUD_REQUESTS = 20

MAX_DOWNLOAD_READ_BYTES = MAX_COMPRESSED_TOTAL + MAX_OBJECTS

MAX_NOTEBOOK_DOWNLOADS = 10

MAX_NOTEBOOK_DOWNLOAD_READ_BYTES = MAX_COMPRESSED_TOTAL + MAX_OBJECTS


def expected_hard_ceilings():
    """Return independent local safety ceilings."""

    return {
        "objects": MAX_OBJECTS,
        "measurements_per_object": (MAX_MEASUREMENTS_PER_OBJECT),
        "raw_bytes_per_object": MAX_RAW_PER_OBJECT,
        "compressed_bytes_per_object": (MAX_COMPRESSED_PER_OBJECT),
        "raw_bytes_total": MAX_RAW_TOTAL,
        "compressed_bytes_total": MAX_COMPRESSED_TOTAL,
        "upload_attempts": MAX_UPLOADS,
        "download_attempts": MAX_DOWNLOADS,
        "cloud_requests": MAX_CLOUD_REQUESTS,
        "download_read_bytes": MAX_DOWNLOAD_READ_BYTES,
    }


def validate_hard_ceilings(plan):
    """Reject modified or incomplete hard ceilings."""

    require(
        type(plan) is dict,
        "Expected an ingestion plan dictionary.",
    )

    ceilings = plan.get("hard_ceilings")

    expected = expected_hard_ceilings()

    require(
        type(ceilings) is dict,
        "Missing hard resource ceilings.",
    )

    require(
        set(ceilings) == set(expected),
        "Unexpected hard ceiling schema.",
    )

    for field, limit in expected.items():

        require(
            type(ceilings[field]) is int and ceilings[field] == limit,
            f"Hard ceiling mismatch: {field}.",
        )

    return dict(expected)


def validate_resource_budget(plan):
    """Validate candidate and notebook resource allowances."""

    inventory = validate_object_inventory(plan)

    ceilings = validate_hard_ceilings(plan)

    object_count = inventory["object_count"]

    compressed_bytes = inventory["total_compressed_bytes"]

    original_bytes = inventory["total_original_bytes"]

    download_read_bytes = compressed_bytes + object_count

    expected_budget = {
        "max_upload_attempts": object_count,
        "max_download_attempts": object_count,
        "max_cloud_requests": 2 * object_count,
        "max_upload_bytes": compressed_bytes,
        "max_download_read_bytes": download_read_bytes,
    }

    for field, expected in expected_budget.items():

        require(
            type(plan.get(field)) is int and plan[field] == expected,
            f"Candidate budget mismatch: {field}.",
        )

    require(
        object_count <= MAX_UPLOADS,
        "Upload request ceiling exceeded.",
    )

    require(
        object_count <= MAX_DOWNLOADS,
        "Verification download ceiling exceeded.",
    )

    require(
        2 * object_count <= MAX_CLOUD_REQUESTS,
        "Local ingestion request ceiling exceeded.",
    )

    require(
        compressed_bytes <= MAX_COMPRESSED_TOTAL,
        "Upload byte ceiling exceeded.",
    )

    require(
        download_read_bytes <= MAX_DOWNLOAD_READ_BYTES,
        "Verification read byte ceiling exceeded.",
    )

    require(
        original_bytes <= MAX_RAW_TOTAL,
        "Original byte ceiling exceeded.",
    )

    # Reserve the overflow probe for each bounded decompression.
    decompressed_read_bytes = original_bytes + object_count
    require(
        decompressed_read_bytes <= MAX_RAW_TOTAL,
        "Notebook decompression read ceiling exceeded.",
    )

    # Notebook downloads are a separate operation.
    # They must not be confused with local verification
    # downloads that already occurred during ingestion.

    require(
        object_count <= MAX_NOTEBOOK_DOWNLOADS,
        "Notebook download ceiling exceeded.",
    )

    require(
        download_read_bytes <= MAX_NOTEBOOK_DOWNLOAD_READ_BYTES,
        "Notebook read byte ceiling exceeded.",
    )

    return {
        "schema_version": 1,
        "status": "RESOURCE_BUDGET_VALIDATED",
        "measurement_date_utc": inventory["measurement_date_utc"],
        "object_count": object_count,
        "hard_ceilings": ceilings,
        "local_ingestion_budget": {
            "max_upload_attempts": object_count,
            "max_download_attempts": object_count,
            "max_cloud_requests": 2 * object_count,
            "max_upload_bytes": compressed_bytes,
            "max_download_read_bytes": (download_read_bytes),
        },
        "notebook_download_budget": {
            "max_download_attempts": object_count,
            "max_cloud_requests": object_count,
            "max_download_read_bytes": (download_read_bytes),
            "max_decompressed_bytes": decompressed_read_bytes,
            "max_upload_attempts": 0,
            "max_delete_attempts": 0,
        },
        "combined_supabase_request_allowance": (3 * object_count),
        "cloud_requests_made": 0,
        "live_download_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


# ============================================================
# PROVIDER AND LINEAGE VALIDATION
# ============================================================

EXPECTED_PROVIDER = "supabase"

EXPECTED_ENDPOINT = "https://rardtflenoaiknactbkr.storage.supabase.co" "/storage/v1/s3"

EXPECTED_REGION = "ap-northeast-1"
EXPECTED_BUCKET = "air-quality-raw"

EXPECTED_PARAMETER = "pm25"
EXPECTED_UNIT = "µg/m³"

EXPECTED_REGISTRY_FILES = frozenset(
    {
        "cities.json",
        "locations.json",
        "sensors.json",
        "manifest.json",
    }
)

EXPECTED_LINEAGE_FIELDS = frozenset(
    {
        "live_manifest_sha256",
        "extraction_manifest_sha256",
        "processing_manifest_sha256",
    }
)

EXPECTED_PLAN_FIELDS = frozenset(
    {
        "schema_version",
        "plan_type",
        "provider",
        "endpoint",
        "region",
        "bucket",
        "extraction_run_id",
        "live_run_id",
        "measurement_date_utc",
        "parameter",
        "unit",
        "date_scope",
        "historical_pilot_date",
        "live_manifest_sha256",
        "extraction_manifest_sha256",
        "processing_manifest_sha256",
        "registry_file_sha256",
        "total_measurements",
        "total_original_bytes",
        "total_compressed_bytes",
        "max_upload_attempts",
        "max_download_attempts",
        "max_cloud_requests",
        "max_upload_bytes",
        "max_download_read_bytes",
        "hard_ceilings",
        "allow_overwrite",
        "allow_delete",
        "allow_automatic_retry",
        "execution_authorized",
        "production_enabled",
        "objects",
    }
)


def validate_plan_schema(plan):
    """Require the exact supported plan schema."""

    require(
        type(plan) is dict,
        "Expected an ingestion plan dictionary.",
    )

    require(
        set(plan) == EXPECTED_PLAN_FIELDS,
        "Unexpected or missing ingestion plan fields.",
    )

    require(
        type(plan["schema_version"]) is int and plan["schema_version"] == 1,
        "Unsupported plan schema version.",
    )

    require(
        plan["plan_type"] == "daily_ingestion_candidate",
        "Unexpected ingestion plan type.",
    )


def validate_provider(plan):
    """Require the independently configured provider."""

    require(
        type(plan) is dict,
        "Expected an ingestion plan dictionary.",
    )

    expected = {
        "provider": EXPECTED_PROVIDER,
        "endpoint": EXPECTED_ENDPOINT,
        "region": EXPECTED_REGION,
        "bucket": EXPECTED_BUCKET,
        "parameter": EXPECTED_PARAMETER,
        "unit": EXPECTED_UNIT,
    }

    for field, value in expected.items():

        require(
            type(plan.get(field)) is str and plan[field] == value,
            f"Provider configuration mismatch: {field}.",
        )

    return dict(expected)


def validate_lineage(plan):
    """Validate lineage metadata without reading artifacts."""

    require(
        type(plan) is dict,
        "Expected an ingestion plan dictionary.",
    )

    extraction_run_id = validate_run_id(plan.get("extraction_run_id"))

    live_run_id = validate_run_id(plan.get("live_run_id"))

    fingerprints = {}

    for field in sorted(EXPECTED_LINEAGE_FIELDS):

        fingerprints[field] = validate_checksum(plan.get(field))

    registry = plan.get("registry_file_sha256")

    require(
        type(registry) is dict and set(registry) == EXPECTED_REGISTRY_FILES,
        "Unexpected registry fingerprint inventory.",
    )

    registry_fingerprints = {}

    for filename in sorted(EXPECTED_REGISTRY_FILES):

        registry_fingerprints[filename] = validate_checksum(registry[filename])

    return {
        "schema_version": 1,
        "status": "LINEAGE_VALIDATED",
        "extraction_run_id": extraction_run_id,
        "live_run_id": live_run_id,
        **fingerprints,
        "registry_file_sha256": registry_fingerprints,
        "manifest_fingerprint_count": 3,
        "registry_fingerprint_count": 4,
        "artifact_provenance_verified": False,
        "cloud_requests_made": 0,
    }


# ============================================================
# COMBINED NOTEBOOK VALIDATION
# ============================================================


def validate_daily_notebook_request(parameters):
    """Validate the complete daily notebook request offline."""

    envelope = validate_notebook_parameters(parameters)

    plan = envelope["plan"]

    validate_plan_schema(plan)

    provider = validate_provider(plan)

    lineage = validate_lineage(plan)

    inventory = validate_object_inventory(plan)

    budget = validate_resource_budget(plan)

    require(
        inventory["measurement_date_utc"] == envelope["measurement_date_utc"],
        "Inventory measurement date mismatch.",
    )

    require(
        budget["measurement_date_utc"] == envelope["measurement_date_utc"],
        "Budget measurement date mismatch.",
    )

    require(
        inventory["extraction_run_id"] == lineage["extraction_run_id"],
        "Inventory lineage mismatch.",
    )

    require(
        inventory["object_count"] == budget["object_count"],
        "Inventory and budget object counts differ.",
    )

    return {
        "schema_version": 1,
        "status": "DAILY_NOTEBOOK_REQUEST_VALIDATED",
        **({approvals.PARAMETER: envelope[approvals.PARAMETER]} if approvals.PARAMETER in envelope else {}),
        "measurement_date_utc": envelope["measurement_date_utc"],
        "date_scope": envelope["date_scope"],
        "plan_sha256": envelope["plan_sha256"],
        "provider": provider,
        "lineage": lineage,
        "inventory": inventory,
        "budget": budget,
        "plan": plan,
        "parameter_integrity_verified": True,
        "plan_schema_verified": True,
        "provider_configuration_verified": True,
        "lineage_metadata_verified": True,
        "inventory_verified": True,
        "resource_budget_verified": True,
        "artifact_provenance_verified": False,
        "payload_integrity_verified": False,
        "execution_authorization_verified": False,
        "cloud_requests_made": 0,
        "live_download_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


def read_job_parameters(widgets):
    """Read exact legacy parameters plus optional signed approval widget.
    Empty default represents legacy mode; signed-only deployment rejects it.
    """
    for name in sorted(PARAMETER_NAMES | {approvals.PARAMETER}):
        widgets.text(name, "")
    result = {name: widgets.get(name) for name in sorted(PARAMETER_NAMES)}
    value = widgets.get(approvals.PARAMETER)
    if value != "":
        result[approvals.PARAMETER] = value
    return result
