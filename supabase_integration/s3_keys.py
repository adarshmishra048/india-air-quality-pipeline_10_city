"""Generate and validate Supabase S3 object keys."""

import re

from datetime import date, datetime, timezone
from uuid import uuid4

from supabase_integration.s3_config import (
    RAW_PREFIX,
    METADATA_PREFIX,
)

SUPPORTED_CITIES = frozenset(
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

SUPPORTED_PARAMETERS = frozenset(
    {
        "pm25",
    }
)

SUPPORTED_REGISTRY_FILES = frozenset(
    {
        "cities.json",
        "locations.json",
        "sensors.json",
    }
)

MAX_KEY_LENGTH_BYTES = 1024

DATE_PATTERN = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

RUN_ID_PATTERN = re.compile(r"[0-9]{8}T[0-9]{12}Z_[a-f0-9]{12}")

KEY_PATTERN = re.compile(r"[a-zA-Z0-9_./=-]+")


class SupabaseKeyError(ValueError):
    """Raised when a Supabase object key is invalid."""


# ============================================================
# VALIDATION FUNCTIONS
# ============================================================


def validate_date(value):
    """Validate a calendar date in YYYY-MM-DD format."""

    if not isinstance(value, str):
        raise SupabaseKeyError("Date must be a string.")

    if not DATE_PATTERN.fullmatch(value):
        raise SupabaseKeyError("Date must use YYYY-MM-DD format.")

    try:
        date.fromisoformat(value)

    except ValueError as error:
        raise SupabaseKeyError("Invalid calendar date.") from error

    return value


def validate_city(city):
    """Validate a supported city identifier."""

    if not isinstance(city, str) or city not in SUPPORTED_CITIES:
        raise SupabaseKeyError("Unsupported city.")

    return city


def validate_parameter(parameter):
    """Validate a supported air quality parameter."""

    if not isinstance(parameter, str) or parameter not in SUPPORTED_PARAMETERS:
        raise SupabaseKeyError("Unsupported air quality parameter.")

    return parameter


def validate_sensor_id(sensor_id):
    """Require a positive integer sensor identifier."""

    if type(sensor_id) is not int or sensor_id <= 0:
        raise SupabaseKeyError("Sensor ID must be a positive integer.")

    return sensor_id


def validate_page_number(page_number):
    """Require a positive integer page number."""

    if type(page_number) is not int or page_number <= 0:
        raise SupabaseKeyError("Page number must be a positive integer.")

    return page_number


def validate_run_id(run_id):
    """Validate a UTC timestamp and hexadecimal run suffix."""

    if not isinstance(run_id, str):
        raise SupabaseKeyError("Run ID must be a string.")

    if not RUN_ID_PATTERN.fullmatch(run_id):
        raise SupabaseKeyError("Invalid run ID format.")

    timestamp, _ = run_id.split("_", 1)

    try:
        datetime.strptime(
            timestamp,
            "%Y%m%dT%H%M%S%fZ",
        )

    except ValueError as error:
        raise SupabaseKeyError("Invalid run ID timestamp.") from error

    return run_id


def validate_registry_filename(filename):
    """Allow only approved registry filenames."""

    if not isinstance(filename, str) or filename not in SUPPORTED_REGISTRY_FILES:
        raise SupabaseKeyError("Unsupported registry filename.")

    return filename


def validate_object_key(key):
    """Validate the syntax and size of an object key."""

    if not isinstance(key, str):
        raise SupabaseKeyError("Object key must be a string.")

    if not key:
        raise SupabaseKeyError("Object key cannot be empty.")

    if not KEY_PATTERN.fullmatch(key):
        raise SupabaseKeyError("Object key contains unsupported characters.")

    if len(key.encode("utf-8")) > MAX_KEY_LENGTH_BYTES:
        raise SupabaseKeyError("Object key exceeds the maximum byte length.")

    if key.startswith("/") or key.endswith("/"):
        raise SupabaseKeyError("Object key cannot start or end with a slash.")

    segments = key.split("/")

    if any(segment in ("", ".", "..") for segment in segments):
        raise SupabaseKeyError("Object key contains unsafe path segments.")

    return key


# ============================================================
# RUN ID GENERATION
# ============================================================


def generate_run_id():
    """Generate a UTC timestamp with a random hexadecimal suffix."""

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    suffix = uuid4().hex[:12]

    run_id = f"{timestamp}_{suffix}"

    return validate_run_id(run_id)


# ============================================================
# RAW MEASUREMENT OBJECT KEYS
# ============================================================


def build_measurement_key(
    *,
    parameter,
    measurement_date,
    city,
    sensor_id,
    run_id,
    page_number,
):
    """Build a compressed raw measurement object key."""

    parameter = validate_parameter(parameter)
    measurement_date = validate_date(measurement_date)
    city = validate_city(city)
    sensor_id = validate_sensor_id(sensor_id)
    run_id = validate_run_id(run_id)
    page_number = validate_page_number(page_number)

    key = (
        f"{RAW_PREFIX}/measurements/"
        f"parameter={parameter}/"
        f"date={measurement_date}/"
        f"city={city}/"
        f"sensor_id={sensor_id}/"
        f"run_id={run_id}/"
        f"page_{page_number:04d}.json.gz"
    )

    return validate_object_key(key)


# ============================================================
# SENSOR METADATA OBJECT KEYS
# ============================================================


def build_sensor_metadata_key(
    *,
    snapshot_date,
    city,
    sensor_id,
    run_id,
):
    """Build a sensor metadata object key."""

    snapshot_date = validate_date(snapshot_date)
    city = validate_city(city)
    sensor_id = validate_sensor_id(sensor_id)
    run_id = validate_run_id(run_id)

    key = (
        f"{RAW_PREFIX}/sensor_metadata/"
        f"date={snapshot_date}/"
        f"city={city}/"
        f"sensor_id={sensor_id}/"
        f"run_id={run_id}/"
        "metadata.json"
    )

    return validate_object_key(key)


# ============================================================
# EXTRACTION MANIFEST OBJECT KEYS
# ============================================================


def build_extraction_manifest_key(
    *,
    extraction_date,
    run_id,
):
    """Build an extraction manifest object key."""

    extraction_date = validate_date(extraction_date)
    run_id = validate_run_id(run_id)

    key = (
        f"{METADATA_PREFIX}/extraction_manifests/"
        f"date={extraction_date}/"
        f"run_id={run_id}/"
        "manifest.json"
    )

    return validate_object_key(key)


# ============================================================
# DAILY PIPELINE RUN OBJECT KEYS
# ============================================================


def build_daily_pipeline_run_key(
    *,
    pipeline_date,
    run_id,
):
    """Build a daily pipeline run manifest object key."""

    pipeline_date = validate_date(pipeline_date)
    run_id = validate_run_id(run_id)

    key = (
        f"{METADATA_PREFIX}/daily_pipeline_runs/"
        f"date={pipeline_date}/"
        f"run_id={run_id}/"
        "manifest.json"
    )

    return validate_object_key(key)


# ============================================================
# REGISTRY SNAPSHOT OBJECT KEYS
# ============================================================


def build_registry_snapshot_key(
    *,
    snapshot_date,
    run_id,
    filename,
):
    """Build a registry snapshot object key."""

    snapshot_date = validate_date(snapshot_date)
    run_id = validate_run_id(run_id)
    filename = validate_registry_filename(filename)

    key = (
        f"{METADATA_PREFIX}/registry_snapshots/"
        f"date={snapshot_date}/"
        f"run_id={run_id}/"
        f"{filename}"
    )

    return validate_object_key(key)
