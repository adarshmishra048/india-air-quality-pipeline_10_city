"""Generate validated S3 object keys for the OpenAQ pipeline."""

import re
from datetime import date, datetime

from aws_integration.s3_config import load_aws_config


class S3KeyError(ValueError):
    """Raised when an S3 object key input is invalid."""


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

SUPPORTED_PARAMETERS = frozenset({"pm25"})

SUPPORTED_REGISTRY_FILES = frozenset(
    {
        "cities.json",
        "locations.json",
        "sensors.json",
    }
)


def validate_date(value):
    """Validate a UTC date in YYYY-MM-DD format."""

    if not isinstance(value, str):
        raise S3KeyError("Date must be a string.")

    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", value):
        raise S3KeyError("Date must use YYYY-MM-DD format.")

    try:
        date.fromisoformat(value)
    except ValueError as error:
        raise S3KeyError(f"Invalid date: {value}") from error

    return value


def validate_city(city):
    """Validate a supported city identifier."""

    if not isinstance(city, str) or city not in SUPPORTED_CITIES:
        raise S3KeyError(f"Unsupported city: {city!r}")

    return city


def validate_parameter(parameter):
    """Validate a supported pollutant parameter."""

    if not isinstance(parameter, str) or parameter not in SUPPORTED_PARAMETERS:
        raise S3KeyError(f"Unsupported parameter: {parameter!r}")

    return parameter


def validate_sensor_id(sensor_id):
    """Require a positive integer sensor ID."""

    if type(sensor_id) is not int or sensor_id <= 0:
        raise S3KeyError("Sensor ID must be a positive integer.")

    return sensor_id


def validate_page_number(page_number):
    """Require a positive integer API page number."""

    if type(page_number) is not int or page_number <= 0:
        raise S3KeyError("Page number must be a positive integer.")

    return page_number


def validate_run_id(run_id):
    """Validate a timestamp-based pipeline run identifier."""

    if not isinstance(run_id, str):
        raise S3KeyError("Run ID must be a string.")

    pattern = r"[0-9]{8}T[0-9]{12}Z_[a-f0-9]{12}"

    if not re.fullmatch(pattern, run_id):
        raise S3KeyError(
            "Run ID must contain a UTC timestamp "
            "and a 12-character hexadecimal suffix."
        )

    timestamp = run_id.split("_", 1)[0]

    try:
        datetime.strptime(
            timestamp,
            "%Y%m%dT%H%M%S%fZ",
        )
    except ValueError as error:
        raise S3KeyError(f"Invalid run ID timestamp: {timestamp}") from error

    return run_id


def validate_object_key(key):
    """Validate the generated project object key."""

    if not isinstance(key, str) or not key:
        raise S3KeyError("Object key cannot be empty.")

    if len(key.encode("utf-8")) > 1024:
        raise S3KeyError("Object key exceeds the S3 1024-byte limit.")

    if key.startswith("/") or key.endswith("/"):
        raise S3KeyError("Object key cannot start or end with a slash.")

    segments = key.split("/")

    if any(segment in ("", ".", "..") for segment in segments):
        raise S3KeyError("Object key contains an invalid path segment.")

    if not re.fullmatch(r"[a-zA-Z0-9_./=-]+", key):
        raise S3KeyError("Object key contains unsupported characters.")

    return key


class S3KeyBuilder:
    """Build deterministic S3 keys using validated configuration."""

    def __init__(self, config_path=None):

        if config_path is None:
            config = load_aws_config()
        else:
            config = load_aws_config(config_path)

        self.raw_prefix = config["s3"]["raw_prefix"]
        self.metadata_prefix = config["s3"]["metadata_prefix"]

    def measurement_key(
        self,
        *,
        parameter,
        measurement_date,
        city,
        sensor_id,
        run_id,
        page_number,
    ):
        """Build an object key for a raw measurement page."""

        parameter = validate_parameter(parameter)
        measurement_date = validate_date(measurement_date)
        city = validate_city(city)
        sensor_id = validate_sensor_id(sensor_id)
        run_id = validate_run_id(run_id)
        page_number = validate_page_number(page_number)

        key = (
            f"{self.raw_prefix}/measurements/"
            f"parameter={parameter}/"
            f"date={measurement_date}/"
            f"city={city}/"
            f"sensor_id={sensor_id}/"
            f"run_id={run_id}/"
            f"page_{page_number:04d}.json"
        )

        return validate_object_key(key)

    def sensor_metadata_key(
        self,
        *,
        extraction_date,
        city,
        sensor_id,
        run_id,
    ):
        """Build an object key for raw sensor metadata."""

        extraction_date = validate_date(extraction_date)
        city = validate_city(city)
        sensor_id = validate_sensor_id(sensor_id)
        run_id = validate_run_id(run_id)

        key = (
            f"{self.raw_prefix}/sensor_metadata/"
            f"date={extraction_date}/"
            f"city={city}/"
            f"sensor_id={sensor_id}/"
            f"run_id={run_id}/"
            "metadata.json"
        )

        return validate_object_key(key)

    def extraction_manifest_key(
        self,
        *,
        measurement_date,
        run_id,
    ):
        """Build an object key for an extraction manifest."""

        measurement_date = validate_date(measurement_date)
        run_id = validate_run_id(run_id)

        key = (
            f"{self.metadata_prefix}/extraction_manifests/"
            f"date={measurement_date}/"
            f"run_id={run_id}/"
            "manifest.json"
        )

        return validate_object_key(key)

    def daily_run_key(
        self,
        *,
        measurement_date,
        run_id,
    ):
        """Build an object key for a daily pipeline run."""

        measurement_date = validate_date(measurement_date)
        run_id = validate_run_id(run_id)

        key = (
            f"{self.metadata_prefix}/daily_pipeline_runs/"
            f"date={measurement_date}/"
            f"run_id={run_id}/"
            "manifest.json"
        )

        return validate_object_key(key)

    def registry_snapshot_key(
        self,
        *,
        snapshot_date,
        run_id,
        filename,
    ):
        """Build an object key for a registry snapshot."""

        snapshot_date = validate_date(snapshot_date)
        run_id = validate_run_id(run_id)

        if not isinstance(filename, str) or filename not in SUPPORTED_REGISTRY_FILES:
            raise S3KeyError(f"Unsupported registry filename: {filename!r}")

        key = (
            f"{self.metadata_prefix}/registry_snapshots/"
            f"date={snapshot_date}/"
            f"run_id={run_id}/"
            f"{filename}"
        )

        return validate_object_key(key)


def main():
    """Demonstrate local S3 object key generation."""

    builder = S3KeyBuilder()

    run_id = "20261222T073221908337Z_6a353d9f93f5"

    keys = {
        "Measurement page 1": builder.measurement_key(
            parameter="pm25",
            measurement_date="2026-12-21",
            city="delhi",
            sensor_id=12234778,
            run_id=run_id,
            page_number=1,
        ),
        "Measurement page 2": builder.measurement_key(
            parameter="pm25",
            measurement_date="2026-12-21",
            city="delhi",
            sensor_id=12234778,
            run_id=run_id,
            page_number=2,
        ),
        "Sensor metadata": builder.sensor_metadata_key(
            extraction_date="2026-12-22",
            city="delhi",
            sensor_id=12234778,
            run_id=run_id,
        ),
        "Extraction manifest": builder.extraction_manifest_key(
            measurement_date="2026-12-21",
            run_id=run_id,
        ),
        "Daily pipeline run": builder.daily_run_key(
            measurement_date="2026-12-21",
            run_id=run_id,
        ),
        "Registry snapshot": builder.registry_snapshot_key(
            snapshot_date="2026-12-22",
            run_id=run_id,
            filename="sensors.json",
        ),
    }

    print("=" * 75)
    print("S3 OBJECT KEY GENERATION")
    print("=" * 75)

    for label, key in keys.items():
        print(f"\n{label}:")
        print(key)

    if len(set(keys.values())) != len(keys):
        raise S3KeyError("Duplicate object keys detected.")

    print("\n" + "=" * 75)
    print(f"Object keys generated: {len(keys)}")
    print(f"Unique object keys: {len(set(keys.values()))}")
    print("Object key validation: PASSED")
    print("AWS API requests made: 0")
    print("Cloud resources created: 0")
    print("=" * 75)


if __name__ == "__main__":
    main()
