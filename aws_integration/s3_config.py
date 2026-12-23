"""Load and validate AWS development configuration."""

import json
import re
from pathlib import Path

DEFAULT_CONFIG_PATH = Path(__file__).resolve().parents[1] / "config" / "aws.json"


class AWSConfigError(ValueError):
    """Raised when AWS configuration is invalid."""


def require_object(parent, key):
    """Return a required configuration object."""

    value = parent.get(key)

    if not isinstance(value, dict):
        raise AWSConfigError(f"'{key}' must be a JSON object.")

    return value


def require_value(parent, key, expected):
    """Validate a required configuration value."""

    actual = parent.get(key)

    if type(actual) is not type(expected) or actual != expected:
        raise AWSConfigError(
            f"Invalid '{key}': expected {expected!r}, " f"received {actual!r}."
        )


def validate_bucket_name(bucket_name):
    """Validate our restricted S3 bucket naming convention."""

    if bucket_name is None:
        return

    if not isinstance(bucket_name, str):
        raise AWSConfigError("Bucket name must be a string or null.")

    if not re.fullmatch(
        r"india-air-quality-raw-[a-z0-9]+(?:-[a-z0-9]+)*",
        bucket_name,
    ):
        raise AWSConfigError(
            "Bucket name does not follow the project naming convention."
        )

    if not 3 <= len(bucket_name) <= 63:
        raise AWSConfigError("Bucket name must contain 3 to 63 characters.")

    reserved_suffixes = (
        "-s3alias",
        "--ol-s3",
        ".mrap",
        "--x-s3",
        "--table-s3",
    )

    if bucket_name.endswith(reserved_suffixes):
        raise AWSConfigError("Bucket name contains a reserved suffix.")


def validate_aws_config(config):
    """Validate AWS configuration and development safety."""

    if not isinstance(config, dict):
        raise AWSConfigError("AWS configuration must be a JSON object.")

    require_value(config, "environment", "development")
    require_value(config, "region", "ap-south-1")

    s3 = require_object(config, "s3")
    pipeline = require_object(config, "pipeline")
    safety = require_object(config, "safety")

    # S3 configuration.
    if "bucket_name" not in s3:
        raise AWSConfigError("Missing S3 bucket_name.")

    validate_bucket_name(s3["bucket_name"])

    require_value(s3, "storage_class", "STANDARD")
    require_value(s3, "server_side_encryption", "AES256")
    require_value(s3, "raw_prefix", "raw/openaq")
    require_value(s3, "metadata_prefix", "metadata")
    require_value(s3, "allow_overwrite", False)

    # Pipeline configuration.
    require_value(pipeline, "source", "openaq")
    require_value(pipeline, "timezone", "UTC")
    require_value(pipeline, "parameters", ["pm25"])
    require_value(pipeline, "production_enabled", False)

    # Cloud execution must remain disabled.
    require_value(safety, "cloud_execution_enabled", False)

    return config


def load_aws_config(config_path=DEFAULT_CONFIG_PATH):
    """Read and validate the AWS configuration file."""

    config_path = Path(config_path)

    try:
        with config_path.open(
            "r",
            encoding="utf-8",
        ) as file:
            config = json.load(file)

    except FileNotFoundError as error:
        raise AWSConfigError(f"Configuration file not found: {config_path}") from error

    except (OSError, UnicodeError, ValueError) as error:
        raise AWSConfigError(f"Unable to read configuration: {config_path}") from error

    return validate_aws_config(config)


def main():
    """Inspect the validated local AWS configuration."""

    config = load_aws_config()

    print("=" * 65)
    print("AWS CONFIGURATION VALIDATION")
    print("=" * 65)

    print(f"Environment: {config['environment']}")
    print(f"AWS region: {config['region']}")
    print(f"S3 bucket: {config['s3']['bucket_name']}")
    print(f"Storage class: {config['s3']['storage_class']}")
    print("Encryption: " f"{config['s3']['server_side_encryption']}")
    print(f"Raw prefix: {config['s3']['raw_prefix']}")
    print(f"Metadata prefix: {config['s3']['metadata_prefix']}")
    print(f"Overwrite allowed: {config['s3']['allow_overwrite']}")
    print(f"Data source: {config['pipeline']['source']}")
    print(f"Timezone: {config['pipeline']['timezone']}")
    print(f"Parameters: {config['pipeline']['parameters']}")
    print("Production enabled: " f"{config['pipeline']['production_enabled']}")
    print("Cloud execution enabled: " f"{config['safety']['cloud_execution_enabled']}")

    print("-" * 65)
    print("Configuration validation: PASSED")
    print("Development safety: PASSED")
    print("AWS API requests made: 0")
    print("Cloud resources created: 0")
    print("=" * 65)


if __name__ == "__main__":
    main()
