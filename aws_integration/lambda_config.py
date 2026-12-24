import json

from pathlib import Path
from copy import deepcopy

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_CONFIG_PATH = PROJECT_ROOT / "config" / "lambda.json"


class LambdaConfigError(ValueError):
    """Raised when Lambda configuration is invalid or unsafe."""


# ==================================================
# APPROVED DEVELOPMENT CONFIGURATION
# ==================================================

EXPECTED_CONFIG = {
    "environment": "development",
    "function": {
        "name": "india-air-quality-ingestion",
        "runtime": "python3.14",
        "architecture": "x86_64",
        "region": "ap-south-1",
        "memory_mb": 256,
        "timeout_seconds": 300,
        "ephemeral_storage_mb": 512,
    },
    "schedule": {
        "enabled": False,
        "expression": "cron(0 2 * * ? *)",
        "timezone": "UTC",
    },
    "extraction": {
        "source": "openaq",
        "parameter": "pm25",
        "page_limit": 100,
        "max_sensors": 10,
        "date_policy": "previous_completed_utc_day",
        "minimum_remaining_time_ms": 90000,
    },
    "safety": {
        "production_enabled": False,
        "cloud_execution_enabled": False,
        "live_api_requests_enabled": False,
        "require_execution_coordination": True,
    },
}


# ==================================================
# STRICT JSON VALIDATION
# ==================================================


def reject_duplicate_keys(pairs):
    """Reject duplicate keys in JSON objects."""

    result = {}

    for key, value in pairs:

        if key in result:
            raise LambdaConfigError(f"Duplicate JSON configuration key: {key}")

        result[key] = value

    return result


def reject_invalid_json_constant(value):
    """Reject non-standard JSON constants."""

    raise LambdaConfigError(f"Invalid JSON constant: {value}")


# ==================================================
# CONFIGURATION STRUCTURE VALIDATION
# ==================================================


def validate_structure(actual, expected, path="lambda"):

    if type(actual) is not dict:

        raise LambdaConfigError(f"{path} must be a JSON object.")

    expected_keys = set(expected)
    actual_keys = set(actual)

    missing_keys = expected_keys - actual_keys
    unexpected_keys = actual_keys - expected_keys

    if missing_keys:

        raise LambdaConfigError(
            f"{path} is missing required fields: " f"{', '.join(sorted(missing_keys))}"
        )

    if unexpected_keys:

        raise LambdaConfigError(
            f"{path} contains unexpected fields: "
            f"{', '.join(sorted(map(str, unexpected_keys)))}"
        )

    for key, expected_value in expected.items():

        actual_value = actual[key]

        field_path = f"{path}.{key}"

        if type(expected_value) is dict:

            validate_structure(
                actual_value,
                expected_value,
                field_path,
            )

            continue

        # Strict type checking prevents True from being
        # accepted as integer 1, or False as integer 0.

        if type(actual_value) is not type(expected_value):

            raise LambdaConfigError(
                f"{field_path} must have type " f"{type(expected_value).__name__}."
            )

        if actual_value != expected_value:

            raise LambdaConfigError(
                f"{field_path} must be " f"{expected_value!r} in development mode."
            )


# ==================================================
# CROSS-FIELD VALIDATION
# ==================================================


def validate_execution_budget(config):
    """Validate relationships between execution limits."""

    timeout_seconds = config["function"]["timeout_seconds"]

    minimum_remaining_time_ms = config["extraction"]["minimum_remaining_time_ms"]

    timeout_ms = timeout_seconds * 1000

    if timeout_seconds <= 0:

        raise LambdaConfigError("Lambda timeout must be positive.")

    if not 0 < minimum_remaining_time_ms < timeout_ms:

        raise LambdaConfigError(
            "Minimum remaining execution time must be "
            "positive and smaller than the Lambda timeout."
        )


# ==================================================
# PUBLIC CONFIGURATION VALIDATOR
# ==================================================


def validate_lambda_config(config):
    """Validate the approved development configuration."""

    validate_structure(
        actual=config,
        expected=EXPECTED_CONFIG,
    )

    validate_execution_budget(config)

    # Return an independent configuration object.
    return deepcopy(config)


# ==================================================
# CONFIGURATION LOADER
# ==================================================


def load_lambda_config(config_path=DEFAULT_CONFIG_PATH):
    """Load and validate Lambda configuration from disk."""

    path = Path(config_path)

    try:

        with path.open("r", encoding="utf-8") as file:

            config = json.load(
                file,
                object_pairs_hook=reject_duplicate_keys,
                parse_constant=reject_invalid_json_constant,
            )

    except FileNotFoundError as error:

        raise LambdaConfigError(
            f"Lambda configuration file not found: {path}"
        ) from error

    except json.JSONDecodeError as error:

        raise LambdaConfigError(
            f"Invalid Lambda configuration JSON: {error}"
        ) from error

    except UnicodeDecodeError as error:

        raise LambdaConfigError(
            "Lambda configuration must use UTF-8 encoding."
        ) from error

    except OSError as error:

        raise LambdaConfigError(
            f"Unable to read Lambda configuration: {error}"
        ) from error

    return validate_lambda_config(config)


# ==================================================
# CONFIGURATION SUMMARY
# ==================================================


def print_lambda_config_summary(config):

    function = config["function"]
    schedule = config["schedule"]
    extraction = config["extraction"]
    safety = config["safety"]

    print("=" * 65)
    print("AWS LAMBDA DEVELOPMENT CONFIGURATION")
    print("=" * 65)

    print(f"Environment: {config['environment']}")

    print("\nFUNCTION CONFIGURATION")
    print("-" * 65)

    print(f"Function name: {function['name']}")
    print(f"Runtime: {function['runtime']}")
    print(f"Architecture: {function['architecture']}")
    print(f"Region: {function['region']}")
    print(f"Memory: {function['memory_mb']} MB")
    print(f"Timeout: {function['timeout_seconds']} seconds")
    print("Ephemeral storage: " f"{function['ephemeral_storage_mb']} MB")

    print("\nSCHEDULE CONFIGURATION")
    print("-" * 65)

    print(f"Schedule enabled: {schedule['enabled']}")
    print(f"Schedule expression: {schedule['expression']}")
    print(f"Timezone: {schedule['timezone']}")

    print("\nEXTRACTION CONFIGURATION")
    print("-" * 65)

    print(f"Source: {extraction['source']}")
    print(f"Parameter: {extraction['parameter']}")
    print(f"Page limit: {extraction['page_limit']}")
    print(f"Maximum sensors: {extraction['max_sensors']}")
    print(f"Date policy: {extraction['date_policy']}")

    print(
        "Minimum remaining execution time: "
        f"{extraction['minimum_remaining_time_ms']} ms"
    )

    print("\nSAFETY CONFIGURATION")
    print("-" * 65)

    print("Production enabled: " f"{safety['production_enabled']}")

    print("Cloud execution enabled: " f"{safety['cloud_execution_enabled']}")

    print("Live API requests enabled: " f"{safety['live_api_requests_enabled']}")

    print(
        "Execution coordination required: "
        f"{safety['require_execution_coordination']}"
    )

    print("\nVALIDATION SUMMARY")
    print("-" * 65)

    print("Configuration validation: PASSED")
    print("Execution budget validation: PASSED")
    print("Development safety validation: PASSED")
    print("AWS requests made: 0")
    print("OpenAQ requests made: 0")
    print("AWS resources created: 0")

    print("\nLAMBDA CONFIGURATION VALIDATION COMPLETED")


# ==================================================
# COMMAND-LINE ENTRY POINT
# ==================================================


def main():

    try:

        config = load_lambda_config()

        print_lambda_config_summary(config)

        return 0

    except LambdaConfigError as error:

        print(f"LAMBDA CONFIGURATION ERROR: {error}")

        return 1


if __name__ == "__main__":

    raise SystemExit(main())
