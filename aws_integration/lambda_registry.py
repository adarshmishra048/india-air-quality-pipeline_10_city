"""Development pilot registry integration for Lambda."""

from datetime import datetime, timezone

from aws_integration.lambda_config import validate_lambda_config
from aws_integration.lambda_handler import validate_runtime_safety

from registry_loader import load_registries

from run_extraction import (
    build_extraction_plan,
    validate_extraction_plan,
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


class LambdaRegistryError(ValueError):
    """Raised when Lambda registry validation fails."""


def load_ingestion_registry(
    *,
    registry_dir,
    config,
    request,
    reference_time=None,
):
    """Load and validate a development-only extraction plan."""

    config = validate_lambda_config(config)

    validate_runtime_safety(config, request)

    if reference_time is None:
        reference_time = datetime.now(timezone.utc)

    if not isinstance(reference_time, datetime) or reference_time.utcoffset() is None:
        raise LambdaRegistryError("Reference time must be timezone-aware.")

    reference_time = reference_time.astimezone(timezone.utc)

    registries = load_registries(registry_dir)

    if registries["registry_type"] != "development_pilot":
        raise LambdaRegistryError("Lambda requires a development pilot registry.")

    if not registries.get("manifest"):
        raise LambdaRegistryError("Development pilot manifest is required.")

    city_ids = {city["city_id"] for city in registries["cities"]}

    if city_ids != EXPECTED_CITIES:
        raise LambdaRegistryError("Registry does not contain the expected ten cities.")

    plan = build_extraction_plan(
        registries,
        request.parameter,
    )

    validate_extraction_plan(
        plan,
        registries,
        request.parameter,
        reference_time,
    )

    max_sensors = config["extraction"]["max_sensors"]

    if len(plan) > max_sensors:
        raise LambdaRegistryError("Maximum sensor limit exceeded.")

    if len(plan) != len(EXPECTED_CITIES):
        raise LambdaRegistryError("Exactly one sensor per city is required.")

    for item in plan:

        sensor = item["sensor"]
        location = item["location"]

        if sensor.get("production_enabled") is not False:
            raise LambdaRegistryError("Production sensor detected.")

        if location.get("production_enabled") is not False:
            raise LambdaRegistryError("Production location detected.")

        if sensor.get("development_ingestion_eligible") is not True:
            raise LambdaRegistryError("Sensor is not development eligible.")

        if item["parameter"] != "pm25":
            raise LambdaRegistryError("Unexpected pollutant.")

        if item["unit"] != "µg/m³":
            raise LambdaRegistryError("Unexpected measurement unit.")

    return {
        "registries": registries,
        "plan": plan,
        "summary": {
            "registry_type": registries["registry_type"],
            "registry_dir": registries["registry_dir"],
            "registry_run_id": registries["manifest"]["run_id"],
            "reference_time": reference_time.isoformat(),
            "total_cities": len(city_ids),
            "planned_sensors": len(plan),
            "parameter": request.parameter,
            "production_enabled_sensors": 0,
            "production_approved": False,
            "api_requests_made": 0,
            "aws_requests_made": 0,
            "validation_status": "passed",
        },
    }
