"""Development-only measurement ingestion using trusted local test doubles."""

from unittest.mock import Mock

from aws_integration.lambda_config import validate_lambda_config
from aws_integration.lambda_handler import (
    validate_runtime_safety,
    validate_lambda_context,
    get_remaining_execution_time,
    LambdaExecutionBudgetError,
)
from extraction_manifest import build_extraction_manifest, validate_run_id
from openaq_measurements import fetch_sensor_measurements, MeasurementExtractionError
from run_extraction import create_manifest_record, apply_extraction_metadata, utc_now


def make_execution_guard(context, config):
    """Check the remaining budget before each guarded extraction operation."""
    minimum = config["extraction"]["minimum_remaining_time_ms"]
    maximum = config["function"]["timeout_seconds"] * 1000

    def guard(required_ms):
        if type(required_ms) is not int or required_ms < 0:
            raise ValueError("Invalid required execution time.")
        remaining = get_remaining_execution_time(context)
        if remaining > maximum:
            raise ValueError("Remaining time exceeds configured timeout.")
        if remaining < max(minimum, required_ms):
            raise LambdaExecutionBudgetError("Insufficient remaining execution time.")

    return guard


def execute_ingestion(
    *,
    config,
    request,
    context,
    run_id,
    plan,
    registries,
    session_factory,
    raw_storage_callback,
):
    """Execute a prevalidated development plan; return an in-memory manifest.

    Both injected dependencies must be trusted local mocks, without real
    network or storage side effects. This is not a security sandbox.
    """
    config = validate_lambda_config(config)
    validate_runtime_safety(config, request)
    validate_lambda_context(context)
    validate_run_id(run_id)
    if not isinstance(session_factory, Mock) or not isinstance(
        raw_storage_callback, Mock
    ):
        raise ValueError("Trusted local mock dependencies are required.")
    if registries.get("registry_type") != "development_pilot":
        raise ValueError("Development pilot registry required.")
    if (
        not isinstance(plan, list)
        or not 1 <= len(plan) <= config["extraction"]["max_sensors"]
    ):
        raise ValueError("Invalid ingestion plan size.")
    ids = [item["sensor_id"] for item in plan]
    if len(ids) != len(set(ids)):
        raise ValueError("Duplicate sensors in ingestion plan.")
    for item in plan:
        sensor, location = item["sensor"], item["location"]
        if (
            sensor.get("production_enabled") is not False
            or location.get("production_enabled") is not False
            or sensor.get("pipeline_enabled") is not True
            or sensor.get("development_ingestion_eligible") is not True
            or sensor.get("sensor_id") != item["sensor_id"]
            or sensor.get("location_id") != location.get("location_id")
            or item["parameter"] != request.parameter
            or sensor.get("parameter") != request.parameter
        ):
            raise ValueError("Unsafe or inconsistent sensor plan.")
    guard = make_execution_guard(context, config)
    records = []
    stop_reason = None
    for item in plan:
        record = create_manifest_record(
            item, registries, request.datetime_from, request.datetime_to
        )
        if stop_reason is not None:
            record.update(started_at=None, status="not_processed", error=stop_reason)
            records.append(record)
            continue
        try:
            guard(config["extraction"]["minimum_remaining_time_ms"])
            result = fetch_sensor_measurements(
                sensor_id=item["sensor_id"],
                datetime_from=request.datetime_from,
                datetime_to=request.datetime_to,
                limit=config["extraction"]["page_limit"],
                session_factory=session_factory,
                raw_storage_callback=raw_storage_callback,
                execution_guard=guard,
            )
            apply_extraction_metadata(record, result)
            record["status"] = "success" if result["measurements"] else "no_data"
        except MeasurementExtractionError as error:
            apply_extraction_metadata(record, error.partial_result)
            record["error"] = "Measurement extraction failed."
            stop_reason = f"Extraction failed for sensor {item['sensor_id']}."
        except KeyboardInterrupt as error:
            partial = getattr(error, "partial_result", None)
            if partial is not None:
                apply_extraction_metadata(record, partial)
            record["status"] = "interrupted"
            record["error"] = stop_reason = "Simulation interrupted."
        except Exception as error:
            record["error"] = type(error).__name__
            stop_reason = f"Extraction stopped for sensor {item['sensor_id']}."
        finally:
            record["completed_at"] = utc_now()
            records.append(record)
    manifest = build_extraction_manifest(records, run_id=run_id)
    return {
        "status": "simulation_failed" if stop_reason else "simulation_success",
        "execution_mode": "simulation",
        "production_approved": False,
        "execution_coordination_performed": False,
        "stop_reason": stop_reason,
        "manifest": manifest,
        "metrics": {
            "sensors_processed": manifest["processed_sensors"],
            "measurements_retrieved": manifest["total_measurements"],
            "pages_retrieved": manifest["total_pages_retrieved"],
            "simulated_openaq_request_attempts": manifest["total_api_requests"],
        },
    }
