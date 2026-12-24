import argparse
import json
import re

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from aws_integration.lambda_config import (
    DEFAULT_CONFIG_PATH,
    LambdaConfigError,
    load_lambda_config,
)

from aws_integration.lambda_event import (
    DEFAULT_EVENT_PATH,
    LambdaEventError,
    reject_duplicate_keys,
    reject_invalid_json_constant,
    validate_lambda_event,
)

# ==================================================
# CONSTANTS
# ==================================================

REQUEST_ID_PATTERN = re.compile(r"[a-zA-Z0-9_-]{1,128}")

RUN_ID_PATTERN = re.compile(r"[0-9]{8}T[0-9]{12}Z_[a-f0-9]{12}")


# ==================================================
# CUSTOM EXCEPTIONS
# ==================================================


class LambdaHandlerError(RuntimeError):
    """Raised when Lambda handler execution fails."""


class LambdaSafetyError(LambdaHandlerError):
    """Raised when execution violates safety rules."""


class LambdaContextError(LambdaHandlerError):
    """Raised when Lambda context is invalid."""


class LambdaExecutionBudgetError(LambdaHandlerError):
    """Raised when remaining execution time is insufficient."""


# ==================================================
# LOCAL LAMBDA CONTEXT
# ==================================================


class LocalLambdaContext:
    """Local simulation of the AWS Lambda context."""

    def __init__(
        self,
        remaining_time_ms=300000,
        request_id=None,
    ):

        self.aws_request_id = (
            request_id if request_id is not None else f"local-{uuid4().hex}"
        )

        self.remaining_time_ms = remaining_time_ms

    def get_remaining_time_in_millis(self):

        return self.remaining_time_ms


# ==================================================
# RUNTIME SAFETY VALIDATION
# ==================================================


def validate_runtime_safety(config, request):

    if config["environment"] != "development":

        raise LambdaSafetyError("Only development execution is permitted.")

    safety = config["safety"]

    if safety["production_enabled"] is not False:

        raise LambdaSafetyError("Production execution is prohibited.")

    if safety["cloud_execution_enabled"] is not False:

        raise LambdaSafetyError("Cloud execution is prohibited.")

    if safety["live_api_requests_enabled"] is not False:

        raise LambdaSafetyError("Live API requests are prohibited.")

    if safety["require_execution_coordination"] is not True:

        raise LambdaSafetyError("Execution coordination must remain required.")

    if config["schedule"]["enabled"] is not False:

        raise LambdaSafetyError("Live scheduling is prohibited.")

    if request.execution_mode != "simulation":

        raise LambdaSafetyError("Only simulation execution is permitted.")

    if request.parameter != config["extraction"]["parameter"]:

        raise LambdaSafetyError("Event parameter does not match configuration.")


# ==================================================
# LAMBDA CONTEXT VALIDATION
# ==================================================


def validate_lambda_context(context):

    if context is None:

        raise LambdaContextError("Lambda context is required.")

    request_id = getattr(
        context,
        "aws_request_id",
        None,
    )

    if type(request_id) is not str or REQUEST_ID_PATTERN.fullmatch(request_id) is None:

        raise LambdaContextError("Invalid Lambda request ID.")

    remaining_time_method = getattr(
        context,
        "get_remaining_time_in_millis",
        None,
    )

    if not callable(remaining_time_method):

        raise LambdaContextError(
            "Lambda context must provide " "get_remaining_time_in_millis()."
        )

    return request_id


# ==================================================
# EXECUTION TIME VALIDATION
# ==================================================


def get_remaining_execution_time(context):

    try:

        remaining_time_ms = context.get_remaining_time_in_millis()

    except Exception as error:

        raise LambdaContextError(
            "Unable to obtain remaining execution time."
        ) from error

    if type(remaining_time_ms) is not int or remaining_time_ms < 0:

        raise LambdaContextError(
            "Remaining execution time must be " "a non-negative integer."
        )

    return remaining_time_ms


def validate_execution_time(context, config):

    remaining_time_ms = get_remaining_execution_time(context)

    minimum_time_ms = config["extraction"]["minimum_remaining_time_ms"]

    maximum_time_ms = config["function"]["timeout_seconds"] * 1000

    if remaining_time_ms > maximum_time_ms:

        raise LambdaContextError(
            "Remaining execution time exceeds " "the configured Lambda timeout."
        )

    if remaining_time_ms < minimum_time_ms:

        raise LambdaExecutionBudgetError(
            "Insufficient remaining execution time: "
            f"{remaining_time_ms} ms available; "
            f"{minimum_time_ms} ms required."
        )

    return remaining_time_ms


# ==================================================
# EXECUTION IDENTITY
# ==================================================


def build_execution_key(config, request):

    source = config["extraction"]["source"]

    environment = config["environment"]

    return (
        f"{source}:"
        f"{environment}:"
        f"{request.parameter}:"
        f"{request.extraction_date}"
    )


def generate_run_id():

    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    unique_suffix = uuid4().hex[:12]

    run_id = f"{timestamp}_{unique_suffix}"

    if RUN_ID_PATTERN.fullmatch(run_id) is None:

        raise LambdaHandlerError("Generated run ID has an invalid format.")

    return run_id


# ==================================================
# INGESTION PLAN
# ==================================================


def build_ingestion_plan(config, request):

    extraction = config["extraction"]

    return {
        "source": extraction["source"],
        "parameter": request.parameter,
        "extraction_date": request.extraction_date,
        "datetime_from": request.datetime_from,
        "datetime_to": request.datetime_to,
        "page_limit": extraction["page_limit"],
        "max_sensors": extraction["max_sensors"],
        "timezone": config["schedule"]["timezone"],
        "execution_mode": request.execution_mode,
        "registry_loading": "not_implemented",
        "execution_coordination": "not_implemented",
        "openaq_extraction": "not_implemented",
        "s3_storage": "not_implemented",
    }


# ==================================================
# STRUCTURED SIMULATION RESPONSE
# ==================================================


def build_simulation_response(
    config,
    request,
    request_id,
    execution_key,
    run_id,
    remaining_time_ms,
    ingestion_plan,
):

    return {
        "status": "simulation_success",
        "environment": config["environment"],
        "function_name": config["function"]["name"],
        "execution_mode": request.execution_mode,
        "execution_identity": {
            "execution_key": execution_key,
            "run_id": run_id,
            "aws_request_id": request_id,
        },
        "request": request.to_dict(),
        "execution_budget": {
            "configured_timeout_ms": (config["function"]["timeout_seconds"] * 1000),
            "remaining_time_ms": remaining_time_ms,
            "minimum_required_time_ms": (
                config["extraction"]["minimum_remaining_time_ms"]
            ),
            "validation_status": "passed",
        },
        "ingestion_plan": ingestion_plan,
        "safety": {
            "production_enabled": False,
            "production_approved": False,
            "cloud_execution_enabled": False,
            "live_api_requests_enabled": False,
            "execution_coordination_required": True,
            "execution_coordination_performed": False,
        },
        "metrics": {
            "sensors_processed": 0,
            "measurements_retrieved": 0,
            "pages_retrieved": 0,
            "openaq_requests_made": 0,
            "aws_requests_made": 0,
            "s3_objects_created": 0,
            "aws_resources_created": 0,
        },
    }


# ==================================================
# HANDLER EXECUTION
# ==================================================


def execute_handler(
    event,
    context,
    *,
    config_path=DEFAULT_CONFIG_PATH,
    reference_time=None,
):

    # Step 1: Load and validate configuration.
    config = load_lambda_config(config_path)

    # Step 2: Validate the incoming event.
    request = validate_lambda_event(
        event,
        reference_time=reference_time,
    )

    # Step 3: Enforce development safety.
    validate_runtime_safety(
        config,
        request,
    )

    # Step 4: Validate invocation context.
    request_id = validate_lambda_context(context)

    # Step 5: Validate execution budget.
    remaining_time_ms = validate_execution_time(
        context,
        config,
    )

    # Step 6: Generate execution identity.
    execution_key = build_execution_key(
        config,
        request,
    )

    run_id = generate_run_id()

    # Step 7: Prepare ingestion plan.
    ingestion_plan = build_ingestion_plan(
        config,
        request,
    )

    # Step 8: Return simulation response.
    return build_simulation_response(
        config=config,
        request=request,
        request_id=request_id,
        execution_key=execution_key,
        run_id=run_id,
        remaining_time_ms=remaining_time_ms,
        ingestion_plan=ingestion_plan,
    )


# ==================================================
# AWS LAMBDA ENTRY POINT
# ==================================================


def lambda_handler(event, context):

    return execute_handler(
        event,
        context,
    )


# ==================================================
# LOCAL EVENT READER
# ==================================================


def read_event_file(event_path):

    path = Path(event_path)

    try:

        with path.open(
            "r",
            encoding="utf-8",
        ) as file:

            return json.load(
                file,
                object_pairs_hook=reject_duplicate_keys,
                parse_constant=reject_invalid_json_constant,
            )

    except FileNotFoundError as error:

        raise LambdaEventError(f"Lambda event file not found: {path}") from error

    except json.JSONDecodeError as error:

        raise LambdaEventError(f"Invalid Lambda event JSON: {error}") from error

    except UnicodeDecodeError as error:

        raise LambdaEventError("Lambda event must use UTF-8 encoding.") from error

    except OSError as error:

        raise LambdaEventError(f"Unable to read Lambda event: {error}") from error


# ==================================================
# HANDLER SUMMARY
# ==================================================


def print_handler_summary(response):

    identity = response["execution_identity"]

    request = response["request"]

    budget = response["execution_budget"]

    print("=" * 65)
    print("AWS LAMBDA HANDLER SIMULATION")
    print("=" * 65)

    print(f"Status: {response['status']}")
    print(f"Environment: {response['environment']}")
    print(f"Function name: {response['function_name']}")
    print(f"Execution mode: {response['execution_mode']}")

    print("\nEXECUTION IDENTITY")
    print("-" * 65)

    print(f"Execution key: {identity['execution_key']}")

    print(f"Run ID: {identity['run_id']}")

    print(f"AWS request ID: {identity['aws_request_id']}")

    print("\nEXTRACTION WINDOW")
    print("-" * 65)

    print(f"Trigger: {request['trigger']}")
    print(f"Parameter: {request['parameter']}")

    print(f"Extraction date: {request['extraction_date']}")

    print(f"Datetime from: {request['datetime_from']}")

    print(f"Datetime to: {request['datetime_to']}")

    print("\nEXECUTION BUDGET")
    print("-" * 65)

    print("Configured timeout: " f"{budget['configured_timeout_ms']} ms")

    print("Remaining execution time: " f"{budget['remaining_time_ms']} ms")

    print("Minimum required time: " f"{budget['minimum_required_time_ms']} ms")

    print("Execution budget validation: PASSED")

    print("\nINGESTION PLAN")
    print("-" * 65)

    print(
        json.dumps(
            response["ingestion_plan"],
            indent=4,
        )
    )

    print("\nSAFETY AND EXECUTION METRICS")
    print("-" * 65)

    for key, value in response["safety"].items():

        print(f"{key}: {value}")

    for key, value in response["metrics"].items():

        print(f"{key}: {value}")

    print("\nVALIDATION SUMMARY")
    print("-" * 65)

    print("Configuration validation: PASSED")
    print("Event validation: PASSED")
    print("Runtime safety validation: PASSED")
    print("Context validation: PASSED")
    print("Execution budget validation: PASSED")
    print("Execution identity generation: PASSED")

    print("\nLAMBDA HANDLER SIMULATION COMPLETED")


# ==================================================
# COMMAND-LINE ENTRY POINT
# ==================================================


def main():

    parser = argparse.ArgumentParser(
        description="Run the local Lambda handler simulation."
    )

    parser.add_argument(
        "--event",
        type=Path,
        default=DEFAULT_EVENT_PATH,
        help="Path to the Lambda event JSON file.",
    )

    parser.add_argument(
        "--remaining-time-ms",
        type=int,
        default=300000,
        help="Simulated remaining Lambda execution time.",
    )

    args = parser.parse_args()

    try:

        event = read_event_file(args.event)

        context = LocalLambdaContext(
            remaining_time_ms=args.remaining_time_ms,
        )

        response = lambda_handler(
            event,
            context,
        )

        print_handler_summary(response)

        return 0

    except (
        LambdaConfigError,
        LambdaEventError,
        LambdaHandlerError,
    ) as error:

        print(f"LAMBDA HANDLER ERROR: {error}")

        return 1


if __name__ == "__main__":

    raise SystemExit(main())
