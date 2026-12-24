import argparse
import json
import re

from dataclasses import dataclass, asdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_EVENT_PATH = PROJECT_ROOT / "events" / "scheduled_event.json"

SUPPORTED_EVENT_VERSION = "1.0"

SUPPORTED_PARAMETER = "pm25"

SUPPORTED_EXECUTION_MODE = "simulation"

TRIGGER_SOURCES = {
    "scheduled": "aws.scheduler",
    "manual": "developer",
}

COMMON_FIELDS = {
    "event_version",
    "trigger",
    "source",
    "parameter",
    "execution_mode",
}

TRIGGER_FIELDS = {
    "scheduled": {"scheduled_time"},
    "manual": {"extraction_date"},
}

DATE_PATTERN = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")

TIMESTAMP_PATTERN = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
    r"T[0-9]{2}:[0-9]{2}:[0-9]{2}"
    r"(?:\.[0-9]{1,6})?"
    r"(?:Z|[+-][0-9]{2}:[0-9]{2})"
)


# ==================================================
# CUSTOM EXCEPTION
# ==================================================


class LambdaEventError(ValueError):
    """Raised when a Lambda event is invalid or unsafe."""


# ==================================================
# NORMALIZED INGESTION REQUEST
# ==================================================


@dataclass(frozen=True)
class IngestionRequest:

    event_version: str
    trigger: str
    source: str
    parameter: str
    execution_mode: str
    extraction_date: str
    datetime_from: str
    datetime_to: str
    scheduled_time: str | None

    def to_dict(self):

        return asdict(self)


# ==================================================
# STRICT JSON VALIDATION
# ==================================================


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        if key in result:

            raise LambdaEventError(f"Duplicate JSON event key: {key}")

        result[key] = value

    return result


def reject_invalid_json_constant(value):

    raise LambdaEventError(f"Invalid JSON constant: {value}")


# ==================================================
# EVENT STRUCTURE VALIDATION
# ==================================================


def validate_event_structure(event):

    if type(event) is not dict:

        raise LambdaEventError("Lambda event must be a JSON object.")

    trigger = event.get("trigger")

    if type(trigger) is not str or trigger not in TRIGGER_FIELDS:

        raise LambdaEventError("Unsupported or missing event trigger.")

    expected_fields = COMMON_FIELDS | TRIGGER_FIELDS[trigger]

    actual_fields = set(event)

    missing_fields = expected_fields - actual_fields

    unexpected_fields = actual_fields - expected_fields

    if missing_fields:

        raise LambdaEventError(
            "Event is missing required fields: " f"{', '.join(sorted(missing_fields))}"
        )

    if unexpected_fields:

        raise LambdaEventError(
            "Event contains unexpected fields: "
            f"{', '.join(sorted(map(str, unexpected_fields)))}"
        )

    for field in expected_fields:

        value = event[field]

        if type(value) is not str:

            raise LambdaEventError(f"Event field '{field}' must be a string.")

        if not value or value != value.strip():

            raise LambdaEventError(
                f"Event field '{field}' must be non-empty "
                "and contain no surrounding whitespace."
            )

    if event["event_version"] != SUPPORTED_EVENT_VERSION:

        raise LambdaEventError("Unsupported event version.")

    if event["source"] != TRIGGER_SOURCES[trigger]:

        raise LambdaEventError("Event source does not match the trigger.")

    if event["parameter"] != SUPPORTED_PARAMETER:

        raise LambdaEventError("Unsupported extraction parameter.")

    if event["execution_mode"] != SUPPORTED_EXECUTION_MODE:

        raise LambdaEventError("Only simulation execution is permitted.")


# ==================================================
# REFERENCE TIME VALIDATION
# ==================================================


def normalize_reference_time(reference_time=None):

    if reference_time is None:

        return datetime.now(timezone.utc)

    if not isinstance(reference_time, datetime):

        raise LambdaEventError("Reference time must be a datetime object.")

    if reference_time.tzinfo is None or reference_time.utcoffset() is None:

        raise LambdaEventError("Reference time must be timezone-aware.")

    try:

        return reference_time.astimezone(timezone.utc)

    except (ValueError, OverflowError) as error:

        raise LambdaEventError("Invalid reference time.") from error


# ==================================================
# SCHEDULED TIMESTAMP VALIDATION
# ==================================================


def parse_scheduled_time(value):

    if type(value) is not str or TIMESTAMP_PATTERN.fullmatch(value) is None:

        raise LambdaEventError(
            "Scheduled time must be an ISO 8601 " "timestamp with an explicit timezone."
        )

    # Reject invalid numeric timezone offsets.
    if not value.endswith("Z"):

        offset = value[-6:]

        hours = int(offset[1:3])
        minutes = int(offset[4:6])

        if hours > 23 or minutes > 59:

            raise LambdaEventError("Invalid scheduled timezone offset.")

    try:

        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))

        return timestamp.astimezone(timezone.utc)

    except (ValueError, OverflowError) as error:

        raise LambdaEventError("Invalid scheduled timestamp.") from error


# ==================================================
# MANUAL EXTRACTION DATE VALIDATION
# ==================================================


def parse_extraction_date(value):

    if type(value) is not str or DATE_PATTERN.fullmatch(value) is None:

        raise LambdaEventError("Extraction date must use YYYY-MM-DD format.")

    try:

        return date.fromisoformat(value)

    except ValueError as error:

        raise LambdaEventError("Invalid extraction calendar date.") from error


# ==================================================
# DATE RESOLUTION
# ==================================================


def resolve_extraction_date(event, reference_time):

    scheduled_time = None

    if event["trigger"] == "scheduled":

        scheduled_time = parse_scheduled_time(event["scheduled_time"])

        if scheduled_time > reference_time:

            raise LambdaEventError("Future scheduled timestamps are not allowed.")

        try:

            extraction_date = scheduled_time.date() - timedelta(days=1)

        except OverflowError as error:

            raise LambdaEventError("Unable to resolve previous UTC day.") from error

    else:

        extraction_date = parse_extraction_date(event["extraction_date"])

    if extraction_date >= reference_time.date():

        raise LambdaEventError("Extraction date must be a completed UTC day.")

    return extraction_date, scheduled_time


# ==================================================
# UTC EXTRACTION WINDOW
# ==================================================


def build_date_range(extraction_date):

    if type(extraction_date) is not date:

        raise LambdaEventError("Extraction date must be a date object.")

    try:

        next_date = extraction_date + timedelta(days=1)

    except OverflowError as error:

        raise LambdaEventError("Unable to build extraction date range.") from error

    datetime_from = f"{extraction_date.isoformat()}T00:00:00Z"

    datetime_to = f"{next_date.isoformat()}T00:00:00Z"

    return datetime_from, datetime_to


def format_utc_timestamp(timestamp):

    return timestamp.isoformat().replace(
        "+00:00",
        "Z",
    )


# ==================================================
# PUBLIC EVENT VALIDATOR
# ==================================================


def validate_lambda_event(event, reference_time=None):

    validate_event_structure(event)

    reference_time = normalize_reference_time(reference_time)

    extraction_date, scheduled_time = resolve_extraction_date(
        event,
        reference_time,
    )

    datetime_from, datetime_to = build_date_range(extraction_date)

    return IngestionRequest(
        event_version=event["event_version"],
        trigger=event["trigger"],
        source=event["source"],
        parameter=event["parameter"],
        execution_mode=event["execution_mode"],
        extraction_date=extraction_date.isoformat(),
        datetime_from=datetime_from,
        datetime_to=datetime_to,
        scheduled_time=(
            format_utc_timestamp(scheduled_time) if scheduled_time is not None else None
        ),
    )


# ==================================================
# EVENT FILE LOADER
# ==================================================


def load_lambda_event(
    event_path=DEFAULT_EVENT_PATH,
    reference_time=None,
):

    path = Path(event_path)

    try:

        with path.open("r", encoding="utf-8") as file:

            event = json.load(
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

    return validate_lambda_event(
        event,
        reference_time=reference_time,
    )


# ==================================================
# EVENT SUMMARY
# ==================================================


def print_event_summary(request):

    print("=" * 65)
    print("AWS LAMBDA EVENT VALIDATION")
    print("=" * 65)

    print(f"Event version: {request.event_version}")
    print(f"Trigger: {request.trigger}")
    print(f"Source: {request.source}")
    print(f"Parameter: {request.parameter}")
    print(f"Execution mode: {request.execution_mode}")

    print("Scheduled time: " f"{request.scheduled_time or 'N/A'}")

    print("\nRESOLVED EXTRACTION WINDOW")
    print("-" * 65)

    print(f"Extraction date: {request.extraction_date}")
    print(f"Datetime from: {request.datetime_from}")
    print(f"Datetime to: {request.datetime_to}")
    print("Timezone: UTC")

    print("\nNORMALIZED INGESTION REQUEST")
    print("-" * 65)

    print(
        json.dumps(
            request.to_dict(),
            indent=4,
            ensure_ascii=False,
        )
    )

    print("\nVALIDATION SUMMARY")
    print("-" * 65)

    print("Event structure validation: PASSED")
    print("Event safety validation: PASSED")
    print("Extraction date validation: PASSED")
    print("UTC date range validation: PASSED")
    print("AWS requests made: 0")
    print("OpenAQ requests made: 0")
    print("AWS resources created: 0")

    print("\nLAMBDA EVENT VALIDATION COMPLETED")


# ==================================================
# COMMAND-LINE ENTRY POINT
# ==================================================


def main():

    parser = argparse.ArgumentParser(description="Validate a development Lambda event.")

    parser.add_argument(
        "--event",
        type=Path,
        default=DEFAULT_EVENT_PATH,
        help="Path to the Lambda event JSON file.",
    )

    args = parser.parse_args()

    try:

        request = load_lambda_event(args.event)

        print_event_summary(request)

        return 0

    except LambdaEventError as error:

        print(f"LAMBDA EVENT ERROR: {error}")

        return 1


if __name__ == "__main__":

    raise SystemExit(main())
