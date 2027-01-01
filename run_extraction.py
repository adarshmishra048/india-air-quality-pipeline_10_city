import argparse

from pathlib import Path
from datetime import (
    date,
    datetime,
    timedelta,
    timezone,
)
from collections import Counter

from registry_loader import (
    load_registries,
    get_enabled_sensors_by_city,
)

from classify_sensor_freshness import (
    classify_freshness,
)

from openaq_measurements import (
    fetch_sensor_measurements,
    MeasurementExtractionError,
)

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    MEASUREMENT_STAGE,
)
from openaq_budgeted_session import create_budgeted_session

from extraction_manifest import (
    save_extraction_manifest,
)

from notifications.pipeline_control import require_pipeline_unpaused

# ==================================================
# EXTRACTION CONFIGURATION
# ==================================================

DEFAULT_REGISTRY_DIR = Path("config")

DEFAULT_PARAMETER = "pm25"

DEFAULT_DATE = "2026-12-15"

LIMIT = 100

SUPPORTED_PARAMETERS = (
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3",
)


def utc_now():

    return datetime.now(timezone.utc).isoformat()


# ==================================================
# COMMAND-LINE ARGUMENTS
# ==================================================


def parse_arguments():

    parser = argparse.ArgumentParser(
        description=("India Air Quality - " "Registry-driven measurement extraction")
    )

    parser.add_argument(
        "--registry-dir",
        type=Path,
        default=DEFAULT_REGISTRY_DIR,
        help="Directory containing registry JSON files.",
    )

    parser.add_argument(
        "--parameter",
        choices=SUPPORTED_PARAMETERS,
        default=DEFAULT_PARAMETER,
        help="Pollutant to extract.",
    )

    parser.add_argument(
        "--date",
        default=DEFAULT_DATE,
        help="UTC extraction date in YYYY-MM-DD format.",
    )

    execution_group = parser.add_mutually_exclusive_group()

    execution_group.add_argument(
        "--dry-run",
        action="store_true",
        help="Preview extraction without API requests.",
    )

    execution_group.add_argument(
        "--execute",
        action="store_true",
        help="Explicitly execute measurement extraction.",
    )

    return parser.parse_args()


# ==================================================
# DATE RANGE VALIDATION
# ==================================================


def build_date_range(date_string):

    try:

        extraction_date = date.fromisoformat(date_string)

    except ValueError as error:

        raise ValueError("Extraction date must use YYYY-MM-DD format.") from error

    if extraction_date.isoformat() != date_string:
        raise ValueError("Extraction date must use YYYY-MM-DD format.")

    today_utc = datetime.now(timezone.utc).date()

    if extraction_date >= today_utc:
        raise ValueError("Extraction requires a completed UTC day.")

    next_date = extraction_date + timedelta(days=1)

    datetime_from = f"{extraction_date.isoformat()}T00:00:00Z"

    datetime_to = f"{next_date.isoformat()}T00:00:00Z"

    return datetime_from, datetime_to


# ==================================================
# EXTRACTION PLAN
# ==================================================


def build_extraction_plan(
    registries,
    parameter,
):

    plan = []

    location_lookup = {
        location["location_id"]: location for location in registries["locations"]
    }

    for city in registries["cities"]:

        sensors = get_enabled_sensors_by_city(
            registries,
            city_id=city["city_id"],
            parameter=parameter,
        )

        for sensor in sensors:

            location = location_lookup[sensor["location_id"]]

            plan.append(
                {
                    "city_id": city["city_id"],
                    "city_name": city["city_name"],
                    "location_id": location["location_id"],
                    "location_name": location["location_name"],
                    "sensor_id": sensor["sensor_id"],
                    "parameter": sensor["parameter"],
                    "unit": sensor["unit"],
                    "sensor": sensor,
                    "location": location,
                }
            )

    return plan


# ==================================================
# EXECUTION SAFETY
# ==================================================


def validate_extraction_plan(
    plan,
    registries,
    parameter,
    reference_time,
):

    if not plan:
        raise ValueError("No enabled sensors found for extraction.")

    sensor_ids = [item["sensor_id"] for item in plan]

    if len(sensor_ids) != len(set(sensor_ids)):
        raise ValueError("Duplicate sensors in extraction plan.")

    is_pilot = registries["registry_type"] == "development_pilot"

    if is_pilot:

        if parameter != "pm25":
            raise ValueError("Development pilot supports PM2.5 only.")

        if len(plan) != len(registries["sensors"]):
            raise ValueError("Pilot extraction plan count mismatch.")

        expected_cities = {city["city_id"] for city in registries["cities"]}

        city_counts = Counter(item["city_id"] for item in plan)

        if set(city_counts) != expected_cities:
            raise ValueError("Pilot extraction city coverage mismatch.")

        if any(count != 1 for count in city_counts.values()):

            raise ValueError("Expected one pilot sensor per city.")

    for item in plan:

        sensor = item["sensor"]
        location = item["location"]

        sensor_id = sensor["sensor_id"]

        if sensor.get("production_enabled") is True:
            raise ValueError(f"Production sensor detected: {sensor_id}")

        if location.get("production_enabled") is True:
            raise ValueError(
                f"Production location detected: " f"{location['location_id']}"
            )

        if sensor["pipeline_enabled"] is not True:
            raise ValueError(f"Disabled sensor in plan: {sensor_id}")

        if sensor["parameter"] != parameter:
            raise ValueError(f"Parameter mismatch: {sensor_id}")

        if not is_pilot:
            continue

        freshness = classify_freshness(
            sensor,
            reference_time,
        )

        if freshness["status"] != "recent":
            raise ValueError(
                f"Pilot sensor {sensor_id} is no longer "
                f"recent according to stored metadata. "
                f"Status: {freshness['status']}. "
                f"Refresh sensor metadata before extraction."
            )

        item["freshness_age_hours"] = freshness["age_hours"]


# ==================================================
# DISPLAY EXECUTION PLAN
# ==================================================


def print_extraction_plan(
    plan,
    registries,
    parameter,
    datetime_from,
    datetime_to,
    dry_run,
    reference_time,
):

    print("=" * 65)
    print("INDIA AIR QUALITY - MULTI-CITY EXTRACTION")
    print("=" * 65)

    print(f"Registry directory: " f"{registries['registry_dir']}")

    print(f"Registry type: " f"{registries['registry_type']}")

    print(f"Execution mode: " f"{'DRY RUN' if dry_run else 'LIVE EXTRACTION'}")

    print(f"Parameter: {parameter}")
    print(f"Date range: {datetime_from} to {datetime_to}")
    print(f"Date timezone: UTC")
    print(f"Page limit: {LIMIT}")

    print(f"Freshness reference time: " f"{reference_time.isoformat()}")

    print("\n" + "=" * 65)
    print("EXTRACTION PLAN")
    print("=" * 65)

    for item in plan:

        print(
            f"{item['city_id']:15} "
            f"{item['sensor_id']:12} "
            f"{item['location_name']}"
        )

        print(f"  Parameter: {item['parameter']} | " f"Unit: {item['unit']}")

        if "freshness_age_hours" in item:

            print(
                f"  Stored metadata freshness: " f"{item['freshness_age_hours']} hours"
            )

    print("\n" + "=" * 65)
    print("EXTRACTION PLAN VALIDATION")
    print("=" * 65)

    print(f"Cities registered: " f"{len(registries['cities'])}")

    print(
        f"Cities with selected sensors: " f"{len({item['city_id'] for item in plan})}"
    )

    print(f"Planned sensors: {len(plan)}")

    print("Sensor ID uniqueness: PASSED")
    print("Location relationships: PASSED")
    print("Parameter validation: PASSED")
    print("Production safety: PASSED")

    if registries["registry_type"] == "development_pilot":

        print("Pilot manifest validation: PASSED")
        print("Pilot city coverage: PASSED")
        print("Stored metadata freshness: PASSED")
        print("Pilot unit validation: PASSED")


# ==================================================
# MANIFEST RECORD
# ==================================================


def create_manifest_record(
    item,
    registries,
    datetime_from,
    datetime_to,
):

    manifest = registries.get("manifest")

    return {
        "city_id": item["city_id"],
        "city_name": item["city_name"],
        "sensor_id": item["sensor_id"],
        "location_id": item["location_id"],
        "location_name": item["location_name"],
        "parameter": item["parameter"],
        "unit": item["unit"],
        "datetime_from": datetime_from,
        "datetime_to": datetime_to,
        "registry_dir": registries["registry_dir"],
        "registry_type": registries["registry_type"],
        "registry_run_id": (manifest["run_id"] if manifest is not None else None),
        "started_at": utc_now(),
        "completed_at": None,
        "status": "failed",
        "measurement_count": 0,
        "pages_retrieved": 0,
        "pages_validated": 0,
        "api_requests_made": 0,
        "api_reported_total": None,
        "raw_file_paths": [],
        "error": None,
    }


def apply_extraction_metadata(record, result):
    """Copy complete or partial extraction metadata."""

    record["measurement_count"] = len(result["measurements"])

    record["pages_retrieved"] = result["pages_retrieved"]

    record["pages_validated"] = result["pages_validated"]

    record["api_requests_made"] = result["api_requests_made"]

    record["api_reported_total"] = result["api_reported_total"]

    record["raw_file_paths"] = result["raw_file_paths"]


# ==================================================
# LIVE MEASUREMENT EXTRACTION
# ==================================================


def execute_extraction(
    plan,
    registries,
    datetime_from,
    datetime_to,
    *,
    request_budget=None,
):
    """Extract measurements using an optional shared per-run budget."""
    # Persistent pipeline pause protection.
    require_pipeline_unpaused()
    fetch_options = {}
    if request_budget is not None:
        if not isinstance(request_budget, OpenAQRequestBudget):
            raise TypeError("request_budget must be an OpenAQRequestBudget.")
        state = request_budget.snapshot()
        if not state["authorized"]:
            raise RequestAuthorizationError("Measurement budget is not authorized.")
        if state["measurement_remaining"] < len(plan):
            raise RequestBudgetExceeded(
                "Insufficient measurement budget for planned sensors."
            )

        def session_factory():
            return create_budgeted_session(
                budget=request_budget, stage=MEASUREMENT_STAGE
            )

        fetch_options["session_factory"] = session_factory

    manifest_records = []

    stop_reason = None

    print("\n" + "=" * 65)
    print("LIVE MEASUREMENT EXTRACTION")
    print("=" * 65)

    for index, item in enumerate(plan, start=1):

        sensor_id = item["sensor_id"]

        record = create_manifest_record(
            item,
            registries,
            datetime_from,
            datetime_to,
        )

        print("\n" + "-" * 65)

        print(f"Sensor {index}/{len(plan)}: " f"{sensor_id}")

        print(f"City: {item['city_name']}")
        print(f"Location: {item['location_name']}")

        before = request_budget.snapshot() if request_budget is not None else None

        try:

            result = fetch_sensor_measurements(
                sensor_id=sensor_id,
                datetime_from=datetime_from,
                datetime_to=datetime_to,
                limit=LIMIT,
                **fetch_options,
            )

            apply_extraction_metadata(
                record,
                result,
            )

            record["status"] = "success" if result["measurements"] else "no_data"

            print(f"Measurements retrieved: " f"{record['measurement_count']}")

            print(f"Pages retrieved: " f"{record['pages_retrieved']}")

            print(f"Pages validated: " f"{record['pages_validated']}")

            print(f"API request attempts: " f"{record['api_requests_made']}")

            print(f"Status: {record['status']}")

        except MeasurementExtractionError as error:

            apply_extraction_metadata(
                record,
                error.partial_result,
            )

            record["status"] = "failed"

            record["error"] = str(error)

            stop_reason = f"Extraction stopped after " f"sensor {sensor_id} failed."

            print(f"FAILED: {error}")

            print(f"Partial measurements preserved: " f"{record['measurement_count']}")

            print(f"Raw files preserved: " f"{len(record['raw_file_paths'])}")

        except KeyboardInterrupt as error:

            partial_result = getattr(
                error,
                "partial_result",
                None,
            )

            if partial_result is not None:

                apply_extraction_metadata(
                    record,
                    partial_result,
                )

            record["status"] = "interrupted"

            record["error"] = "Extraction interrupted by user."

            stop_reason = record["error"]

        except Exception as error:

            record["status"] = "failed"

            record["error"] = str(error)

            stop_reason = f"Unexpected extraction failure " f"for sensor {sensor_id}."

            print(f"FAILED: {error}")

        finally:

            if before is not None:
                after = request_budget.snapshot()
                consumed = (
                    after["measurement_reserved"] - before["measurement_reserved"]
                )
                total_consumed = after["total_reserved"] - before["total_reserved"]
                reported = record["api_requests_made"]
                reconciled = reported == consumed and total_consumed == consumed
                record.update(
                    request_budget_protected=True,
                    request_budget_reconciled=reconciled,
                    client_reported_api_attempts=reported,
                    request_budget_usage={
                        "before": before,
                        "after": after,
                        "measurement_requests_consumed": consumed,
                        "total_requests_consumed": total_consumed,
                    },
                )
                # Reservations are authoritative for protected transport attempts.
                record["api_requests_made"] = consumed
                if not reconciled:
                    message = "Measurement request accounting does not match budget reservations."
                    record["error"] = (
                        f"{record['error']} | {message}" if record["error"] else message
                    )
                    if record["status"] != "interrupted":
                        record["status"] = "failed"
                    stop_reason = stop_reason or message
                    print(f"FAILED: {message}")

            record["completed_at"] = utc_now()

            manifest_records.append(record)

        if stop_reason is not None:

            break

    for item in plan[len(manifest_records) :]:

        record = create_manifest_record(
            item,
            registries,
            datetime_from,
            datetime_to,
        )

        record["started_at"] = None

        record["status"] = "not_processed"

        record["error"] = stop_reason

        manifest_records.append(record)

    manifest_path = save_extraction_manifest(manifest_records)

    return (
        manifest_records,
        manifest_path,
        stop_reason,
    )


# ==================================================
# EXTRACTION SUMMARY
# ==================================================


def print_extraction_summary(
    records,
    manifest_path,
    stop_reason,
):

    status_counts = Counter(record["status"] for record in records)

    city_measurement_counts = Counter()

    for record in records:

        city_measurement_counts[record["city_id"]] += record["measurement_count"]

    total_measurements = sum(record["measurement_count"] for record in records)

    total_pages = sum(record["pages_retrieved"] for record in records)

    processed_records = [
        record for record in records if record["status"] != "not_processed"
    ]

    print("\n" + "=" * 65)
    print("CITY-WISE MEASUREMENT SUMMARY")
    print("=" * 65)

    for city_id, count in sorted(city_measurement_counts.items()):

        print(f"{city_id:20} {count}")

    print("\n" + "=" * 65)
    print("MULTI-CITY EXTRACTION SUMMARY")
    print("=" * 65)

    print(f"Planned sensors: {len(records)}")

    print(f"Processed sensors: " f"{len(processed_records)}")

    print(f"Successful sensors: " f"{status_counts['success']}")

    print(f"Sensors with no data: " f"{status_counts['no_data']}")

    print(f"Failed sensors: " f"{status_counts['failed']}")

    print(f"Interrupted sensors: " f"{status_counts['interrupted']}")

    print(f"Unprocessed sensors: " f"{status_counts['not_processed']}")

    successful_measurements = sum(
        record["measurement_count"]
        for record in records
        if record["status"] == "success"
    )

    partial_measurements = sum(
        record["measurement_count"]
        for record in records
        if record["status"]
        in {
            "failed",
            "interrupted",
        }
    )

    total_api_requests = sum(record["api_requests_made"] for record in records)

    print(f"Total measurements: {total_measurements}")

    print(f"Successful extraction measurements: " f"{successful_measurements}")

    print(f"Partial extraction measurements: " f"{partial_measurements}")

    print(f"Recorded pages retrieved: {total_pages}")

    print(f"API request attempts: {total_api_requests}")

    print(f"Stop reason: " f"{stop_reason or 'All planned sensors processed.'}")

    print(f"\nManifest saved: {manifest_path}")

    if stop_reason is not None:

        print("\nEXTRACTION STOPPED EARLY")

    else:

        print("\nEXTRACTION COMPLETED")


# ==================================================
# MAIN EXTRACTION ORCHESTRATOR
# ==================================================


def run_extraction(
    registry_dir=DEFAULT_REGISTRY_DIR,
    parameter=DEFAULT_PARAMETER,
    extraction_date=DEFAULT_DATE,
    dry_run=True,
    *,
    request_budget=None,
):

    if parameter not in SUPPORTED_PARAMETERS:
        raise ValueError(f"Unsupported parameter: {parameter}")

    datetime_from, datetime_to = build_date_range(extraction_date)

    registries = load_registries(registry_dir)

    reference_time = datetime.now(timezone.utc)

    plan = build_extraction_plan(
        registries,
        parameter,
    )

    validate_extraction_plan(
        plan,
        registries,
        parameter,
        reference_time,
    )

    print_extraction_plan(
        plan,
        registries,
        parameter,
        datetime_from,
        datetime_to,
        dry_run,
        reference_time,
    )

    if dry_run:

        print("\n" + "=" * 65)
        print("DRY RUN SUMMARY")
        print("=" * 65)

        print(f"Planned sensors: {len(plan)}")
        print("API requests made: 0")
        print("Raw files created: 0")
        print("Extraction manifests created: 0")
        print("Registry files modified: 0")

        print("\nDRY RUN COMPLETED SUCCESSFULLY")

        return 0

    execution_options = (
        {"request_budget": request_budget} if request_budget is not None else {}
    )
    records, manifest_path, stop_reason = execute_extraction(
        plan,
        registries,
        datetime_from,
        datetime_to,
        **execution_options,
    )

    print_extraction_summary(
        records,
        manifest_path,
        stop_reason,
    )

    return 1 if stop_reason else 0


def main():

    args = parse_arguments()

    try:

        return run_extraction(
            registry_dir=args.registry_dir,
            parameter=args.parameter,
            extraction_date=args.date,
            # Dry run is the default.
            # Live execution requires --execute.
            dry_run=not args.execute,
        )

    except KeyboardInterrupt:

        print("\nExecution interrupted.")

        return 130

    except Exception as error:

        print(f"\nEXTRACTION ERROR: {error}")

        return 1


if __name__ == "__main__":

    raise SystemExit(main())
