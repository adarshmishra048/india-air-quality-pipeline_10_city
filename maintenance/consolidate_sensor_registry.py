import json

from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict, Counter

from maintenance.prepare_sensor_discovery_batch import (
    load_latest_registry,
    filter_eligible_locations,
)

from maintenance.sensor_discovery_state import (
    load_discovery_history,
    build_location_history,
    build_discovery_state,
)

OUTPUT_DIR = Path("data/discovery/consolidated_sensor_registries")

TARGET_PARAMETERS = {
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3",
}

IDENTITY_FIELDS = (
    "location_id",
    "city_id",
    "parameter_id",
    "parameter",
    "unit",
)


def generate_run_id():

    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def parse_timestamp(value):

    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if timestamp.tzinfo is None:
        raise ValueError("Report timestamp must be timezone-aware.")

    return timestamp.astimezone(timezone.utc)


def validate_sensor(sensor, location_lookup):

    if not isinstance(sensor, dict):
        raise ValueError("Invalid sensor record.")

    sensor_id = sensor.get("sensor_id")

    if type(sensor_id) is not int or sensor_id <= 0:
        raise ValueError(f"Invalid sensor ID: {sensor_id}")

    location_id = sensor.get("location_id")

    if type(location_id) is not int:
        raise ValueError(f"Invalid location ID: {location_id}")

    if location_id not in location_lookup:
        raise ValueError(f"Unknown or ineligible location: " f"{location_id}")

    location = location_lookup[location_id]

    if sensor.get("city_id") != location["city_id"]:
        raise ValueError(f"City mismatch for sensor {sensor_id}")

    for field in ("parameter", "unit"):

        value = sensor.get(field)

        if not isinstance(value, str) or not value.strip():
            raise ValueError(f"Invalid {field} for sensor {sensor_id}")

    expected_target = sensor["parameter"] in TARGET_PARAMETERS

    if sensor.get("is_target_pollutant") is not expected_target:
        raise ValueError(f"Target pollutant mismatch: {sensor_id}")

    if sensor.get("pipeline_enabled") is not False:
        raise ValueError(f"Unexpected enabled sensor: {sensor_id}")

    if sensor.get("production_enabled") is not False:
        raise ValueError(f"Unexpected production sensor: {sensor_id}")


def collect_sensor_records(
    reports,
    location_lookup,
):

    grouped_sensors = defaultdict(list)

    total_records = 0
    total_target_records = 0

    for source_file, report in reports:

        sensors = report.get("sensors")

        if not isinstance(sensors, list):
            raise ValueError(f"Invalid sensor list: {source_file}")

        if report.get("total_sensors") != len(sensors):
            raise ValueError(f"Sensor count mismatch: {source_file}")

        if report.get("invalid_sensor_count") != 0:
            raise ValueError(f"Invalid sensors require review: " f"{source_file}")

        completed_at = report["completed_at"]

        parse_timestamp(completed_at)

        location_results = report["location_results"]

        successful_results = {
            result["location_id"]: result
            for result in location_results
            if result["status"] == "success"
        }

        report_location_counts = Counter()
        report_target_counts = Counter()

        for sensor in sensors:

            validate_sensor(
                sensor,
                location_lookup,
            )

            location_id = sensor["location_id"]

            if location_id not in successful_results:
                raise ValueError(
                    f"Sensor belongs to an unsuccessful " f"location: {location_id}"
                )

            grouped_sensors[sensor["sensor_id"]].append(
                {
                    "sensor": sensor,
                    "source_report": str(source_file),
                    "report_completed_at": completed_at,
                }
            )

            total_records += 1

            report_location_counts[location_id] += 1

            if sensor["is_target_pollutant"]:

                total_target_records += 1

                report_target_counts[location_id] += 1

        for location_id, result in successful_results.items():

            if report_location_counts[location_id] != (result["valid_sensor_count"]):
                raise ValueError(f"Location sensor count mismatch: " f"{location_id}")

            if report_target_counts[location_id] != (result["target_sensor_count"]):
                raise ValueError(f"Location target count mismatch: " f"{location_id}")

        if sum(report_target_counts.values()) != (report["target_pollutant_sensors"]):
            raise ValueError(f"Target sensor count mismatch: " f"{source_file}")

    return (
        grouped_sensors,
        total_records,
        total_target_records,
    )


def find_identity_conflicts(records):

    conflicting_fields = []

    for field in IDENTITY_FIELDS:

        values = {
            json.dumps(
                record["sensor"].get(field),
                sort_keys=True,
                ensure_ascii=False,
            )
            for record in records
        }

        if len(values) > 1:
            conflicting_fields.append(field)

    return conflicting_fields


def consolidate_sensors(grouped_sensors):

    consolidated = []
    quarantined = []

    group_counts = Counter()

    for sensor_id, records in sorted(grouped_sensors.items()):

        records = sorted(
            records,
            key=lambda record: (
                parse_timestamp(record["report_completed_at"]),
                record["source_report"],
            ),
        )

        conflicting_fields = find_identity_conflicts(records)

        latest_record = records[-1]

        latest_timestamp = parse_timestamp(latest_record["report_completed_at"])

        latest_snapshots = [
            record["sensor"]
            for record in records
            if parse_timestamp(record["report_completed_at"]) == latest_timestamp
        ]

        if (
            len(
                {
                    json.dumps(
                        snapshot,
                        sort_keys=True,
                        ensure_ascii=False,
                    )
                    for snapshot in latest_snapshots
                }
            )
            > 1
        ):
            conflicting_fields.append("ambiguous_latest_snapshot")

        if conflicting_fields:

            group_counts["conflicting"] += 1

            quarantined.append(
                {
                    "sensor_id": sensor_id,
                    "record_count": len(records),
                    "conflicting_fields": conflicting_fields,
                    "consolidation_status": "quarantined",
                    "pipeline_enabled": False,
                    "production_enabled": False,
                    "records": records,
                }
            )

            continue

        if len(records) == 1:

            status = "unique"

        elif all(record["sensor"] == records[0]["sensor"] for record in records):

            status = "exact_duplicate"

        else:

            status = "metadata_updated"

        group_counts[status] += 1

        sensor = dict(latest_record["sensor"])

        sensor.update(
            {
                "consolidation_status": status,
                "discovery_record_count": len(records),
                "first_discovered_at": (records[0]["report_completed_at"]),
                "last_discovered_at": (latest_record["report_completed_at"]),
                "source_discovery_reports": sorted(
                    {record["source_report"] for record in records}
                ),
                "latest_discovery_report": (latest_record["source_report"]),
                "metadata_history": records,
                "sensor_status": "unknown",
                "pipeline_enabled": False,
                "production_enabled": False,
            }
        )

        consolidated.append(sensor)

    return consolidated, quarantined, group_counts


def save_registry(report, run_id):

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path = OUTPUT_DIR / f"{run_id}.json"

    with output_path.open(
        "x",
        encoding="utf-8",
    ) as file:

        json.dump(
            report,
            file,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        )

    return output_path


def main():

    print("=" * 65)
    print("CONSOLIDATED SENSOR REGISTRY")
    print("=" * 65)

    source_registry, locations = load_latest_registry()

    eligible, excluded = filter_eligible_locations(locations)

    location_lookup = {location["location_id"]: location for location in eligible}

    if len(location_lookup) != len(eligible):
        raise ValueError("Duplicate eligible location IDs.")

    reports = load_discovery_history()

    if not reports:
        raise ValueError("No discovery reports found.")

    history = build_location_history(reports)

    states = build_discovery_state(
        eligible,
        history,
    )

    incomplete = [state for state in states if state["discovery_status"] != "completed"]

    if incomplete:
        raise ValueError(f"Discovery incomplete: " f"{len(incomplete)} locations.")

    print(f"Source registry: {source_registry}")
    print(f"Registered locations: {len(locations)}")
    print(f"Eligible locations: {len(eligible)}")
    print(f"Excluded locations: {len(excluded)}")
    print(f"Discovery reports: {len(reports)}")

    (
        grouped_sensors,
        total_records,
        total_target_records,
    ) = collect_sensor_records(
        reports,
        location_lookup,
    )

    (
        consolidated,
        quarantined,
        group_counts,
    ) = consolidate_sensors(grouped_sensors)

    consolidated_ids = {sensor["sensor_id"] for sensor in consolidated}

    quarantined_ids = {sensor["sensor_id"] for sensor in quarantined}

    if len(consolidated_ids) != len(consolidated):
        raise ValueError("Duplicate consolidated sensor IDs.")

    if consolidated_ids & quarantined_ids:
        raise ValueError("Consolidated and quarantined IDs overlap.")

    if consolidated_ids | quarantined_ids != (set(grouped_sensors)):
        raise ValueError("Sensor ID reconciliation failed.")

    reconciled_records = sum(
        sensor["discovery_record_count"] for sensor in consolidated
    ) + sum(sensor["record_count"] for sensor in quarantined)

    if reconciled_records != total_records:
        raise ValueError("Source record reconciliation failed.")

    target_sensors = [
        sensor for sensor in consolidated if sensor["is_target_pollutant"]
    ]

    parameter_counts = Counter(sensor["parameter"] for sensor in consolidated)

    city_counts = Counter(sensor["city_id"] for sensor in consolidated)

    city_target_counts = Counter(sensor["city_id"] for sensor in target_sensors)

    represented_locations = {sensor["location_id"] for sensor in consolidated}

    locations_without_sensors = sorted(set(location_lookup) - represented_locations)

    run_id = generate_run_id()

    report = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_location_registry": str(source_registry),
        "source_discovery_reports": [str(path) for path, _ in reports],
        "discovery_reports_found": len(reports),
        "eligible_locations": len(eligible),
        "total_source_sensor_records": total_records,
        "total_source_target_records": (total_target_records),
        "unique_sensor_ids": len(grouped_sensors),
        "consolidated_sensors": len(consolidated),
        "quarantined_sensors": len(quarantined),
        "target_pollutant_sensors": len(target_sensors),
        "non_target_sensors": (len(consolidated) - len(target_sensors)),
        "consolidation_status_counts": dict(group_counts),
        "parameter_counts": dict(parameter_counts),
        "city_counts": dict(city_counts),
        "city_target_counts": dict(city_target_counts),
        "locations_without_consolidated_sensors": (locations_without_sensors),
        "pipeline_enabled_sensors": 0,
        "production_enabled_sensors": 0,
        "sensors": consolidated,
        "quarantined": quarantined,
    }

    output_path = save_registry(
        report,
        run_id,
    )

    print("\n" + "=" * 65)
    print("GLOBAL SENSOR CONSOLIDATION SUMMARY")
    print("=" * 65)

    print(f"Source sensor records: {total_records}")
    print(f"Source target records: {total_target_records}")
    print(f"Unique sensor IDs: {len(grouped_sensors)}")

    print(f"Consolidated sensors: {len(consolidated)}")
    print(f"Quarantined sensors: {len(quarantined)}")

    print(f"Target pollutant sensors: {len(target_sensors)}")

    print(f"Non-target sensors: " f"{len(consolidated) - len(target_sensors)}")

    print("\nCONSOLIDATION STATUS SUMMARY")
    print("-" * 65)

    for status in (
        "unique",
        "exact_duplicate",
        "metadata_updated",
        "conflicting",
    ):

        print(f"{status:25} " f"{group_counts[status]}")

    print("\nCITY-WISE SENSOR SUMMARY")
    print("-" * 65)

    print(f"{'City':15}" f"{'Total':>10}" f"{'Target':>10}")

    for city_id in sorted({location["city_id"] for location in eligible}):

        print(
            f"{city_id:15}"
            f"{city_counts[city_id]:>10}"
            f"{city_target_counts[city_id]:>10}"
        )

    print("\nPARAMETER SUMMARY")
    print("-" * 65)

    for parameter, count in sorted(parameter_counts.items()):

        print(f"{parameter:25} {count}")

    print("\nVALIDATION SUMMARY")
    print("-" * 65)

    print("Discovery completeness: PASSED")
    print("Source report validation: PASSED")
    print("Location relationships: PASSED")
    print("Sensor ID reconciliation: PASSED")
    print("Source record reconciliation: PASSED")

    print(
        "Locations without consolidated sensors: " f"{len(locations_without_sensors)}"
    )

    print("Pipeline enabled sensors: 0")
    print("Production enabled sensors: 0")
    print("API requests made: 0")

    print(f"\nOutput file: {output_path}")

    print("\nCONSOLIDATED SENSOR REGISTRY CREATED")

    return output_path


if __name__ == "__main__":
    main()
