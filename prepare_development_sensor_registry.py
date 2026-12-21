import json

from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict

from classify_sensor_freshness import (
    classify_freshness,
)

INPUT_DIR = Path("data/discovery/sensor_unit_validation_reports")

OUTPUT_DIR = Path("data/discovery/development_sensor_registries")

CITIES_FILE = Path("config/cities.json")

TARGET_PARAMETER = "pm25"
STANDARD_UNIT = "µg/m³"

SENSORS_PER_CITY = 1


def read_json(path):

    with path.open(encoding="utf-8") as file:
        return json.load(file)


def write_json(path, data):

    with path.open("x", encoding="utf-8") as file:

        json.dump(
            data,
            file,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        )


def generate_run_id():

    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def load_latest_unit_report():

    files = sorted(INPUT_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No sensor unit validation reports found.")

    source_file = files[-1]

    report = read_json(source_file)

    if not isinstance(report, dict):
        raise ValueError("Invalid unit report.")

    sensors = report.get("sensors")

    if not isinstance(sensors, list) or not sensors:
        raise ValueError("Invalid sensor list.")

    if len(sensors) != report["total_sensors"]:
        raise ValueError("Sensor count mismatch.")

    sensor_ids = set()

    for sensor in sensors:

        sensor_id = sensor["sensor_id"]

        if type(sensor_id) is not int or sensor_id <= 0:
            raise ValueError(f"Invalid sensor ID: {sensor_id}")

        if sensor_id in sensor_ids:
            raise ValueError(f"Duplicate sensor ID: {sensor_id}")

        sensor_ids.add(sensor_id)

        if sensor["pipeline_enabled"] is not False:
            raise ValueError(f"Unexpected enabled sensor: {sensor_id}")

        if sensor["production_enabled"] is not False:
            raise ValueError(f"Unexpected production sensor: {sensor_id}")

    eligible_count = sum(
        sensor["development_ingestion_eligible"] is True for sensor in sensors
    )

    if eligible_count != report["development_eligible_sensors"]:

        raise ValueError("Development eligibility count mismatch.")

    return source_file, report, sensors


def load_cities():

    cities = read_json(CITIES_FILE)

    if not isinstance(cities, list) or not cities:
        raise ValueError("Invalid city registry.")

    city_lookup = {city["city_id"]: city for city in cities}

    if len(city_lookup) != len(cities):
        raise ValueError("Duplicate city IDs.")

    return cities, city_lookup


def load_location_registry(report, city_lookup):

    source_file = Path(report["source_location_registry"])

    registry = read_json(source_file)

    locations = registry["locations"]

    if len(locations) != registry["registered_locations"]:
        raise ValueError("Location count mismatch.")

    location_lookup = {}

    for location in locations:

        location_id = location["location_id"]

        if location_id in location_lookup:
            raise ValueError(f"Duplicate location ID: {location_id}")

        if location["city_id"] not in city_lookup:
            raise ValueError(f"Unknown city: {location['city_id']}")

        location_lookup[location_id] = location

    return source_file, location_lookup


def parse_latest_timestamp(sensor):

    value = sensor["datetime_last"]["utc"]

    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if timestamp.tzinfo is None:
        raise ValueError("Latest timestamp must be timezone-aware.")

    return timestamp.astimezone(timezone.utc)


def prepare_candidates(
    sensors,
    location_lookup,
    reference_time,
):

    candidates = defaultdict(list)

    rejected = []

    for sensor in sensors:

        if sensor["parameter"] != TARGET_PARAMETER:
            continue

        if sensor["development_ingestion_eligible"] is not True:
            continue

        sensor_id = sensor["sensor_id"]

        location_id = sensor["location_id"]

        if location_id not in location_lookup:
            raise ValueError(f"Unknown location: {location_id}")

        location = location_lookup[location_id]

        if sensor["city_id"] != location["city_id"]:
            raise ValueError(f"City mismatch for sensor {sensor_id}")

        reason = None

        freshness = classify_freshness(
            sensor,
            reference_time,
        )

        if freshness["status"] != "recent":

            reason = "freshness_no_longer_recent"

        elif sensor["is_target_pollutant"] is not True:

            reason = "not_target_pollutant"

        elif sensor["unit"] != STANDARD_UNIT:

            reason = "pilot_requires_exact_standard_unit"

        elif sensor["standard_unit"] != STANDARD_UNIT:

            reason = "invalid_standard_unit"

        elif sensor["unit_validation_status"] != "supported":

            reason = "unsupported_pilot_unit"

        elif sensor["conversion_factor"] != 1.0:

            reason = "unexpected_conversion_factor"

        elif location["development_enabled"] is not True:

            reason = "location_development_disabled"

        elif location["production_enabled"] is not False:

            reason = "unexpected_production_location"

        elif location["classification_status"] != "provisional":

            reason = "unexpected_location_classification"

        elif location.get("is_mobile") is not False:

            reason = "mobile_or_unknown_location"

        elif location.get("is_monitor") is not True:

            reason = "not_monitor_or_unknown"

        if reason:

            rejected.append(
                {
                    "sensor_id": sensor_id,
                    "location_id": location_id,
                    "city_id": sensor["city_id"],
                    "reason": reason,
                }
            )

            continue

        candidate = dict(sensor)

        candidate.update(
            {
                "sensor_status": freshness["status"],
                "freshness_age_hours": freshness["age_hours"],
                "freshness_reason": freshness["reason"],
                "freshness_reference_time": (reference_time.isoformat()),
            }
        )

        candidates[sensor["city_id"]].append(candidate)

    return candidates, rejected


def select_pilot_sensors(candidates, city_lookup):

    selected = []

    for city_id in sorted(city_lookup):

        city_candidates = candidates.get(
            city_id,
            [],
        )

        if len(city_candidates) < SENSORS_PER_CITY:

            raise ValueError(
                f"Insufficient eligible sensors for "
                f"{city_id}. Refresh metadata before "
                f"preparing the pilot."
            )

        ranked = sorted(
            city_candidates,
            key=lambda sensor: (
                -parse_latest_timestamp(sensor).timestamp(),
                sensor["sensor_id"],
            ),
        )

        selected.extend(ranked[:SENSORS_PER_CITY])

    return selected


def build_pilot_registries(
    selected,
    location_lookup,
    source_file,
    reference_time,
):

    pilot_locations = {}
    pilot_sensors = []

    for sensor in selected:

        location_id = sensor["location_id"]

        location = dict(location_lookup[location_id])

        location.update(
            {
                "pipeline_status": "enabled_for_testing",
                "development_enabled": True,
                "production_enabled": False,
            }
        )

        pilot_locations[location_id] = location

        pilot_sensors.append(
            {
                "sensor_id": sensor["sensor_id"],
                "sensor_name": sensor.get("sensor_name"),
                "location_id": location_id,
                "city_id": sensor["city_id"],
                "parameter": sensor["parameter"],
                "parameter_id": sensor.get("parameter_id"),
                "unit": sensor["unit"],
                "standard_unit": sensor["standard_unit"],
                "conversion_factor": sensor["conversion_factor"],
                "sensor_status": sensor["sensor_status"],
                "datetime_first": sensor.get("datetime_first"),
                "datetime_last": sensor.get("datetime_last"),
                "freshness_age_hours": (sensor["freshness_age_hours"]),
                "freshness_reference_time": (reference_time.isoformat()),
                "development_ingestion_eligible": True,
                "pipeline_enabled": True,
                "production_enabled": False,
                "activation_scope": "development_pilot",
                "selection_reason": (
                    "Most recent eligible PM2.5 sensor "
                    "in configured city; sensor ID tie-breaker."
                ),
                "source_unit_validation_report": str(source_file),
            }
        )

    return (
        list(pilot_locations.values()),
        pilot_sensors,
    )


def validate_pilot(
    cities,
    locations,
    sensors,
):

    city_ids = {city["city_id"] for city in cities}

    location_lookup = {location["location_id"]: location for location in locations}

    sensor_ids = {sensor["sensor_id"] for sensor in sensors}

    expected_count = len(cities) * SENSORS_PER_CITY

    if len(sensors) != expected_count:
        raise ValueError("Pilot sensor count mismatch.")

    if len(sensor_ids) != len(sensors):
        raise ValueError("Duplicate pilot sensor IDs.")

    if len(location_lookup) != len(locations):
        raise ValueError("Duplicate pilot location IDs.")

    selected_city_counts = defaultdict(int)

    for sensor in sensors:

        location_id = sensor["location_id"]

        if location_id not in location_lookup:
            raise ValueError("Missing pilot location.")

        location = location_lookup[location_id]

        if sensor["city_id"] != location["city_id"]:
            raise ValueError("Pilot city mismatch.")

        if sensor["city_id"] not in city_ids:
            raise ValueError("Unknown pilot city.")

        if sensor["parameter"] != TARGET_PARAMETER:
            raise ValueError("Unexpected pilot parameter.")

        if sensor["unit"] != STANDARD_UNIT:
            raise ValueError("Unexpected pilot unit.")

        if sensor["sensor_status"] != "recent":
            raise ValueError("Pilot sensor is not recent.")

        if sensor["pipeline_enabled"] is not True:
            raise ValueError("Pilot sensor is disabled.")

        if sensor["production_enabled"] is not False:
            raise ValueError("Production activation detected.")

        selected_city_counts[sensor["city_id"]] += 1

    for city_id in city_ids:

        if selected_city_counts[city_id] != SENSORS_PER_CITY:

            raise ValueError(f"Pilot city coverage mismatch: {city_id}")


def main():

    print("=" * 65)
    print("DEVELOPMENT SENSOR REGISTRY PREPARATION")
    print("=" * 65)

    source_file, report, sensors = load_latest_unit_report()

    cities, city_lookup = load_cities()

    location_source, location_lookup = load_location_registry(
        report,
        city_lookup,
    )

    reference_time = datetime.now(timezone.utc)

    print(f"Source unit report: {source_file}")
    print(f"Source location registry: {location_source}")
    print(f"Configured cities: {len(cities)}")
    print(f"Total source sensors: {len(sensors)}")
    print(f"Reference time: {reference_time.isoformat()}")

    candidates, rejected = prepare_candidates(
        sensors,
        location_lookup,
        reference_time,
    )

    total_candidates = sum(len(records) for records in candidates.values())

    if total_candidates + len(rejected) != report["eligible_pm25_sensors"]:

        raise ValueError("PM2.5 candidate reconciliation failed.")

    print("\n" + "=" * 65)
    print("PILOT CANDIDATE AVAILABILITY")
    print("=" * 65)

    for city_id in sorted(city_lookup):

        print(f"{city_id:15} " f"{len(candidates.get(city_id, [])):5}")

    selected = select_pilot_sensors(
        candidates,
        city_lookup,
    )

    pilot_locations, pilot_sensors = build_pilot_registries(
        selected,
        location_lookup,
        source_file,
        reference_time,
    )

    validate_pilot(
        cities,
        pilot_locations,
        pilot_sensors,
    )

    run_id = generate_run_id()

    output_dir = OUTPUT_DIR / run_id

    output_dir.mkdir(
        parents=True,
        exist_ok=False,
    )

    write_json(
        output_dir / "cities.json",
        cities,
    )

    write_json(
        output_dir / "locations.json",
        pilot_locations,
    )

    write_json(
        output_dir / "sensors.json",
        pilot_sensors,
    )

    manifest = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_unit_validation_report": str(source_file),
        "source_location_registry": str(location_source),
        "source_city_registry": str(CITIES_FILE),
        "activation_scope": "development_pilot",
        "freshness_reference_time": (reference_time.isoformat()),
        "target_parameter": TARGET_PARAMETER,
        "standard_unit": STANDARD_UNIT,
        "sensors_per_city": SENSORS_PER_CITY,
        "source_sensor_count": len(sensors),
        "eligible_pm25_candidates": total_candidates,
        "rejected_pm25_candidates": len(rejected),
        "selected_cities": len(cities),
        "selected_locations": len(pilot_locations),
        "selected_sensors": len(pilot_sensors),
        "unselected_eligible_pm25_sensors": (total_candidates - len(pilot_sensors)),
        "pipeline_enabled_sensors": len(pilot_sensors),
        "production_enabled_sensors": 0,
        "selection_policy": (
            "Latest reported measurement first, " "then ascending sensor ID."
        ),
        "selected_sensor_ids": [sensor["sensor_id"] for sensor in pilot_sensors],
        "rejected_candidates": rejected,
        "api_requests_made": 0,
    }

    # Write the manifest last so that incomplete
    # registry directories lack a completion manifest.

    write_json(
        output_dir / "manifest.json",
        manifest,
    )

    print("\n" + "=" * 65)
    print("SELECTED TEN-CITY PM2.5 PILOT")
    print("=" * 65)

    for sensor in pilot_sensors:

        location = location_lookup[sensor["location_id"]]

        print(
            f"{sensor['city_id']:15} "
            f"{sensor['sensor_id']:12} "
            f"{location['location_name']}"
        )

        print(f"  Latest measurement: " f"{sensor['datetime_last']['utc']}")

        print(f"  Freshness age: " f"{sensor['freshness_age_hours']} hours")

    print("\n" + "=" * 65)
    print("DEVELOPMENT REGISTRY SUMMARY")
    print("=" * 65)

    print(f"Eligible PM2.5 candidates: {total_candidates}")
    print(f"Rejected PM2.5 candidates: {len(rejected)}")

    print(f"Selected cities: {len(cities)}")
    print(f"Selected locations: {len(pilot_locations)}")
    print(f"Selected sensors: {len(pilot_sensors)}")

    print(
        "Unselected eligible PM2.5 sensors: "
        f"{manifest['unselected_eligible_pm25_sensors']}"
    )

    print("Sensor ID uniqueness: PASSED")
    print("Location relationships: PASSED")
    print("City coverage: PASSED")
    print("Freshness validation: PASSED")
    print("Unit validation: PASSED")
    print("Production safety: PASSED")

    print(f"Pilot pipeline enabled sensors: " f"{len(pilot_sensors)}")

    print("Production enabled sensors: 0")
    print("Existing config files modified: 0")
    print("API requests made: 0")

    print(f"\nOutput directory: {output_dir}")

    print("\nDEVELOPMENT SENSOR REGISTRY CREATED")

    return output_dir


if __name__ == "__main__":
    main()
