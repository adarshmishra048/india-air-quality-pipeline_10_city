import json

from pathlib import Path
from datetime import datetime, timezone
from collections import Counter, defaultdict

from classify_sensor_freshness import (
    classify_freshness,
)

INPUT_DIR = Path("data/discovery/consolidated_sensor_registries")

OUTPUT_DIR = Path("data/discovery/global_sensor_freshness_reports")

VALID_STATUSES = (
    "recent",
    "delayed",
    "stale",
    "historical",
    "unknown",
    "needs_review",
)

TARGET_PARAMETERS = {
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3",
}


def generate_run_id():

    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def load_latest_consolidated_registry():

    files = sorted(INPUT_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No consolidated sensor registries found.")

    source_file = files[-1]

    with source_file.open(encoding="utf-8") as file:

        registry = json.load(file)

    if not isinstance(registry, dict):
        raise ValueError("Invalid consolidated registry.")

    sensors = registry.get("sensors")

    if not isinstance(sensors, list):
        raise ValueError("Invalid sensor list.")

    if registry.get("consolidated_sensors") != len(sensors):
        raise ValueError("Consolidated sensor count mismatch.")

    if not sensors:
        raise ValueError("Consolidated registry is empty.")

    sensor_ids = set()

    for sensor in sensors:

        if not isinstance(sensor, dict):
            raise ValueError("Invalid sensor record.")

        sensor_id = sensor.get("sensor_id")

        if type(sensor_id) is not int or sensor_id <= 0:
            raise ValueError(f"Invalid sensor ID: {sensor_id}")

        if sensor_id in sensor_ids:
            raise ValueError(f"Duplicate sensor ID: {sensor_id}")

        sensor_ids.add(sensor_id)

        if sensor.get("pipeline_enabled") is not False:
            raise ValueError(f"Unexpected enabled sensor: {sensor_id}")

        if sensor.get("production_enabled") is not False:
            raise ValueError(f"Unexpected production sensor: {sensor_id}")

        expected_target = sensor.get("parameter") in TARGET_PARAMETERS

        if sensor.get("is_target_pollutant") is not expected_target:
            raise ValueError(f"Target pollutant mismatch: {sensor_id}")

    target_count = sum(sensor["is_target_pollutant"] for sensor in sensors)

    if target_count != registry.get("target_pollutant_sensors"):
        raise ValueError("Target sensor count mismatch.")

    return source_file, registry, sensors


def classify_all_sensors(
    sensors,
    reference_time,
    source_file,
):

    classified = []

    for sensor in sensors:

        freshness = classify_freshness(
            sensor,
            reference_time,
        )

        status = freshness["status"]

        if status not in VALID_STATUSES:
            raise ValueError(f"Unexpected freshness status: {status}")

        is_candidate = (
            sensor["is_target_pollutant"] is True
            and status == "recent"
            and sensor.get("location_classification_status") == "provisional"
        )

        record = dict(sensor)

        record.update(
            {
                "sensor_status": status,
                "freshness_age_hours": (freshness["age_hours"]),
                "freshness_reason": (freshness["reason"]),
                "freshness_reference_time": (reference_time.isoformat()),
                "daily_ingestion_candidate": (is_candidate),
                "pipeline_enabled": False,
                "production_enabled": False,
                "source_consolidated_registry": str(source_file),
            }
        )

        classified.append(record)

    return classified


def build_statistics(sensors):

    all_status_counts = Counter()

    target_status_counts = Counter()

    city_status_counts = defaultdict(Counter)

    parameter_status_counts = defaultdict(Counter)

    candidate_city_counts = Counter()

    candidate_parameter_counts = Counter()

    candidate_location_ids = set()

    for sensor in sensors:

        status = sensor["sensor_status"]

        all_status_counts[status] += 1

        if not sensor["is_target_pollutant"]:
            continue

        city_id = sensor["city_id"]

        parameter = sensor["parameter"]

        target_status_counts[status] += 1

        city_status_counts[city_id][status] += 1

        parameter_status_counts[parameter][status] += 1

        if sensor["daily_ingestion_candidate"]:

            candidate_city_counts[city_id] += 1

            candidate_parameter_counts[parameter] += 1

            candidate_location_ids.add(sensor["location_id"])

    return {
        "all_status_counts": dict(all_status_counts),
        "target_status_counts": dict(target_status_counts),
        "city_status_counts": {
            city: dict(counts) for city, counts in city_status_counts.items()
        },
        "parameter_status_counts": {
            parameter: dict(counts)
            for parameter, counts in parameter_status_counts.items()
        },
        "candidate_city_counts": dict(candidate_city_counts),
        "candidate_parameter_counts": dict(candidate_parameter_counts),
        "candidate_location_ids": sorted(candidate_location_ids),
    }


def validate_classification(
    original_sensors,
    classified_sensors,
    statistics,
):

    if len(original_sensors) != len(classified_sensors):
        raise ValueError("Sensor count reconciliation failed.")

    original_ids = {sensor["sensor_id"] for sensor in original_sensors}

    classified_ids = {sensor["sensor_id"] for sensor in classified_sensors}

    if original_ids != classified_ids:
        raise ValueError("Sensor ID reconciliation failed.")

    if len(classified_ids) != len(classified_sensors):
        raise ValueError("Duplicate classified sensor IDs.")

    target_count = sum(sensor["is_target_pollutant"] for sensor in classified_sensors)

    if sum(statistics["all_status_counts"].values()) != len(classified_sensors):

        raise ValueError("Freshness status reconciliation failed.")

    if sum(statistics["target_status_counts"].values()) != target_count:

        raise ValueError("Target status reconciliation failed.")

    for sensor in classified_sensors:

        if sensor["pipeline_enabled"]:
            raise ValueError("Unexpected pipeline activation.")

        if sensor["production_enabled"]:
            raise ValueError("Unexpected production activation.")

        expected_candidate = (
            sensor["is_target_pollutant"] is True
            and sensor["sensor_status"] == "recent"
            and sensor.get("location_classification_status") == "provisional"
        )

        if sensor["daily_ingestion_candidate"] is not expected_candidate:

            raise ValueError("Invalid ingestion candidate: " f"{sensor['sensor_id']}")


def save_report(report, run_id):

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


def print_status_counts(counts):

    for status in VALID_STATUSES:

        print(f"{status:25} " f"{counts.get(status, 0)}")


def main():

    print("=" * 65)
    print("GLOBAL SENSOR FRESHNESS CLASSIFICATION")
    print("=" * 65)

    (
        source_file,
        registry,
        sensors,
    ) = load_latest_consolidated_registry()

    reference_time = datetime.now(timezone.utc)

    print(f"Source registry: {source_file}")

    print(f"Reference time: " f"{reference_time.isoformat()}")

    print(f"Total sensors: {len(sensors)}")

    classified = classify_all_sensors(
        sensors,
        reference_time,
        source_file,
    )

    statistics = build_statistics(classified)

    validate_classification(
        sensors,
        classified,
        statistics,
    )

    target_sensors = [sensor for sensor in classified if sensor["is_target_pollutant"]]

    candidates = [
        sensor for sensor in classified if sensor["daily_ingestion_candidate"]
    ]

    all_cities = sorted({sensor["city_id"] for sensor in classified})

    cities_without_candidates = [
        city
        for city in all_cities
        if statistics["candidate_city_counts"].get(city, 0) == 0
    ]

    run_id = generate_run_id()

    report = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_consolidated_registry": str(source_file),
        "source_location_registry": registry["source_location_registry"],
        "reference_time": (reference_time.isoformat()),
        "freshness_policy": {
            "recent_max_hours": 24,
            "delayed_max_hours": 168,
            "stale_max_hours": 720,
            "candidate_statuses": ["recent"],
        },
        "total_sensors": len(classified),
        "target_sensors": len(target_sensors),
        "non_target_sensors": (len(classified) - len(target_sensors)),
        **statistics,
        "daily_ingestion_candidates": len(candidates),
        "candidate_locations": len(statistics["candidate_location_ids"]),
        "cities_without_candidates": (cities_without_candidates),
        "pipeline_enabled_sensors": 0,
        "production_enabled_sensors": 0,
        "sensors": classified,
    }

    output_path = save_report(
        report,
        run_id,
    )

    print("\n" + "=" * 65)
    print("ALL SENSOR FRESHNESS SUMMARY")
    print("=" * 65)

    print_status_counts(statistics["all_status_counts"])

    print("\n" + "=" * 65)
    print("TARGET SENSOR FRESHNESS SUMMARY")
    print("=" * 65)

    print_status_counts(statistics["target_status_counts"])

    print("\n" + "=" * 65)
    print("CITY-WISE TARGET SENSOR FRESHNESS")
    print("=" * 65)

    print(
        f"{'City':15}"
        f"{'Recent':>8}"
        f"{'Delayed':>8}"
        f"{'Stale':>8}"
        f"{'History':>8}"
        f"{'Unknown':>8}"
        f"{'Review':>8}"
    )

    for city in all_cities:

        counts = statistics["city_status_counts"].get(city, {})

        print(
            f"{city:15}"
            f"{counts.get('recent', 0):>8}"
            f"{counts.get('delayed', 0):>8}"
            f"{counts.get('stale', 0):>8}"
            f"{counts.get('historical', 0):>8}"
            f"{counts.get('unknown', 0):>8}"
            f"{counts.get('needs_review', 0):>8}"
        )

    print("\n" + "=" * 65)
    print("INGESTION CANDIDATES BY CITY")
    print("=" * 65)

    for city in all_cities:

        count = statistics["candidate_city_counts"].get(city, 0)

        print(f"{city:25} {count}")

    print("\n" + "=" * 65)
    print("INGESTION CANDIDATES BY POLLUTANT")
    print("=" * 65)

    for parameter in sorted(TARGET_PARAMETERS):

        count = statistics["candidate_parameter_counts"].get(parameter, 0)

        print(f"{parameter:25} {count}")

    print("\n" + "=" * 65)
    print("GLOBAL FRESHNESS SUMMARY")
    print("=" * 65)

    print(f"Total classified sensors: {len(classified)}")

    print(f"Target sensors: {len(target_sensors)}")

    print(f"Daily ingestion candidates: " f"{len(candidates)}")

    print(f"Candidate locations: " f"{report['candidate_locations']}")

    print(f"Cities with candidates: " f"{len(statistics['candidate_city_counts'])}")

    print("Cities without candidates: " f"{cities_without_candidates}")

    print("Sensor count reconciliation: PASSED")
    print("Sensor ID reconciliation: PASSED")
    print("Freshness reconciliation: PASSED")
    print("Candidate validation: PASSED")

    print("Pipeline enabled sensors: 0")
    print("Production enabled sensors: 0")
    print("API requests made: 0")

    print(f"\nOutput file: {output_path}")

    print("\nGLOBAL SENSOR FRESHNESS " "CLASSIFICATION COMPLETED")

    return output_path


if __name__ == "__main__":
    main()
