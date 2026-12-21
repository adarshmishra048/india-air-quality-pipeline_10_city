import json

from pathlib import Path
from datetime import datetime, timezone
from collections import Counter, defaultdict

INPUT_DIR = Path("data/discovery/global_sensor_freshness_reports")

OUTPUT_DIR = Path("data/discovery/sensor_unit_validation_reports")

TARGET_PARAMETERS = {
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3",
}

STANDARD_UNIT = "µg/m³"

UNIT_CONVERSION_FACTORS = {
    "ug/m3": 1.0,
    "mg/m3": 1000.0,
    "ng/m3": 0.001,
}

MIXING_RATIO_UNITS = {
    "ppm",
    "ppb",
    "ppt",
}


def generate_run_id():

    return datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


def normalize_unit(unit):

    if not isinstance(unit, str):
        return None

    normalized = (
        unit.strip()
        .replace("µ", "u")
        .replace("μ", "u")
        .replace("³", "3")
        .replace("^3", "3")
    )

    normalized = "".join(normalized.split())

    return normalized or None


def validate_unit(parameter, unit):

    normalized = normalize_unit(unit)

    if parameter not in TARGET_PARAMETERS:

        return {
            "unit_validation_status": "not_applicable",
            "normalized_unit": normalized,
            "standard_unit": None,
            "conversion_factor": None,
            "unit_validation_reason": ("Non-target parameter."),
        }

    if normalized is None:

        return {
            "unit_validation_status": "missing_unit",
            "normalized_unit": None,
            "standard_unit": None,
            "conversion_factor": None,
            "unit_validation_reason": ("Missing or invalid source unit."),
        }

    if normalized in UNIT_CONVERSION_FACTORS:

        factor = UNIT_CONVERSION_FACTORS[normalized]

        status = "supported" if factor == 1.0 else "convertible"

        return {
            "unit_validation_status": status,
            "normalized_unit": normalized,
            "standard_unit": STANDARD_UNIT,
            "conversion_factor": factor,
            "unit_validation_reason": ("Supported mass concentration unit."),
        }

    if normalized in MIXING_RATIO_UNITS:

        return {
            "unit_validation_status": "requires_review",
            "normalized_unit": normalized,
            "standard_unit": None,
            "conversion_factor": None,
            "unit_validation_reason": (
                "Mixing ratio requires pollutant-specific "
                "conversion and environmental assumptions."
            ),
        }

    return {
        "unit_validation_status": "unsupported",
        "normalized_unit": normalized,
        "standard_unit": None,
        "conversion_factor": None,
        "unit_validation_reason": ("Unsupported concentration unit."),
    }


def load_latest_freshness_report():

    files = sorted(INPUT_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No global freshness reports found.")

    source_file = files[-1]

    with source_file.open(encoding="utf-8") as file:

        report = json.load(file)

    if not isinstance(report, dict):
        raise ValueError("Invalid freshness report.")

    sensors = report.get("sensors")

    if not isinstance(sensors, list):
        raise ValueError("Invalid sensor list.")

    if not sensors:
        raise ValueError("Sensor list is empty.")

    if report.get("total_sensors") != len(sensors):
        raise ValueError("Sensor count mismatch.")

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

        expected_target = sensor["parameter"] in TARGET_PARAMETERS

        if sensor.get("is_target_pollutant") is not expected_target:
            raise ValueError(f"Target pollutant mismatch: {sensor_id}")

        if sensor.get("pipeline_enabled") is not False:
            raise ValueError(f"Unexpected pipeline activation: {sensor_id}")

        if sensor.get("production_enabled") is not False:
            raise ValueError(f"Unexpected production activation: {sensor_id}")

        expected_candidate = (
            expected_target
            and sensor["sensor_status"] == "recent"
            and sensor.get("location_classification_status") == "provisional"
        )

        if sensor.get("daily_ingestion_candidate") is not expected_candidate:

            raise ValueError(f"Invalid freshness candidate: {sensor_id}")

    target_count = sum(sensor["is_target_pollutant"] for sensor in sensors)

    candidate_count = sum(sensor["daily_ingestion_candidate"] for sensor in sensors)

    if target_count != report.get("target_sensors"):
        raise ValueError("Target sensor count mismatch.")

    if candidate_count != report.get("daily_ingestion_candidates"):
        raise ValueError("Freshness candidate count mismatch.")

    return source_file, report, sensors


def determine_eligibility(sensor, unit_result):

    if not sensor["is_target_pollutant"]:

        return False, "non_target_parameter"

    if not sensor["daily_ingestion_candidate"]:

        return False, "freshness_not_eligible"

    if unit_result["unit_validation_status"] not in {
        "supported",
        "convertible",
    }:

        return False, "unit_not_eligible"

    return True, "eligible_for_development"


def validate_all_sensors(sensors, source_file):

    validated = []

    for sensor in sensors:

        unit_result = validate_unit(
            sensor["parameter"],
            sensor.get("unit"),
        )

        eligible, reason = determine_eligibility(
            sensor,
            unit_result,
        )

        record = dict(sensor)

        record.update(unit_result)

        record.update(
            {
                "original_unit": sensor.get("unit"),
                "development_ingestion_eligible": (eligible),
                "ingestion_eligibility_reason": (reason),
                "pipeline_enabled": False,
                "production_enabled": False,
                "source_global_freshness_report": str(source_file),
            }
        )

        validated.append(record)

    return validated


def build_statistics(sensors):

    all_unit_status_counts = Counter()
    target_unit_status_counts = Counter()
    candidate_unit_status_counts = Counter()

    original_unit_counts = Counter()

    parameter_unit_counts = defaultdict(Counter)

    eligibility_reason_counts = Counter()

    eligible_city_counts = Counter()
    eligible_parameter_counts = Counter()

    eligible_location_ids = set()

    eligible_pm25_city_counts = Counter()
    eligible_pm25_location_ids = set()

    for sensor in sensors:

        status = sensor["unit_validation_status"]

        all_unit_status_counts[status] += 1

        eligibility_reason_counts[sensor["ingestion_eligibility_reason"]] += 1

        if not sensor["is_target_pollutant"]:
            continue

        parameter = sensor["parameter"]

        unit = sensor["original_unit"]

        unit_label = unit if isinstance(unit, str) else "<missing or invalid>"

        target_unit_status_counts[status] += 1

        original_unit_counts[unit_label] += 1

        parameter_unit_counts[parameter][unit_label] += 1

        if sensor["daily_ingestion_candidate"]:

            candidate_unit_status_counts[status] += 1

        if not sensor["development_ingestion_eligible"]:
            continue

        city_id = sensor["city_id"]
        location_id = sensor["location_id"]

        eligible_city_counts[city_id] += 1

        eligible_parameter_counts[parameter] += 1

        eligible_location_ids.add(location_id)

        if parameter == "pm25":

            eligible_pm25_city_counts[city_id] += 1

            eligible_pm25_location_ids.add(location_id)

    return {
        "all_unit_status_counts": dict(all_unit_status_counts),
        "target_unit_status_counts": dict(target_unit_status_counts),
        "candidate_unit_status_counts": dict(candidate_unit_status_counts),
        "original_unit_counts": dict(original_unit_counts),
        "parameter_unit_counts": {
            parameter: dict(counts)
            for parameter, counts in parameter_unit_counts.items()
        },
        "eligibility_reason_counts": dict(eligibility_reason_counts),
        "eligible_city_counts": dict(eligible_city_counts),
        "eligible_parameter_counts": dict(eligible_parameter_counts),
        "eligible_location_ids": sorted(eligible_location_ids),
        "eligible_pm25_city_counts": dict(eligible_pm25_city_counts),
        "eligible_pm25_location_ids": sorted(eligible_pm25_location_ids),
    }


def validate_results(
    original,
    validated,
    statistics,
):

    if len(original) != len(validated):
        raise ValueError("Sensor count reconciliation failed.")

    original_ids = {sensor["sensor_id"] for sensor in original}

    validated_ids = {sensor["sensor_id"] for sensor in validated}

    if original_ids != validated_ids:
        raise ValueError("Sensor ID reconciliation failed.")

    if len(validated_ids) != len(validated):
        raise ValueError("Duplicate validated sensor IDs.")

    if sum(statistics["all_unit_status_counts"].values()) != len(validated):

        raise ValueError("Unit status reconciliation failed.")

    target_count = sum(sensor["is_target_pollutant"] for sensor in validated)

    if sum(statistics["target_unit_status_counts"].values()) != target_count:

        raise ValueError("Target unit reconciliation failed.")

    candidate_count = sum(sensor["daily_ingestion_candidate"] for sensor in validated)

    if sum(statistics["candidate_unit_status_counts"].values()) != candidate_count:

        raise ValueError("Candidate unit reconciliation failed.")

    if sum(statistics["eligibility_reason_counts"].values()) != len(validated):

        raise ValueError("Eligibility reconciliation failed.")

    for sensor in validated:

        if sensor["pipeline_enabled"] is not False:
            raise ValueError("Unexpected pipeline activation.")

        if sensor["production_enabled"] is not False:
            raise ValueError("Unexpected production activation.")

        if sensor["development_ingestion_eligible"]:

            if not sensor["daily_ingestion_candidate"]:
                raise ValueError("Eligible sensor failed freshness policy.")

            if sensor["standard_unit"] != STANDARD_UNIT:
                raise ValueError("Invalid standard unit.")

            if sensor["unit_validation_status"] not in {
                "supported",
                "convertible",
            }:

                raise ValueError("Eligible sensor has unsupported unit.")

            factor = sensor["conversion_factor"]

            if factor not in (UNIT_CONVERSION_FACTORS.values()):

                raise ValueError("Invalid conversion factor.")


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


def print_counts(counts):

    for name, count in sorted(counts.items()):

        print(f"{name:35} {count}")


def main():

    print("=" * 65)
    print("SENSOR UNIT VALIDATION AND INGESTION ELIGIBILITY")
    print("=" * 65)

    source_file, source_report, sensors = load_latest_freshness_report()

    print(f"Source report: {source_file}")
    print(f"Total sensors: {len(sensors)}")

    print("Freshness reference time: " f"{source_report['reference_time']}")

    validated = validate_all_sensors(
        sensors,
        source_file,
    )

    statistics = build_statistics(validated)

    validate_results(
        sensors,
        validated,
        statistics,
    )

    target_sensors = [sensor for sensor in validated if sensor["is_target_pollutant"]]

    candidates = [sensor for sensor in validated if sensor["daily_ingestion_candidate"]]

    eligible = [
        sensor for sensor in validated if sensor["development_ingestion_eligible"]
    ]

    eligible_pm25 = [sensor for sensor in eligible if sensor["parameter"] == "pm25"]

    all_cities = sorted({sensor["city_id"] for sensor in validated})

    cities_without_eligible_pm25 = [
        city
        for city in all_cities
        if statistics["eligible_pm25_city_counts"].get(city, 0) == 0
    ]

    run_id = generate_run_id()

    report = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_global_freshness_report": str(source_file),
        "source_location_registry": source_report["source_location_registry"],
        "source_consolidated_registry": source_report["source_consolidated_registry"],
        "freshness_reference_time": source_report["reference_time"],
        "standard_unit": STANDARD_UNIT,
        "unit_conversion_factors": (UNIT_CONVERSION_FACTORS),
        "total_sensors": len(validated),
        "target_sensors": len(target_sensors),
        "daily_ingestion_candidates": len(candidates),
        "development_eligible_sensors": len(eligible),
        "development_eligible_locations": len(statistics["eligible_location_ids"]),
        "candidates_excluded_by_unit": (len(candidates) - len(eligible)),
        "eligible_pm25_sensors": len(eligible_pm25),
        "eligible_pm25_locations": len(statistics["eligible_pm25_location_ids"]),
        "cities_without_eligible_pm25": (cities_without_eligible_pm25),
        **statistics,
        "pipeline_enabled_sensors": 0,
        "production_enabled_sensors": 0,
        "sensors": validated,
    }

    output_path = save_report(
        report,
        run_id,
    )

    print("\n" + "=" * 65)
    print("TARGET SENSOR ORIGINAL UNITS")
    print("=" * 65)

    print_counts(statistics["original_unit_counts"])

    print("\n" + "=" * 65)
    print("POLLUTANT-WISE UNIT DISTRIBUTION")
    print("=" * 65)

    for parameter, counts in sorted(statistics["parameter_unit_counts"].items()):

        print(f"\n{parameter.upper()}")

        print_counts(counts)

    print("\n" + "=" * 65)
    print("TARGET SENSOR UNIT VALIDATION")
    print("=" * 65)

    print_counts(statistics["target_unit_status_counts"])

    print("\n" + "=" * 65)
    print("RECENT CANDIDATE UNIT VALIDATION")
    print("=" * 65)

    print_counts(statistics["candidate_unit_status_counts"])

    print("\n" + "=" * 65)
    print("INGESTION ELIGIBILITY REASONS")
    print("=" * 65)

    print_counts(statistics["eligibility_reason_counts"])

    print("\n" + "=" * 65)
    print("DEVELOPMENT ELIGIBILITY BY POLLUTANT")
    print("=" * 65)

    print_counts(statistics["eligible_parameter_counts"])

    print("\n" + "=" * 65)
    print("CITY-WISE DEVELOPMENT ELIGIBILITY")
    print("=" * 65)

    print(f"{'City':15}" f"{'All eligible':>15}" f"{'PM2.5':>10}")

    for city in all_cities:

        total = statistics["eligible_city_counts"].get(city, 0)

        pm25 = statistics["eligible_pm25_city_counts"].get(city, 0)

        print(f"{city:15}" f"{total:>15}" f"{pm25:>10}")

    print("\n" + "=" * 65)
    print("FINAL UNIT VALIDATION SUMMARY")
    print("=" * 65)

    print(f"Total sensors: {len(validated)}")

    print(f"Target sensors: {len(target_sensors)}")

    print(f"Freshness candidates: {len(candidates)}")

    print(f"Development eligible sensors: " f"{len(eligible)}")

    print("Candidates excluded by unit: " f"{report['candidates_excluded_by_unit']}")

    print(
        "Development eligible locations: " f"{report['development_eligible_locations']}"
    )

    print(f"Eligible PM2.5 sensors: " f"{len(eligible_pm25)}")

    print("Eligible PM2.5 locations: " f"{report['eligible_pm25_locations']}")

    print(
        "Cities with eligible PM2.5 sensors: "
        f"{len(statistics['eligible_pm25_city_counts'])}"
    )

    print("Cities without eligible PM2.5 sensors: " f"{cities_without_eligible_pm25}")

    print("Sensor count reconciliation: PASSED")
    print("Sensor ID reconciliation: PASSED")
    print("Unit status reconciliation: PASSED")
    print("Eligibility reconciliation: PASSED")

    print("Pipeline enabled sensors: 0")
    print("Production enabled sensors: 0")
    print("API requests made: 0")

    print(f"\nOutput file: {output_path}")

    print("\nSENSOR UNIT VALIDATION COMPLETED")

    return output_path


if __name__ == "__main__":
    main()
