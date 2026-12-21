import json
from pathlib import Path
from collections import Counter

RESULTS_DIR = Path("data/discovery/sensor_discovery_results")


def load_latest_report():
    files = sorted(RESULTS_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No sensor discovery reports found.")

    source_file = files[-1]

    with source_file.open(encoding="utf-8") as file:
        data = json.load(file)

    if not isinstance(data, dict):
        raise ValueError("Invalid discovery report.")

    sensors = data.get("sensors")

    if not isinstance(sensors, list):
        raise ValueError("Invalid sensors field.")

    if data.get("total_sensors") != len(sensors):
        raise ValueError("Sensor count mismatch.")

    if any(not isinstance(s, dict) for s in sensors):
        raise ValueError("Invalid sensor record.")

    return source_file, data, sensors


def timestamp_type(value):
    if value is None:
        return "missing"

    return type(value).__name__


def main():
    print("=" * 65)
    print("DISCOVERED SENSOR METADATA INSPECTION")
    print("=" * 65)

    source_file, report, sensors = load_latest_report()

    print(f"\nSource: {source_file}")
    print(f"Total sensors: {len(sensors)}")
    print(f"Discovery completed: {report.get('completed_at')}")

    target_sensors = [
        sensor for sensor in sensors if sensor.get("is_target_pollutant") is True
    ]

    non_target_sensors = [
        sensor for sensor in sensors if sensor.get("is_target_pollutant") is False
    ]

    if len(target_sensors) + len(non_target_sensors) != len(sensors):
        raise ValueError("Invalid target pollutant flags.")

    print(f"Target sensors: {len(target_sensors)}")
    print(f"Non-target sensors: {len(non_target_sensors)}")

    print("\n" + "=" * 65)
    print("FIRST SENSOR RECORD")
    print("=" * 65)

    if sensors:
        print(
            json.dumps(
                sensors[0],
                indent=4,
                ensure_ascii=False,
            )
        )

    print("\n" + "=" * 65)
    print("TIMESTAMP STRUCTURE SUMMARY")
    print("=" * 65)

    for field in ("datetime_first", "datetime_last"):
        counts = Counter(timestamp_type(sensor.get(field)) for sensor in target_sensors)

        print(f"\nField: {field}")

        for value_type, count in sorted(counts.items()):
            print(f"  {value_type:<20} {count}")

    print("\n" + "=" * 65)
    print("TARGET POLLUTANT SENSOR DETAILS")
    print("=" * 65)

    for sensor in sorted(
        target_sensors,
        key=lambda item: (
            item["city_id"],
            item["location_id"],
            item["parameter"],
            item["sensor_id"],
        ),
    ):
        print("-" * 65)

        print(f"City: {sensor['city_id']}")
        print(f"Location ID: {sensor['location_id']}")
        print(f"Sensor ID: {sensor['sensor_id']}")
        print(f"Parameter: {sensor['parameter']}")
        print(f"Unit: {sensor['unit']}")

        print(
            "First measurement:",
            json.dumps(
                sensor.get("datetime_first"),
                ensure_ascii=False,
            ),
        )

        print(
            "Last measurement:",
            json.dumps(
                sensor.get("datetime_last"),
                ensure_ascii=False,
            ),
        )

        print(f"Sensor status: {sensor['sensor_status']}")
        print(f"Pipeline enabled: {sensor['pipeline_enabled']}")

    print("\n" + "=" * 65)
    print("PARAMETER AND UNIT SUMMARY")
    print("=" * 65)

    parameter_units = Counter(
        (sensor["parameter"], sensor["unit"]) for sensor in target_sensors
    )

    for (parameter, unit), count in sorted(parameter_units.items()):
        print(f"{parameter:<15} {unit:<15} {count}")

    print("\n" + "=" * 65)
    print("METADATA VALIDATION")
    print("=" * 65)

    sensor_ids = [sensor["sensor_id"] for sensor in sensors]

    if len(sensor_ids) != len(set(sensor_ids)):
        raise ValueError("Duplicate sensor IDs.")

    if report.get("target_pollutant_sensors") != len(target_sensors):
        raise ValueError("Target sensor count mismatch.")

    if any(sensor.get("pipeline_enabled") is not False for sensor in sensors):
        raise ValueError("Unvalidated sensors must remain disabled.")

    if any(sensor.get("production_enabled") is not False for sensor in sensors):
        raise ValueError("Production sensors must remain disabled.")

    print("Sensor ID uniqueness: PASSED")
    print("Sensor count reconciliation: PASSED")
    print("Target sensor reconciliation: PASSED")
    print("Pipeline safety validation: PASSED")
    print("Production safety validation: PASSED")

    print("\nSENSOR METADATA INSPECTION COMPLETED")


if __name__ == "__main__":
    main()
