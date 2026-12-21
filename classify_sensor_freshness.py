import json
from pathlib import Path
from datetime import datetime, timezone, timedelta
from collections import Counter, defaultdict

RESULTS_DIR = Path("data/discovery/sensor_discovery_results")

OUTPUT_DIR = Path("data/discovery/sensor_freshness_reports")

RECENT_THRESHOLD = timedelta(hours=24)
DELAYED_THRESHOLD = timedelta(days=7)
STALE_THRESHOLD = timedelta(days=30)


def utc_now():
    return datetime.now(timezone.utc)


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

    sensor_ids = [sensor["sensor_id"] for sensor in sensors]

    if len(sensor_ids) != len(set(sensor_ids)):
        raise ValueError("Duplicate sensor IDs.")

    return source_file, data


def parse_timestamp(value):
    if value is None:
        return None

    if not isinstance(value, str):
        raise ValueError("Timestamp must be a string.")

    timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))

    if timestamp.tzinfo is None:
        raise ValueError("Timestamp must be timezone-aware.")

    return timestamp.astimezone(timezone.utc)


def parse_openaq_datetime(value):
    if value is None:
        return None

    if not isinstance(value, dict):
        raise ValueError("Expected OpenAQ datetime object.")

    utc_value = value.get("utc")
    local_value = value.get("local")

    if utc_value is None:
        raise ValueError("Missing UTC timestamp.")

    utc_timestamp = parse_timestamp(utc_value)

    if local_value is not None:
        local_timestamp = parse_timestamp(local_value)

        if local_timestamp != utc_timestamp:
            raise ValueError("UTC and local timestamps disagree.")

    return utc_timestamp


def classify_freshness(sensor, reference_time):
    try:
        first_timestamp = parse_openaq_datetime(sensor.get("datetime_first"))

        last_timestamp = parse_openaq_datetime(sensor.get("datetime_last"))

        if last_timestamp is None:
            return {
                "status": "unknown",
                "age_hours": None,
                "reason": "Missing last measurement timestamp.",
            }

        if last_timestamp > reference_time:
            raise ValueError("Last measurement is in the future.")

        if first_timestamp is not None:
            if first_timestamp > last_timestamp:
                raise ValueError("First measurement occurs after last.")

        age = reference_time - last_timestamp

        age_hours = round(
            age.total_seconds() / 3600,
            2,
        )

        if age <= RECENT_THRESHOLD:
            status = "recent"

        elif age <= DELAYED_THRESHOLD:
            status = "delayed"

        elif age <= STALE_THRESHOLD:
            status = "stale"

        else:
            status = "historical"

        return {
            "status": status,
            "age_hours": age_hours,
            "reason": "Classified using last measurement age.",
        }

    except (ValueError, TypeError, OverflowError) as error:
        return {
            "status": "needs_review",
            "age_hours": None,
            "reason": str(error),
        }


def build_freshness_records(
    sensors,
    reference_time,
    source_file,
):
    records = []

    for sensor in sensors:
        freshness = classify_freshness(
            sensor,
            reference_time,
        )

        is_target = sensor.get("is_target_pollutant")

        if not isinstance(is_target, bool):
            raise ValueError("Invalid target pollutant flag.")

        daily_candidate = (
            is_target
            and freshness["status"] == "recent"
            and sensor.get("location_classification_status") == "provisional"
        )

        record = {
            **sensor,
            "sensor_status": freshness["status"],
            "freshness_age_hours": freshness["age_hours"],
            "freshness_reason": freshness["reason"],
            "freshness_reference_time": (reference_time.isoformat()),
            "daily_ingestion_candidate": daily_candidate,
            "pipeline_enabled": False,
            "production_enabled": False,
            "source_discovery_report": str(source_file),
        }

        records.append(record)

    return records


def main():
    print("=" * 65)
    print("SENSOR FRESHNESS CLASSIFICATION")
    print("=" * 65)

    source_file, report = load_latest_report()

    sensors = report["sensors"]

    reference_time = parse_timestamp(report.get("completed_at"))

    if reference_time is None:
        raise ValueError("Missing discovery completion timestamp.")

    records = build_freshness_records(
        sensors,
        reference_time,
        source_file,
    )

    target_sensors = [sensor for sensor in records if sensor["is_target_pollutant"]]

    if len(target_sensors) != report.get("target_pollutant_sensors"):
        raise ValueError("Target sensor count mismatch.")

    all_status_counts = Counter(sensor["sensor_status"] for sensor in records)

    target_status_counts = Counter(sensor["sensor_status"] for sensor in target_sensors)

    city_status_counts = defaultdict(Counter)

    for sensor in target_sensors:
        city_status_counts[sensor["city_id"]][sensor["sensor_status"]] += 1

    daily_candidates = [
        sensor for sensor in records if sensor["daily_ingestion_candidate"]
    ]

    if sum(all_status_counts.values()) != len(sensors):
        raise ValueError("Sensor reconciliation failed.")

    if sum(target_status_counts.values()) != len(target_sensors):
        raise ValueError("Target sensor reconciliation failed.")

    now = utc_now()
    run_id = now.strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_discovery_report": str(source_file),
        "reference_time": reference_time.isoformat(),
        "freshness_policy": {
            "recent_max_hours": 24,
            "delayed_max_days": 7,
            "stale_max_days": 30,
        },
        "total_sensors": len(records),
        "target_sensors": len(target_sensors),
        "all_sensor_status_counts": dict(all_status_counts),
        "target_sensor_status_counts": dict(target_status_counts),
        "city_status_counts": {
            city_id: dict(counts) for city_id, counts in city_status_counts.items()
        },
        "daily_ingestion_candidates": len(daily_candidates),
        "pipeline_enabled_sensors": 0,
        "production_enabled_sensors": 0,
        "sensors": records,
    }

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path = OUTPUT_DIR / f"{run_id}.json"

    with output_path.open("x", encoding="utf-8") as file:
        json.dump(
            output,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print(f"\nSource: {source_file}")
    print(f"Reference time: {reference_time.isoformat()}")
    print(f"Total sensors: {len(records)}")
    print(f"Target sensors: {len(target_sensors)}")

    print("\n" + "=" * 65)
    print("ALL SENSOR FRESHNESS SUMMARY")
    print("=" * 65)

    for status, count in sorted(all_status_counts.items()):
        print(f"{status:<20} {count}")

    print("\n" + "=" * 65)
    print("TARGET SENSOR FRESHNESS SUMMARY")
    print("=" * 65)

    statuses = [
        "recent",
        "delayed",
        "stale",
        "historical",
        "unknown",
        "needs_review",
    ]

    for status in statuses:
        print(f"{status:<20}" f"{target_status_counts[status]}")

    print("\n" + "=" * 65)
    print("CITY-WISE TARGET SENSOR FRESHNESS")
    print("=" * 65)

    for city_id, counts in sorted(city_status_counts.items()):
        print(f"\nCity: {city_id}")

        for status, count in sorted(counts.items()):
            print(f"  {status:<20} {count}")

    print("\n" + "=" * 65)
    print("DAILY INGESTION CANDIDATES")
    print("=" * 65)

    for sensor in sorted(
        daily_candidates,
        key=lambda item: (
            item["city_id"],
            item["parameter"],
            item["sensor_id"],
        ),
    ):
        print(
            f"{sensor['city_id']:<15}"
            f"{sensor['sensor_id']:<12}"
            f"{sensor['parameter']:<10}"
            f"{sensor['freshness_age_hours']} hours"
        )

    print("\n" + "=" * 65)
    print("FRESHNESS CLASSIFICATION SUMMARY")
    print("=" * 65)

    print(f"Total classified sensors: {len(records)}")
    print(f"Target sensors: {len(target_sensors)}")
    print(f"Daily ingestion candidates: {len(daily_candidates)}")
    print("Pipeline enabled sensors: 0")
    print("Production enabled sensors: 0")
    print("API requests made: 0")
    print(f"Output file: {output_path}")

    print("\nSENSOR FRESHNESS REPORT CREATED")


if __name__ == "__main__":
    main()
