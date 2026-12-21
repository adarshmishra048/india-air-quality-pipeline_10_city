import json
import os
import time
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

import requests

API_BASE_URL = "https://api.openaq.org/v3"

BATCH_DIR = Path("data/discovery/sensor_discovery_batches")

RAW_DIR = Path("data/bronze/openaq/sensors")

OUTPUT_DIR = Path("data/discovery/sensor_discovery_results")

TARGET_PARAMETERS = {
    "pm25",
    "pm10",
    "no2",
    "so2",
    "co",
    "o3",
}

MAX_ATTEMPTS = 3
REQUEST_DELAY = 2
MAX_RETRY_WAIT = 60

RETRYABLE_STATUS_CODES = {
    429,
    500,
    502,
    503,
    504,
}


def utc_now():
    return datetime.now(timezone.utc)


def generate_run_id():
    return utc_now().strftime("%Y%m%dT%H%M%S%fZ")


def load_latest_batch(batch_path=None):

    if batch_path is None:

        files = sorted(BATCH_DIR.glob("*.json"))

        if not files:
            raise FileNotFoundError("No sensor discovery batches found.")

        source_file = files[-1]

    else:
        source_file = Path(batch_path)

        if not source_file.is_file():
            raise FileNotFoundError(f"Batch file not found: {source_file}")

    with source_file.open(encoding="utf-8") as file:
        data = json.load(file)

    if not isinstance(data, dict):
        raise ValueError("Invalid batch report.")

    locations = data.get("locations")

    if not isinstance(locations, list):
        raise ValueError("Invalid batch locations.")

    if data.get("actual_batch_size") != len(locations):
        raise ValueError("Batch size mismatch.")

    location_ids = [location["location_id"] for location in locations]

    if len(location_ids) != len(set(location_ids)):
        raise ValueError("Duplicate location IDs.")

    if not locations:
        raise ValueError("Discovery batch is empty.")

    return source_file, locations


def create_session():
    api_key = os.environ.get("OPENAQ_API_KEY")

    if not api_key:
        raise EnvironmentError("OPENAQ_API_KEY is not configured.")

    session = requests.Session()

    session.headers.update(
        {
            "X-API-Key": api_key,
            "Accept": "application/json",
        }
    )

    return session


def save_raw_response(
    response,
    location_id,
    run_id,
    attempt,
):
    output_dir = RAW_DIR / f"location_id={location_id}" / f"run_id={run_id}"

    output_dir.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path = output_dir / f"attempt_{attempt}.json"

    with output_path.open("xb") as file:
        file.write(response.content)

    return str(output_path)


def fetch_sensors(session, location_id, run_id):
    url = f"{API_BASE_URL}/locations/" f"{location_id}/sensors"

    raw_paths = []
    last_error = None

    for attempt in range(1, MAX_ATTEMPTS + 1):
        print(f"  Request attempt " f"{attempt}/{MAX_ATTEMPTS}")

        try:
            response = session.get(
                url,
                timeout=(10, 30),
            )

            raw_path = save_raw_response(
                response,
                location_id,
                run_id,
                attempt,
            )

            raw_paths.append(raw_path)

            status_code = response.status_code

            if status_code in (401, 403):
                return {
                    "status": "authentication_failed",
                    "sensors": [],
                    "attempt_count": attempt,
                    "raw_file_paths": raw_paths,
                    "error": f"HTTP {status_code}",
                }

            if status_code in RETRYABLE_STATUS_CODES:
                last_error = f"HTTP {status_code}"

                retry_after = response.headers.get("Retry-After")

                delay = 2**attempt

                if retry_after:
                    try:
                        delay = max(
                            delay,
                            int(retry_after),
                        )
                    except ValueError:
                        # Do not guess the meaning of an
                        # unsupported Retry-After value.
                        return {
                            "status": "retry_deferred",
                            "sensors": [],
                            "attempt_count": attempt,
                            "raw_file_paths": raw_paths,
                            "error": (
                                "Unsupported Retry-After " "header; retry later."
                            ),
                        }

                if delay > MAX_RETRY_WAIT:
                    return {
                        "status": "retry_deferred",
                        "sensors": [],
                        "attempt_count": attempt,
                        "raw_file_paths": raw_paths,
                        "error": (f"Required wait: {delay}s. " "Retry later."),
                    }

                if attempt < MAX_ATTEMPTS:
                    print(f"  Retrying in {delay}s...")
                    time.sleep(delay)

                continue

            if status_code != 200:
                return {
                    "status": "failed",
                    "sensors": [],
                    "attempt_count": attempt,
                    "raw_file_paths": raw_paths,
                    "error": f"HTTP {status_code}",
                }

            try:
                data = response.json()
            except ValueError:
                return {
                    "status": "failed",
                    "sensors": [],
                    "attempt_count": attempt,
                    "raw_file_paths": raw_paths,
                    "error": "Invalid JSON response.",
                }

            if not isinstance(data, dict):
                return {
                    "status": "failed",
                    "sensors": [],
                    "attempt_count": attempt,
                    "raw_file_paths": raw_paths,
                    "error": "Expected JSON object.",
                }

            sensors = data.get("results")

            if not isinstance(sensors, list):
                return {
                    "status": "failed",
                    "sensors": [],
                    "attempt_count": attempt,
                    "raw_file_paths": raw_paths,
                    "error": "Invalid results field.",
                }

            return {
                "status": "success",
                "sensors": sensors,
                "attempt_count": attempt,
                "raw_file_paths": raw_paths,
                "error": None,
            }

        except (
            requests.exceptions.Timeout,
            requests.exceptions.ConnectionError,
        ) as error:

            last_error = type(error).__name__

            if attempt < MAX_ATTEMPTS:
                delay = 2**attempt
                print(f"  Retrying in {delay}s...")
                time.sleep(delay)

        except requests.exceptions.RequestException as error:
            last_error = type(error).__name__
            break

    return {
        "status": "failed",
        "sensors": [],
        "attempt_count": attempt,
        "raw_file_paths": raw_paths,
        "error": last_error,
    }


def normalize_sensor(sensor, location):
    if not isinstance(sensor, dict):
        raise ValueError("Invalid sensor record.")

    sensor_id = sensor.get("id")

    if isinstance(sensor_id, bool) or not isinstance(sensor_id, int) or sensor_id <= 0:
        raise ValueError("Invalid sensor ID.")

    parameter = sensor.get("parameter")

    if not isinstance(parameter, dict):
        raise ValueError(f"Invalid parameter: {sensor_id}")

    parameter_name = parameter.get("name")
    unit = parameter.get("units")

    if not isinstance(parameter_name, str) or not parameter_name.strip():
        raise ValueError(f"Missing parameter name: {sensor_id}")

    if not isinstance(unit, str) or not unit.strip():
        raise ValueError(f"Missing sensor unit: {sensor_id}")

    parameter_name = parameter_name.strip().lower()

    return {
        "sensor_id": sensor_id,
        "sensor_name": sensor.get("name"),
        "location_id": location["location_id"],
        "location_name": location["location_name"],
        "city_id": location["city_id"],
        "provider": location.get("provider"),
        "parameter_id": parameter.get("id"),
        "parameter": parameter_name,
        "unit": unit,
        "datetime_first": sensor.get("datetimeFirst"),
        "datetime_last": sensor.get("datetimeLast"),
        "is_target_pollutant": (parameter_name in TARGET_PARAMETERS),
        "location_classification_status": ("provisional"),
        "sensor_status": "unknown",
        "pipeline_enabled": False,
        "production_enabled": False,
    }


def main(batch_path=None):
    print("=" * 65)
    print("OPENAQ LOCATION SENSOR DISCOVERY")
    print("=" * 65)

    source_file, locations = load_latest_batch(batch_path)

    run_id = generate_run_id()
    started_at = utc_now().isoformat()

    print(f"\nSource batch: {source_file}")
    print(f"Locations to process: {len(locations)}")

    all_sensors = []
    location_results = []
    invalid_sensors = []
    stop_reason = None

    with create_session() as session:

        for index, location in enumerate(locations, 1):

            location_id = location["location_id"]

            print("\n" + "=" * 65)
            print(f"LOCATION {index}/{len(locations)}")
            print("=" * 65)

            print(f"City: {location['city_id']}")
            print(f"Location ID: {location_id}")
            print(f"Name: {location['location_name']}")

            result = fetch_sensors(
                session,
                location_id,
                run_id,
            )

            normalized = []
            invalid_count = 0

            if result["status"] == "success":

                for sensor in result["sensors"]:
                    try:
                        record = normalize_sensor(
                            sensor,
                            location,
                        )

                        normalized.append(record)

                    except ValueError as error:
                        invalid_count += 1

                        invalid_sensors.append(
                            {
                                "location_id": location_id,
                                "sensor": sensor,
                                "error": str(error),
                            }
                        )

                all_sensors.extend(normalized)

            target_count = sum(sensor["is_target_pollutant"] for sensor in normalized)

            location_results.append(
                {
                    "location_id": location_id,
                    "city_id": location["city_id"],
                    "status": result["status"],
                    "attempt_count": result["attempt_count"],
                    "raw_sensor_count": len(result["sensors"]),
                    "valid_sensor_count": len(normalized),
                    "invalid_sensor_count": invalid_count,
                    "target_sensor_count": target_count,
                    "raw_file_paths": result["raw_file_paths"],
                    "error": result["error"],
                }
            )

            print(f"Status: {result['status']}")
            print(f"Valid sensors: {len(normalized)}")
            print(f"Invalid sensors: {invalid_count}")
            print(f"Target pollutant sensors: {target_count}")

            if result["error"]:
                print(f"Error: {result['error']}")

            if (
                result["status"]
                in {
                    "authentication_failed",
                    "retry_deferred",
                }
                or result["error"] == "HTTP 429"
            ):

                stop_reason = result["error"]
                print("\nStopping further API requests.")
                break

            if index < len(locations):
                time.sleep(REQUEST_DELAY)

    sensor_id_counts = Counter(sensor["sensor_id"] for sensor in all_sensors)

    duplicate_sensor_ids = sorted(
        sensor_id for sensor_id, count in sensor_id_counts.items() if count > 1
    )

    parameter_counts = Counter(sensor["parameter"] for sensor in all_sensors)

    status_counts = Counter(result["status"] for result in location_results)

    target_sensors = [sensor for sensor in all_sensors if sensor["is_target_pollutant"]]

    processed_ids = {result["location_id"] for result in location_results}

    unprocessed_ids = [
        location["location_id"]
        for location in locations
        if location["location_id"] not in processed_ids
    ]

    output = {
        "run_id": run_id,
        "started_at": started_at,
        "completed_at": utc_now().isoformat(),
        "source_batch": str(source_file),
        "total_locations": len(locations),
        "processed_locations": len(location_results),
        "unprocessed_location_ids": unprocessed_ids,
        "location_status_counts": dict(status_counts),
        "stop_reason": stop_reason,
        "total_sensors": len(all_sensors),
        "unique_sensor_ids": len(sensor_id_counts),
        "target_pollutant_sensors": len(target_sensors),
        "invalid_sensor_count": len(invalid_sensors),
        "duplicate_sensor_ids": duplicate_sensor_ids,
        "parameter_counts": dict(parameter_counts),
        "location_results": location_results,
        "invalid_sensors": invalid_sensors,
        "sensors": all_sensors,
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

    print("\n" + "=" * 65)
    print("POLLUTANT AND PARAMETER SUMMARY")
    print("=" * 65)

    for parameter, count in sorted(parameter_counts.items()):
        print(f"{parameter:<25} {count}")

    print("\n" + "=" * 65)
    print("SENSOR DISCOVERY SUMMARY")
    print("=" * 65)

    print(f"Batch locations: {len(locations)}")
    print(f"Processed locations: {len(location_results)}")
    print(f"Successful locations: {status_counts['success']}")
    print(f"Unprocessed locations: {len(unprocessed_ids)}")

    print(f"Total valid sensors: {len(all_sensors)}")
    print(f"Unique sensor IDs: {len(sensor_id_counts)}")
    print(f"Target pollutant sensors: {len(target_sensors)}")
    print(f"Invalid sensors: {len(invalid_sensors)}")
    print(f"Duplicate sensor IDs: {len(duplicate_sensor_ids)}")

    print(f"Output file: {output_path}")

    if duplicate_sensor_ids:
        print("\nWARNING: Duplicate sensor IDs " "require investigation.")

    if stop_reason:
        print(f"\nDiscovery stopped: {stop_reason}")

    print("\nSENSOR DISCOVERY REPORT CREATED")

    return output_path


if __name__ == "__main__":
    main()
