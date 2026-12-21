"""Read only the Bronze pages belonging to an explicit extraction manifest."""

import json
from pathlib import Path


def read_json(path):
    with Path(path).open(encoding="utf-8") as file:
        return json.load(file)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def count(value, label):
    require(type(value) is int and value >= 0, f"Invalid {label}: {value!r}")
    return value


def read_bronze_batch(manifest_path):
    """Return the manifest and reconciled sensor batches; make no API calls."""
    manifest_path = Path(manifest_path)
    manifest = read_json(manifest_path)
    require(isinstance(manifest, dict), "Manifest must be a JSON object.")
    require(
        isinstance(manifest.get("run_id"), str) and manifest["run_id"],
        "Missing manifest run ID.",
    )
    entries = manifest.get("extractions")
    require(isinstance(entries, list) and entries, "No extraction records.")
    require(
        count(manifest.get("total_sensors"), "total_sensors") == len(entries),
        "Sensor count mismatch.",
    )
    sensors, files_seen = set(), set()
    batches = []
    totals = {"success": 0, "no_data": 0}
    total_records = total_pages = 0

    for entry in entries:
        require(isinstance(entry, dict), "Invalid extraction record.")
        sensor_id = entry.get("sensor_id")
        require(type(sensor_id) is int and sensor_id > 0, "Invalid sensor ID.")
        require(sensor_id not in sensors, f"Repeated sensor ID: {sensor_id}")
        sensors.add(sensor_id)
        require(
            type(entry.get("location_id")) is int and entry["location_id"] > 0,
            f"Invalid location ID for sensor {sensor_id}.",
        )
        for key in ("city_id", "parameter", "unit", "datetime_from", "datetime_to"):
            require(
                isinstance(entry.get(key), str) and entry[key].strip(),
                f"Sensor {sensor_id}: missing {key}.",
            )
        status = entry.get("status")
        require(
            status in totals,
            f"Sensor {sensor_id}: incomplete/failed extraction ({status}); "
            "repair or repeat extraction before processing.",
        )
        totals[status] += 1
        paths = entry.get("raw_file_paths")
        require(isinstance(paths, list), f"Sensor {sensor_id}: invalid raw paths.")
        records = []
        for page_number, raw_path in enumerate(paths, start=1):
            require(isinstance(raw_path, str) and raw_path, "Invalid raw path.")
            path = Path(raw_path)
            require(
                path.parent.name == f"sensor_id={sensor_id}",
                f"Wrong sensor partition: {path}",
            )
            resolved = path.resolve(strict=True)
            require(resolved not in files_seen, f"Repeated Bronze file: {path}")
            files_seen.add(resolved)
            payload = read_json(path)
            require(isinstance(payload, dict), f"Invalid Bronze object: {path}")
            meta = payload.get("meta")
            require(
                isinstance(meta, dict) and meta.get("page") == page_number,
                f"Wrong/missing page number: {path}",
            )
            results = payload.get("results")
            require(isinstance(results, list), f"Invalid results array: {path}")
            records.extend(
                {
                    "source_raw_file": str(path),
                    "source_page": page_number,
                    "source_record_index": i,
                    "raw": record,
                }
                for i, record in enumerate(results)
            )
        require(
            len(paths) == count(entry.get("pages_retrieved"), "pages_retrieved"),
            f"Sensor {sensor_id}: page count mismatch.",
        )
        if "pages_validated" in entry:
            require(
                len(paths) == count(entry["pages_validated"], "pages_validated"),
                f"Sensor {sensor_id}: validated page count mismatch.",
            )
        require(
            len(records) == count(entry.get("measurement_count"), "measurement_count"),
            f"Sensor {sensor_id}: record count mismatch.",
        )
        reported = entry.get("api_reported_total")
        if reported is not None:
            require(
                len(records) == count(reported, "api_reported_total"),
                f"Sensor {sensor_id}: API count mismatch.",
            )
        require(
            (status == "success" and bool(records))
            or (status == "no_data" and not records),
            f"Sensor {sensor_id}: status/record count mismatch.",
        )
        total_records += len(records)
        total_pages += len(paths)
        batches.append({"extraction": entry, "raw_records": records})

    checks = {
        "processed_sensors": len(entries),
        "successful_sensors": totals["success"],
        "no_data_sensors": totals["no_data"],
        "failed_sensors": 0,
        "interrupted_sensors": 0,
        "unprocessed_sensors": 0,
        "total_measurements": total_records,
        "successful_measurements": total_records,
        "partial_measurements": 0,
        "total_pages_retrieved": total_pages,
    }
    for key, expected in checks.items():
        require(
            count(manifest.get(key), key) == expected,
            f"Manifest reconciliation failed: {key}.",
        )
    return manifest, batches
