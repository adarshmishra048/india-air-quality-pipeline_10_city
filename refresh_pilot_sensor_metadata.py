"""Refresh a fixed development pilot without changing its selected sensors."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from registry_loader import load_registries
from discover_location_sensors import (
    create_session,
    fetch_sensors,
    normalize_sensor,
    REQUEST_DELAY,
)
from classify_sensor_freshness import classify_freshness, parse_openaq_datetime

OUTPUT_DIR = Path("data/discovery/refreshed_pilot_registries")
REPORT_DIR = Path("data/metadata/pilot_metadata_refresh_runs")
CITIES = set(
    "delhi mumbai kolkata chennai bengaluru hyderabad lucknow jaipur pune ahmedabad".split()
)


def now():
    return datetime.now(timezone.utc)


def write_json(path, value):
    with path.open("x", encoding="utf-8") as f:
        json.dump(value, f, indent=4, ensure_ascii=False, allow_nan=False)


def refresh_record(old, location, results, reference):
    matches = [
        r for r in results if isinstance(r, dict) and r.get("id") == old["sensor_id"]
    ]
    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly one sensor {old['sensor_id']} at its registered location"
        )
    new = normalize_sensor(matches[0], location)
    for key in (
        "sensor_id",
        "location_id",
        "city_id",
        "parameter_id",
        "parameter",
        "unit",
    ):
        if new[key] != old[key]:
            raise ValueError(f"Sensor {old['sensor_id']} changed {key}")
    previous = parse_openaq_datetime(old.get("datetime_last"))
    latest = parse_openaq_datetime(new.get("datetime_last"))
    if previous is not None and (latest is None or latest < previous):
        raise ValueError("Last measurement timestamp regressed")
    updated = {
        **old,
        "datetime_first": new["datetime_first"],
        "datetime_last": new["datetime_last"],
    }
    freshness = classify_freshness(updated, reference)
    if freshness["status"] != "recent":
        raise ValueError(
            f"Sensor {old['sensor_id']}: {freshness['status']} ({freshness['reason']})"
        )
    updated.update(
        sensor_status="recent",
        freshness_age_hours=freshness["age_hours"],
        freshness_reason=freshness["reason"],
        freshness_reference_time=reference.isoformat(),
    )
    return updated


def refresh_registry(source, execute=False):
    source = Path(source)
    registry = load_registries(source)
    if (
        registry["registry_type"] != "development_pilot"
        or {c["city_id"] for c in registry["cities"]} != CITIES
    ):
        raise ValueError("Expected the ten-city development pilot")
    sensors = registry["sensors"]
    locations = {l["location_id"]: l for l in registry["locations"]}
    if len(sensors) != 10 or len(locations) != 10:
        raise ValueError("Expected ten sensors and ten locations")
    print(f"Planned sensors: {len(sensors)}")
    if not execute:
        print("DRY RUN: API requests: 0; files created: 0")
        return None
    run_id = now().strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:12]
    REPORT_DIR.mkdir(parents=True, exist_ok=True)
    report = {
        "run_id": run_id,
        "source_registry": str(source),
        "started_at": now().isoformat(),
        "status": "failed",
        "locations": [],
        "output_registry": None,
        "production_approved": False,
    }
    responses = {}
    try:
        with create_session() as session:
            for i, sensor in enumerate(sensors):
                location_id = sensor["location_id"]
                if i:
                    time.sleep(REQUEST_DELAY)
                result = fetch_sensors(session, location_id, run_id)
                report["locations"].append(
                    {
                        "location_id": location_id,
                        "sensor_id": sensor["sensor_id"],
                        **{
                            k: result[k]
                            for k in (
                                "status",
                                "attempt_count",
                                "raw_file_paths",
                                "error",
                            )
                        },
                    }
                )
                if result["status"] != "success":
                    raise RuntimeError(
                        f"Location {location_id}: {result['status']} {result['error']}"
                    )
                responses[location_id] = result["sensors"]
        reference = now()
        updated = [
            refresh_record(
                s, locations[s["location_id"]], responses[s["location_id"]], reference
            )
            for s in sensors
        ]
        manifest = {
            **registry["manifest"],
            "run_id": run_id,
            "created_at": reference.isoformat(),
            "freshness_reference_time": reference.isoformat(),
            "source_pilot_registry": str(source),
            "metadata_refresh_run_id": run_id,
            "api_requests_made": sum(r["attempt_count"] for r in report["locations"]),
        }
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        destination = OUTPUT_DIR / run_id
        # Stage under the same filesystem and validate using the final directory name.
        with TemporaryDirectory(dir=OUTPUT_DIR, prefix=".staging-") as temp:
            staged = Path(temp) / run_id
            staged.mkdir()
            for name, value in [
                ("cities", registry["cities"]),
                ("locations", registry["locations"]),
                ("sensors", updated),
                ("manifest", manifest),
            ]:
                write_json(staged / f"{name}.json", value)
            load_registries(staged)
            if destination.exists():
                raise FileExistsError(destination)
            staged.rename(destination)
        report.update(
            status="success",
            output_registry=str(destination),
            refreshed_sensors=len(updated),
        )
        print(f"Refreshed registry: {destination}")
        return destination
    except BaseException as error:
        report["error"] = str(error)
        raise
    finally:
        report["completed_at"] = now().isoformat()
        report["recorded_api_attempts"] = sum(
            r["attempt_count"] for r in report["locations"]
        )
        path = REPORT_DIR / f"{run_id}.json"
        write_json(path, report)
        print(f"Refresh report: {path}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-dir", required=True, type=Path)
    group = parser.add_mutually_exclusive_group()
    group.add_argument("--dry-run", action="store_true")
    group.add_argument("--execute", action="store_true")
    args = parser.parse_args()
    try:
        refresh_registry(args.registry_dir, args.execute)
        return 0
    except Exception as error:
        print(f"REFRESH FAILED: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
