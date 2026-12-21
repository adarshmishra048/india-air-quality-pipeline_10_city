import json
from pathlib import Path
from collections import Counter
from datetime import datetime, timezone

from maintenance.prepare_sensor_discovery_batch import (
    load_latest_registry,
    filter_eligible_locations,
)

RESULTS_DIR = Path("data/discovery/sensor_discovery_results")

OUTPUT_DIR = Path("data/discovery/sensor_discovery_states")


def load_discovery_history():
    reports = []

    for path in sorted(RESULTS_DIR.glob("*.json")):

        with path.open(encoding="utf-8") as file:
            report = json.load(file)

        if not isinstance(report, dict):
            raise ValueError(f"Invalid discovery report: {path}")

        results = report.get("location_results")

        if not isinstance(results, list):
            raise ValueError(f"Invalid location results: {path}")

        if report.get("processed_locations") != len(results):
            raise ValueError(f"Processed location count mismatch: {path}")

        location_ids = [result["location_id"] for result in results]

        if len(location_ids) != len(set(location_ids)):
            raise ValueError(f"Duplicate location results: {path}")

        reports.append((path, report))

    return reports


def build_location_history(reports):
    history = {}

    for path, report in reports:

        for result in report["location_results"]:

            location_id = result["location_id"]

            if location_id not in history:
                history[location_id] = {
                    "location_id": location_id,
                    "discovery_runs": 0,
                    "total_attempts": 0,
                    "successful_runs": 0,
                    "last_status": None,
                    "last_error": None,
                    "last_report": None,
                    "last_successful_report": None,
                }

            record = history[location_id]

            record["discovery_runs"] += 1

            record["total_attempts"] += result.get("attempt_count", 0)

            record["last_status"] = result["status"]
            record["last_error"] = result.get("error")
            record["last_report"] = str(path)

            if (
                result["status"] == "success"
                and result.get("invalid_sensor_count") == 0
            ):
                record["successful_runs"] += 1
                record["last_successful_report"] = str(path)

    return history


def build_discovery_state(eligible, history):
    states = []

    for location in eligible:

        location_id = location["location_id"]
        previous = history.get(location_id)

        if previous is None:
            discovery_status = "pending"

        elif previous["successful_runs"] > 0:
            discovery_status = "completed"

        else:
            discovery_status = "retry_required"

        state = {
            "location_id": location_id,
            "location_name": location["location_name"],
            "city_id": location["city_id"],
            "discovery_status": discovery_status,
            "discovery_runs": (previous["discovery_runs"] if previous else 0),
            "total_attempts": (previous["total_attempts"] if previous else 0),
            "last_status": (previous["last_status"] if previous else None),
            "last_error": (previous["last_error"] if previous else None),
            "last_report": (previous["last_report"] if previous else None),
            "last_successful_report": (
                previous["last_successful_report"] if previous else None
            ),
        }

        states.append(state)

    return states


def main():
    print("=" * 65)
    print("SENSOR DISCOVERY STATE RECONCILIATION")
    print("=" * 65)

    source_file, locations = load_latest_registry()

    eligible, excluded = filter_eligible_locations(locations)

    reports = load_discovery_history()

    history = build_location_history(reports)

    states = build_discovery_state(
        eligible,
        history,
    )

    status_counts = Counter(state["discovery_status"] for state in states)

    if len(eligible) + len(excluded) != len(locations):
        raise ValueError("Location eligibility reconciliation failed.")

    if sum(status_counts.values()) != len(eligible):
        raise ValueError("Discovery state reconciliation failed.")

    eligible_ids = {location["location_id"] for location in eligible}

    historical_only_ids = sorted(set(history) - eligible_ids)

    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_location_registry": str(source_file),
        "source_discovery_reports": [str(path) for path, report in reports],
        "total_registered_locations": len(locations),
        "eligible_locations": len(eligible),
        "excluded_locations": len(excluded),
        "discovery_reports_found": len(reports),
        "completed_locations": status_counts["completed"],
        "pending_locations": status_counts["pending"],
        "retry_required_locations": (status_counts["retry_required"]),
        "historical_only_location_ids": historical_only_ids,
        "locations": states,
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

    print(f"\nSource registry: {source_file}")
    print(f"Registered locations: {len(locations)}")
    print(f"Eligible locations: {len(eligible)}")
    print(f"Excluded locations: {len(excluded)}")
    print(f"Discovery reports found: {len(reports)}")

    print("\n" + "=" * 65)
    print("DISCOVERY STATE SUMMARY")
    print("=" * 65)

    for status in (
        "completed",
        "pending",
        "retry_required",
    ):
        print(f"{status:<25} {status_counts[status]}")

    print("\n" + "=" * 65)
    print("COMPLETED LOCATIONS")
    print("=" * 65)

    for state in states:

        if state["discovery_status"] == "completed":

            print(
                f"{state['city_id']:<15}"
                f"{state['location_id']:<12}"
                f"{state['location_name']}"
            )

    print("\n" + "=" * 65)
    print("CITY-WISE DISCOVERY PROGRESS")
    print("=" * 65)

    for city_id in sorted({state["city_id"] for state in states}):

        city_states = [state for state in states if state["city_id"] == city_id]

        completed = sum(
            state["discovery_status"] == "completed" for state in city_states
        )

        total = len(city_states)

        percentage = completed / total * 100

        print(f"{city_id:<15}" f"{completed:>3}/{total:<3}" f"{percentage:>8.2f}%")

    print("\n" + "=" * 65)
    print("RECONCILIATION SUMMARY")
    print("=" * 65)

    print(f"Eligible locations: {len(eligible)}")
    print(f"Accounted locations: {len(states)}")
    print(f"Historical-only locations: {len(historical_only_ids)}")
    print("Reconciliation: PASSED")
    print("API requests made: 0")
    print(f"Output file: {output_path}")

    print("\nSENSOR DISCOVERY STATE CREATED")


if __name__ == "__main__":
    main()
