import json
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

REGISTRY_DIR = Path("data/discovery/provisional_location_registries")

OUTPUT_DIR = Path("data/discovery/sensor_discovery_batches")

BATCH_SIZE = 5


def load_latest_registry():
    files = sorted(REGISTRY_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No provisional location registries found.")

    source_file = files[-1]

    with source_file.open(encoding="utf-8") as file:
        data = json.load(file)

    locations = data.get("locations")

    if not isinstance(locations, list):
        raise ValueError("Invalid locations field.")

    if data.get("registered_locations") != len(locations):
        raise ValueError("Location count mismatch.")

    location_ids = [location["location_id"] for location in locations]

    if len(location_ids) != len(set(location_ids)):
        raise ValueError("Duplicate location IDs.")

    return source_file, locations


def filter_eligible_locations(locations):
    eligible = []
    excluded = []

    for location in locations:
        reason = None

        if location.get("development_enabled") is not True:
            reason = "development_disabled"

        elif location.get("classification_status") != "provisional":
            reason = "unexpected_classification_status"

        elif location.get("is_mobile") is not False:
            reason = "mobile_or_unknown_location"

        elif location.get("is_monitor") is not True:
            reason = "not_monitor_or_unknown"

        if reason:
            excluded.append(
                {
                    "location_id": location["location_id"],
                    "reason": reason,
                }
            )
        else:
            eligible.append(location)

    return eligible, excluded


def create_batch(eligible):
    # Select locations from different cities first.
    selected = []
    selected_cities = set()
    selected_ids = set()

    for location in eligible:
        city_id = location["city_id"]

        if city_id in selected_cities:
            continue

        selected.append(location)
        selected_cities.add(city_id)
        selected_ids.add(location["location_id"])

        if len(selected) >= BATCH_SIZE:
            break

    # Fill remaining slots if fewer cities are available.
    if len(selected) < BATCH_SIZE:
        for location in eligible:
            if location["location_id"] in selected_ids:
                continue

            selected.append(location)
            selected_ids.add(location["location_id"])

            if len(selected) >= BATCH_SIZE:
                break

    batch = []

    for location in selected:
        batch.append(
            {
                "location_id": location["location_id"],
                "location_name": location["location_name"],
                "city_id": location["city_id"],
                "provider": location.get("provider"),
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "classification_status": "provisional",
                "discovery_status": "pending",
                "attempt_count": 0,
            }
        )

    return batch


def main():
    print("=" * 65)
    print("SENSOR DISCOVERY BATCH PREPARATION")
    print("=" * 65)

    source_file, locations = load_latest_registry()

    eligible, excluded = filter_eligible_locations(locations)

    if len(eligible) + len(excluded) != len(locations):
        raise ValueError("Location reconciliation failed.")

    if not eligible:
        raise ValueError("No eligible locations found.")

    batch = create_batch(eligible)

    city_counts = Counter(location["city_id"] for location in eligible)

    exclusion_counts = Counter(location["reason"] for location in excluded)

    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_location_registry": str(source_file),
        "total_registered_locations": len(locations),
        "eligible_locations": len(eligible),
        "excluded_locations": len(excluded),
        "eligible_city_counts": dict(city_counts),
        "exclusion_counts": dict(exclusion_counts),
        "requested_batch_size": BATCH_SIZE,
        "actual_batch_size": len(batch),
        "locations": batch,
        "excluded": excluded,
    }

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_path = OUTPUT_DIR / f"{run_id}.json"

    with output_path.open("x", encoding="utf-8") as file:
        json.dump(
            output,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print(f"\nSource: {source_file}")
    print(f"Registered locations: {len(locations)}")
    print(f"Eligible locations: {len(eligible)}")
    print(f"Excluded locations: {len(excluded)}")

    print("\n" + "=" * 65)
    print("ELIGIBLE LOCATIONS BY CITY")
    print("=" * 65)

    for city_id, count in sorted(city_counts.items()):
        print(f"{city_id:<15} {count:>5}")

    print("\n" + "=" * 65)
    print("EXCLUSION SUMMARY")
    print("=" * 65)

    if not exclusion_counts:
        print("No locations excluded.")

    for reason, count in sorted(exclusion_counts.items()):
        print(f"{reason:<40} {count}")

    print("\n" + "=" * 65)
    print("SELECTED DISCOVERY BATCH")
    print("=" * 65)

    for location in batch:
        print(
            f"{location['city_id']:<15}"
            f"{location['location_id']:<12}"
            f"{location['location_name']}"
        )

    print("\n" + "=" * 65)
    print("BATCH SUMMARY")
    print("=" * 65)

    print(f"Requested batch size: {BATCH_SIZE}")
    print(f"Actual batch size: {len(batch)}")
    print(f"API requests made: 0")
    print(f"Output file: {output_path}")

    print("\nSENSOR DISCOVERY BATCH CREATED")


if __name__ == "__main__":
    main()
