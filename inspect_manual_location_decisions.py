import json
from pathlib import Path
from collections import Counter, defaultdict

BASE_DIR = Path("data/discovery/manual_location_decisions")



def load_latest_decision_file():
    files = sorted(BASE_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError(
            f"No decision files found in {BASE_DIR}"
        )

    latest_file = files[-1]

    with latest_file.open("r", encoding="utf-8") as file:
        data = json.load(file)

    if not isinstance(data, dict):
        raise ValueError(
            "Decision file must contain a JSON object."
        )

    records = data.get("decisions")

    if not isinstance(records, list):
        raise ValueError(
            "The 'decisions' field must contain a JSON array."
        )

    if data.get("total_records") != len(records):
        raise ValueError(
            "Metadata total_records does not match decisions length."
        )

    return latest_file, records



def inspect_decisions():
    print("=" * 65)
    print("MANUAL LOCATION DECISION INSPECTION")
    print("=" * 65)

    source_file, records = load_latest_decision_file()

    print(f"\nSource file: {source_file}")
    print(f"Total records: {len(records)}")

    required_fields = {
        "location_id",
        "classification_status",
    }

    missing_fields = []

    for index, record in enumerate(records):
        if not isinstance(record, dict):
            raise ValueError(f"Record at index {index} is not a JSON object.")

        missing = required_fields - record.keys()

        if missing:
            missing_fields.append((index, sorted(missing)))

    if missing_fields:
        raise ValueError(f"Missing required fields: {missing_fields}")

    location_ids = [record["location_id"] for record in records]

    duplicate_ids = [
        location_id for location_id, count in Counter(location_ids).items() if count > 1
    ]

    if duplicate_ids:
        raise ValueError(f"Duplicate location IDs: {duplicate_ids}")

    category_counts = Counter(
        record.get("review_category", "unknown") for record in records
    )

    status_counts = Counter(record["classification_status"] for record in records)

    print("\n" + "=" * 65)
    print("REVIEW CATEGORY SUMMARY")
    print("=" * 65)

    for category, count in sorted(category_counts.items()):
        print(f"{category:<30} {count}")

    print("\n" + "=" * 65)
    print("CLASSIFICATION STATUS SUMMARY")
    print("=" * 65)

    for status, count in sorted(status_counts.items()):
        print(f"{status:<30} {count}")

    coordinate_groups = defaultdict(list)

    for record in records:
        latitude = record.get("latitude")
        longitude = record.get("longitude")

        if latitude is not None and longitude is not None:
            coordinate_groups[(latitude, longitude)].append(record["location_id"])

    shared_groups = {
        coordinates: ids
        for coordinates, ids in coordinate_groups.items()
        if len(ids) > 1
    }

    print("\n" + "=" * 65)
    print("SHARED COORDINATE GROUPS")
    print("=" * 65)

    if not shared_groups:
        print("No shared coordinates found.")

    for (latitude, longitude), ids in shared_groups.items():
        print(
            {
                "latitude": latitude,
                "longitude": longitude,
                "location_ids": ids,
            }
        )

    print("\n" + "=" * 65)
    print("TARGET LOCATION INSPECTION")
    print("=" * 65)

    target_ids = {6981, 228297, 228303}

    for record in records:
        if record["location_id"] in target_ids:
            print(json.dumps(record, indent=4, ensure_ascii=False))

    print("\n" + "=" * 65)
    print("VALIDATION")
    print("=" * 65)

    if len(records) != 18:
        raise ValueError(f"Expected 18 records, found {len(records)}")

    expected_categories = {
        "boundary_investigation": 7,
        "geographic_investigation": 2,
        "likely_outside_city": 9,
    }

    actual_categories = dict(category_counts)

    if actual_categories != expected_categories:
        raise ValueError(
            f"Category mismatch. Expected {expected_categories}, "
            f"got {actual_categories}"
        )

    if status_counts != {"pending": 18}:
        raise ValueError(f"Expected 18 pending records, got {dict(status_counts)}")

    if len(shared_groups) != 1:
        raise ValueError(
            f"Expected 1 shared coordinate group, found {len(shared_groups)}"
        )

    print("All validation checks passed!")


if __name__ == "__main__":
    inspect_decisions()
