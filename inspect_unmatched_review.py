import json
from pathlib import Path
from collections import Counter

REVIEW_DIR = Path("data/discovery/unmatched_location_reviews")


def main():
    files = sorted(
        REVIEW_DIR.glob("*.json"),
        key=lambda path: path.stat().st_mtime,
    )

    if not files:
        raise FileNotFoundError("No unmatched review file found.")

    with files[-1].open("r", encoding="utf-8") as file:
        report = json.load(file)

    records = report["review_records"]

    print("=" * 65)
    print("UNMATCHED REVIEW DATA QUALITY CHECK")
    print("=" * 65)

    print(f"Total records: {len(records)}")

    ids = [record["location_id"] for record in records]
    print(f"Unique location IDs: {len(set(ids))}")
    print(f"Duplicate location IDs: {len(ids) - len(set(ids))}")

    missing_ids = sum(record["location_id"] is None for record in records)

    missing_coordinates = sum(
        record["latitude"] is None or record["longitude"] is None for record in records
    )

    pending_count = sum(
        record["classification_status"] == "pending" for record in records
    )

    counts = Counter(record["review_category"] for record in records)

    print(f"Missing location IDs: {missing_ids}")
    print(f"Missing coordinates: {missing_coordinates}")
    print(f"Pending classifications: {pending_count}")

    print("\nReview categories:")
    for category, count in sorted(counts.items()):
        print(f"{category}: {count}")

    print("\nSample records:")

    for record in records[:10]:
        print(
            {
                "location_id": record["location_id"],
                "location_name": record["location_name"],
                "category": record["review_category"],
                "discovery_cities": record["discovery_city_ids"],
                "status": record["classification_status"],
            }
        )

    print("\n" + "=" * 65)

    if (
        len(records) == 63
        and len(set(ids)) == len(ids)
        and missing_ids == 0
        and pending_count == 63
    ):
        print("BASIC REVIEW VALIDATION: PASSED")
    else:
        print("BASIC REVIEW VALIDATION: NEEDS INVESTIGATION")


if __name__ == "__main__":
    main()
