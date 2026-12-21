import json
from pathlib import Path

REVIEW_DIR = Path("data/discovery/unmatched_location_reviews")


def load_latest_report():
    files = sorted(
        REVIEW_DIR.glob("*.json"),
        key=lambda path: path.stat().st_mtime,
    )

    if not files:
        raise FileNotFoundError("No review report found.")

    with files[-1].open("r", encoding="utf-8") as file:
        return json.load(file)


def main():
    report = load_latest_report()

    records = report["review_records"]

    boundary_candidates = [
        record
        for record in records
        if record["review_category"] == "boundary_or_location_review"
    ]

    print("=" * 75)
    print("BOUNDARY REVIEW CANDIDATES")
    print("=" * 75)

    print(f"Total unmatched records: {len(records)}")
    print(f"Boundary review candidates: {len(boundary_candidates)}")

    for index, record in enumerate(boundary_candidates, start=1):
        print(f"\n{'-' * 65}")
        print(f"CANDIDATE {index}")

        print(f"Location ID:       {record['location_id']}")
        print(f"Location name:     {record['location_name']}")
        print(f"Locality:          {record['locality']}")
        print(f"Latitude:          {record['latitude']}")
        print(f"Longitude:         {record['longitude']}")
        print(f"Provider:          {record['provider']}")
        print(f"Owner:             {record['owner']}")
        print(f"Discovery cities:  {record['discovery_city_ids']}")
        print(f"Review category:   {record['review_category']}")
        print(f"Review reason:     {record['review_reason']}")
        print(f"Status:            {record['classification_status']}")

    print("\n" + "=" * 75)
    print("BOUNDARY REVIEW INSPECTION COMPLETED")


if __name__ == "__main__":
    main()
