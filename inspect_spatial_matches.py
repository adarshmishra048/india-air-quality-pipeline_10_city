import json
from pathlib import Path
from collections import Counter, defaultdict

REPORT_DIR = Path("data/discovery/location_spatial_matches")


def load_latest_report():
    files = sorted(
        REPORT_DIR.glob("*.json"),
        key=lambda path: path.stat().st_mtime,
    )

    if not files:
        raise FileNotFoundError("No spatial matching reports found.")

    with files[-1].open("r", encoding="utf-8") as file:
        return json.load(file)


def main():
    report = load_latest_report()
    candidates = report["candidates"]

    matched_counts = Counter()
    unmatched_by_search_city = Counter()
    unmatched_examples = defaultdict(list)

    for candidate in candidates:
        spatial = candidate["spatial_review"]
        status = spatial["status"]

        if status == "unique_spatial_match":
            city_id = spatial["suggested_city_id"]
            matched_counts[city_id] += 1

        elif status == "no_spatial_match":
            nearby_cities = candidate.get("discovered_near_city_ids", [])

            for city_id in nearby_cities:
                unmatched_by_search_city[city_id] += 1
                unmatched_examples[city_id].append(
                    {
                        "location_id": candidate.get("location_id"),
                        "location_name": candidate.get("location_name"),
                        "latitude": candidate.get("latitude"),
                        "longitude": candidate.get("longitude"),
                    }
                )

    print("=" * 65)
    print("CITY-WISE SPATIAL MATCH RESULTS")
    print("=" * 65)

    for city_id in sorted(matched_counts):
        print(f"{city_id:15} {matched_counts[city_id]:5} matches")

    print("\n" + "=" * 65)
    print("UNMATCHED CANDIDATES BY DISCOVERY SEARCH CITY")
    print("=" * 65)

    for city_id in sorted(unmatched_by_search_city):
        print(f"{city_id:15} " f"{unmatched_by_search_city[city_id]:5} unmatched")

    print("\n" + "=" * 65)
    print("UNMATCHED LOCATION EXAMPLES")
    print("=" * 65)

    for city_id in sorted(unmatched_examples):
        print(f"\n{city_id.upper()}")

        for item in unmatched_examples[city_id][:5]:
            print(
                f"  ID: {item['location_id']} | "
                f"Name: {item['location_name']} | "
                f"Coordinates: "
                f"{item['latitude']}, {item['longitude']}"
            )

    print("\nInspection completed.")


if __name__ == "__main__":
    main()
