import json
from pathlib import Path
from datetime import datetime, timezone

INPUT_DIR = Path("data/discovery/location_spatial_matches")
OUTPUT_DIR = Path("data/discovery/unmatched_location_reviews")


# These are clues for human review, not automatic administrative decisions.
OUTSIDE_CITY_KEYWORDS = {
    "delhi": [
        "noida",
        "ghaziabad",
        "faridabad",
        "gurugram",
        "gurgaon",
    ],
    "ahmedabad": [
        "gandhinagar",
        "gift city",
    ],
    "kolkata": [
        "howrah",
    ],
    "mumbai": [
        "thane",
        "navi mumbai",
    ],
    "pune": [
        "pimpri",
        "chinchwad",
        "alandi",
    ],
}


def load_latest_report():
    files = sorted(
        INPUT_DIR.glob("*.json"),
        key=lambda path: path.stat().st_mtime,
    )

    if not files:
        raise FileNotFoundError("No spatial matching report found.")

    report_file = files[-1]

    with report_file.open("r", encoding="utf-8") as file:
        report = json.load(file)

    return report_file, report


def classify_for_review(candidate):
    location = candidate.get("location", {})

    # The review report stores location fields at candidate level.
    # Support both the original review structure and spatial report.
    location_name = candidate.get("location_name") or location.get("name") or ""

    discovered_cities = candidate.get("discovered_near_city_ids", [])

    spatial = candidate.get("spatial_review", {})
    suggested_city = discovered_cities[0] if len(discovered_cities) == 1 else None

    search_cities = discovered_cities

    matched_keywords = []

    for city_id in search_cities:
        keywords = OUTSIDE_CITY_KEYWORDS.get(city_id, [])

        for keyword in keywords:
            if keyword in location_name.lower():
                matched_keywords.append(keyword)

    if matched_keywords:
        category = "likely_outside_city"
        reason = (
            "Location name contains a neighbouring-city " "or regional-area indicator."
        )

    elif location_name:
        category = "boundary_or_location_review"
        reason = (
            "Location name does not provide enough evidence "
            "to determine administrative membership."
        )

    else:
        category = "insufficient_information"
        reason = "Location name is unavailable."

    return {
        "review_category": category,
        "review_reason": reason,
        "matched_name_keywords": matched_keywords,
        "discovery_city_ids": search_cities,
        "suggested_discovery_city_id": suggested_city,
        "spatial_status": spatial.get("status"),
    }


def main():
    print("=" * 65)
    print("UNMATCHED LOCATION REVIEW PREPARATION")
    print("=" * 65)

    source_file, report = load_latest_report()

    candidates = report.get("candidates", [])

    unmatched = [
        candidate
        for candidate in candidates
        if candidate.get("spatial_review", {}).get("status") == "no_spatial_match"
    ]

    print(f"\nSource report: {source_file}")
    print(f"Total candidates: {len(candidates)}")
    print(f"Unmatched candidates: {len(unmatched)}")

    review_records = []

    for candidate in unmatched:
        location = candidate.get("location", {})

        review_category = classify_for_review(candidate)

        record = {
            "location_id": candidate.get("location_id", location.get("id")),
            "location_name": candidate.get("location_name", location.get("name")),
            "locality": candidate.get("locality", location.get("locality")),
            "latitude": candidate.get(
                "latitude",
                (location.get("coordinates") or {}).get("latitude"),
            ),
            "longitude": candidate.get(
                "longitude",
                (location.get("coordinates") or {}).get("longitude"),
            ),
            "provider": candidate.get("provider", location.get("provider")),
            "owner": candidate.get("owner", location.get("owner")),
            "classification_status": candidate.get("classification_status", "pending"),
            "assigned_city_id": candidate.get("assigned_city_id"),
            "classification_evidence": None,
            "reviewed_at": None,
            **review_category,
        }

        review_records.append(record)

    counts = {}

    for record in review_records:
        category = record["review_category"]
        counts[category] = counts.get(category, 0) + 1

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_spatial_report": str(source_file),
        "total_unmatched_candidates": len(review_records),
        "review_category_counts": counts,
        "review_records": review_records,
    }

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_file = OUTPUT_DIR / f"{run_id}.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(output, file, indent=2, ensure_ascii=False)

    print("\n" + "=" * 65)
    print("REVIEW CATEGORY SUMMARY")
    print("=" * 65)

    for category, count in sorted(counts.items()):
        print(f"{category:35} {count}")

    print(f"\nReview records created: {len(review_records)}")
    print(f"Output file: {output_file}")
    print("\nUNMATCHED REVIEW PREPARATION COMPLETED")


if __name__ == "__main__":
    main()
