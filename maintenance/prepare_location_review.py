import json
from pathlib import Path
from datetime import datetime, timezone

CANDIDATE_DIR = Path("data/discovery/location_candidates")
REVIEW_DIR = Path("data/discovery/location_reviews")

CITIES_FILE = Path("config/cities.json")


def load_json(file_path):
    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def find_latest_candidate_report():
    reports = sorted(CANDIDATE_DIR.glob("*.json"))

    if not reports:
        raise FileNotFoundError("No location candidate reports found.")

    return reports[-1]


def prepare_review_records(candidates):
    review_records = []

    for candidate in candidates:
        location = candidate.get("location", {})

        coordinates = location.get("coordinates") or {}

        review_record = {
            "location_id": location.get("id"),
            "location_name": location.get("name"),
            "locality": location.get("locality"),
            "latitude": coordinates.get("latitude"),
            "longitude": coordinates.get("longitude"),
            "provider": (location.get("provider") or {}).get("name"),
            "owner": (location.get("owner") or {}).get("name"),
            "is_monitor": location.get("isMonitor"),
            "is_mobile": location.get("isMobile"),
            "timezone": location.get("timezone"),
            "discovered_near_city_ids": candidate.get("discovered_near_city_ids", []),
            "classification_status": "pending",
            "assigned_city_id": None,
            "classification_reason": None,
            "classification_evidence": None,
            "reviewed_at": None,
        }

        review_records.append(review_record)

    return review_records


def save_review_file(records, source_report):
    REVIEW_DIR.mkdir(parents=True, exist_ok=True)

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    review_data = {
        "review_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_report": str(source_report),
        "total_candidates": len(records),
        "classification_summary": {
            "pending": len(records),
            "verified": 0,
            "outside_city": 0,
            "needs_review": 0,
        },
        "candidates": records,
    }

    output_file = REVIEW_DIR / f"{run_id}.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(review_data, file, indent=4, ensure_ascii=False)

    return output_file


def main():
    print("=" * 65)
    print("LOCATION CANDIDATE REVIEW GENERATOR")
    print("=" * 65)

    source_report = find_latest_candidate_report()

    print(f"\nSource report: {source_report}")

    report = load_json(source_report)

    candidates = report.get("candidates")

    if not isinstance(candidates, list):
        raise ValueError("Invalid candidate report: candidates must be a list.")

    records = prepare_review_records(candidates)

    output_file = save_review_file(records, source_report)

    print("\nREVIEW GENERATION SUMMARY")
    print("-" * 65)

    print(f"Total candidates: {len(records)}")
    print(f"Pending review: {len(records)}")
    print("Verified: 0")
    print("Outside city: 0")
    print("Needs review: 0")

    print(f"\nReview file saved: {output_file}")

    print("\nLOCATION REVIEW FILE CREATED SUCCESSFULLY")


if __name__ == "__main__":
    main()
