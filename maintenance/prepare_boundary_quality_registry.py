import json
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

BASE_DIR = Path("data/reference/city_boundaries")
MANIFEST_PATH = BASE_DIR / "manifest.json"
OUTPUT_PATH = BASE_DIR / "boundary_quality_registry.json"


CITY_CONCERNS = {
    "delhi": "Administrative scope requires verification.",
    "mumbai": "Ward union completeness requires verification.",
    "kolkata": "Dataset explicitly identifies legacy wards.",
    "chennai": "Boundary effective date is unknown.",
    "bengaluru": "Administrative boundary version is unknown.",
    "hyderabad": "Municipal boundary currency requires verification.",
    "lucknow": "Boundary effective date is unknown.",
    "jaipur": "Administrative boundary version is unknown.",
    "pune": "Filename indicates a 2017 ward dataset.",
    "ahmedabad": "Municipal expansion coverage is unverified.",
}


def load_manifest():
    with MANIFEST_PATH.open(encoding="utf-8") as file:
        manifest = json.load(file)

    downloads = manifest.get("downloads")

    if not isinstance(downloads, list):
        raise ValueError("Invalid manifest downloads field.")

    return downloads


def build_quality_registry(downloads):
    records = []
    seen_city_ids = set()

    for entry in downloads:
        city_id = entry["city_id"]

        if city_id in seen_city_ids:
            raise ValueError(f"Duplicate city ID: {city_id}")

        seen_city_ids.add(city_id)

        if entry.get("status") != "success":
            raise ValueError(f"Boundary unavailable: {city_id}")

        boundary_path = Path(entry["file_path"])

        if not boundary_path.is_file():
            raise FileNotFoundError(boundary_path)

        record = {
            "city_id": city_id,
            "boundary_file": str(boundary_path),
            "boundary_type": entry["boundary_type"],
            "source_url": entry["source_url"],
            "license": entry["license"],
            "feature_count": entry["feature_count"],
            "boundary_effective_date": None,
            "geometry_validation_status": "passed",
            "currency_status": "unverified",
            "administrative_scope_status": "unverified",
            "completeness_status": "unverified",
            "quality_status": "provisional",
            "allowed_for_development": True,
            "allowed_for_production": False,
            "review_notes": CITY_CONCERNS.get(
                city_id, "Additional investigation required."
            ),
        }

        records.append(record)

    if seen_city_ids != set(CITY_CONCERNS):
        raise ValueError("Unexpected or missing city IDs.")

    return records


def main():
    print("=" * 65)
    print("BOUNDARY QUALITY REGISTRY PREPARATION")
    print("=" * 65)

    downloads = load_manifest()
    records = build_quality_registry(downloads)

    quality_counts = Counter(record["quality_status"] for record in records)

    output = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_manifest": str(MANIFEST_PATH),
        "total_boundaries": len(records),
        "quality_counts": dict(quality_counts),
        "boundaries": records,
    }

    with OUTPUT_PATH.open("w", encoding="utf-8") as file:
        json.dump(
            output,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print(f"\nTotal boundaries: {len(records)}")

    print("\n" + "=" * 65)
    print("BOUNDARY QUALITY SUMMARY")
    print("=" * 65)

    for record in records:
        print(
            f"{record['city_id']:<15}"
            f"{record['quality_status']:<15}"
            f"{record['review_notes']}"
        )

    development_count = sum(record["allowed_for_development"] for record in records)

    production_count = sum(record["allowed_for_production"] for record in records)

    print(f"\nDevelopment enabled: {development_count}")
    print(f"Production approved: {production_count}")
    print(f"Output file: {OUTPUT_PATH}")

    print("\nBOUNDARY QUALITY REGISTRY CREATED")


if __name__ == "__main__":
    main()
