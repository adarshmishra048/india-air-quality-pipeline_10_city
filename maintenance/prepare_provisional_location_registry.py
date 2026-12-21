import json
import math
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter

SPATIAL_MATCH_DIR = Path("data/discovery/location_spatial_matches")

BOUNDARY_QUALITY_PATH = Path(
    "data/reference/city_boundaries/" "boundary_quality_registry.json"
)

CITIES_PATH = Path("config/cities.json")

OUTPUT_DIR = Path("data/discovery/provisional_location_registries")


def load_json(path):
    with path.open("r", encoding="utf-8") as file:
        return json.load(file)


def load_latest_spatial_report():
    files = sorted(SPATIAL_MATCH_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No spatial match reports found.")

    source_file = files[-1]
    data = load_json(source_file)

    candidates = data.get("candidates")

    if not isinstance(candidates, list):
        raise ValueError("Invalid candidates field.")

    if data.get("total_candidates") != len(candidates):
        raise ValueError("Candidate count mismatch.")

    return source_file, data


def load_boundary_quality():
    data = load_json(BOUNDARY_QUALITY_PATH)

    boundaries = data.get("boundaries")

    if not isinstance(boundaries, list):
        raise ValueError("Invalid boundaries field.")

    registry = {}

    for boundary in boundaries:
        city_id = boundary["city_id"]

        if city_id in registry:
            raise ValueError(f"Duplicate boundary city: {city_id}")

        registry[city_id] = boundary

    return registry


def load_city_ids():
    cities = load_json(CITIES_PATH)

    if not isinstance(cities, list):
        raise ValueError("Invalid city registry.")

    city_ids = [city["city_id"] for city in cities]

    if len(city_ids) != len(set(city_ids)):
        raise ValueError("Duplicate city IDs.")

    return set(city_ids)


def validate_coordinates(latitude, longitude):
    for value in (latitude, longitude):
        if isinstance(value, bool):
            return False

        if not isinstance(value, (int, float)):
            return False

        if not math.isfinite(value):
            return False

    return -90 <= latitude <= 90 and -180 <= longitude <= 180


def build_registry(
    spatial_report,
    boundary_registry,
    city_ids,
    source_file,
):
    locations = []
    excluded = []
    seen_location_ids = set()

    for candidate in spatial_report["candidates"]:
        location_id = candidate["location_id"]

        if (
            isinstance(location_id, bool)
            or not isinstance(location_id, int)
            or location_id <= 0
        ):
            raise ValueError(f"Invalid location ID: {location_id}")

        if location_id in seen_location_ids:
            raise ValueError(f"Duplicate location ID: {location_id}")

        seen_location_ids.add(location_id)

        spatial_review = candidate.get("spatial_review")

        if not isinstance(spatial_review, dict):
            raise ValueError(f"Invalid spatial review: {location_id}")

        spatial_status = spatial_review.get("status")

        if spatial_status != "unique_spatial_match":
            excluded.append(
                {
                    "location_id": location_id,
                    "location_name": candidate.get("location_name"),
                    "reason": spatial_status,
                }
            )
            continue

        matched_city_ids = spatial_review.get("matched_city_ids")

        city_id = spatial_review.get("suggested_city_id")

        if matched_city_ids != [city_id]:
            raise ValueError(f"Inconsistent spatial match: {location_id}")

        if city_id not in city_ids:
            raise ValueError(f"Unknown city ID: {city_id}")

        boundary = boundary_registry.get(city_id)

        if boundary is None:
            raise ValueError(f"Missing boundary quality: {city_id}")

        if boundary.get("allowed_for_development") is not True:
            excluded.append(
                {
                    "location_id": location_id,
                    "reason": "boundary_not_development_approved",
                }
            )
            continue

        latitude = candidate.get("latitude")
        longitude = candidate.get("longitude")

        if not validate_coordinates(latitude, longitude):
            raise ValueError(f"Invalid coordinates: {location_id}")

        if latitude != spatial_review.get(
            "latitude"
        ) or longitude != spatial_review.get("longitude"):
            raise ValueError(f"Coordinate mismatch: {location_id}")

        location = {
            "location_id": location_id,
            "location_name": candidate["location_name"],
            "city_id": city_id,
            "region_id": None,
            "latitude": latitude,
            "longitude": longitude,
            "locality": candidate.get("locality"),
            "timezone": candidate.get("timezone"),
            "provider": candidate.get("provider"),
            "owner": candidate.get("owner"),
            "is_monitor": candidate.get("is_monitor"),
            "is_mobile": candidate.get("is_mobile"),
            "discovered_near_city_ids": candidate.get("discovered_near_city_ids", []),
            "classification_status": "provisional",
            "classification_method": "spatial_match",
            "spatial_match_status": spatial_status,
            "spatial_predicate": spatial_review.get("spatial_predicate"),
            "boundary_quality_status": boundary["quality_status"],
            "boundary_file": boundary["boundary_file"],
            "boundary_source_url": boundary["source_url"],
            "pipeline_status": "enabled_for_testing",
            "development_enabled": True,
            "production_enabled": False,
            "source_spatial_report": str(source_file),
            "source_boundary_quality_registry": str(BOUNDARY_QUALITY_PATH),
        }

        locations.append(location)

    locations.sort(
        key=lambda item: (
            item["city_id"],
            item["location_id"],
        )
    )

    return locations, excluded


def main():
    print("=" * 65)
    print("PROVISIONAL LOCATION REGISTRY PREPARATION")
    print("=" * 65)

    source_file, spatial_report = load_latest_spatial_report()

    boundary_registry = load_boundary_quality()
    city_ids = load_city_ids()

    if set(boundary_registry) != city_ids:
        raise ValueError("City and boundary registries do not match.")

    locations, excluded = build_registry(
        spatial_report,
        boundary_registry,
        city_ids,
        source_file,
    )

    total_candidates = spatial_report["total_candidates"]

    if len(locations) + len(excluded) != total_candidates:
        raise ValueError("Candidate reconciliation failed.")

    city_counts = Counter(location["city_id"] for location in locations)

    exclusion_counts = Counter(record["reason"] for record in excluded)

    development_count = sum(location["development_enabled"] for location in locations)

    production_count = sum(location["production_enabled"] for location in locations)

    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_spatial_report": str(source_file),
        "source_boundary_quality_registry": str(BOUNDARY_QUALITY_PATH),
        "total_candidates": total_candidates,
        "registered_locations": len(locations),
        "excluded_candidates": len(excluded),
        "development_enabled": development_count,
        "production_enabled": production_count,
        "city_counts": dict(city_counts),
        "exclusion_counts": dict(exclusion_counts),
        "locations": locations,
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
    print(f"Total candidates: {total_candidates}")

    print("\n" + "=" * 65)
    print("CITY-WISE LOCATION REGISTRY")
    print("=" * 65)

    for city_id in sorted(city_ids):
        print(f"{city_id:<15}" f"{city_counts.get(city_id, 0):>5} locations")

    print("\n" + "=" * 65)
    print("EXCLUSION SUMMARY")
    print("=" * 65)

    for reason, count in sorted(exclusion_counts.items()):
        print(f"{reason:<35} {count}")

    print("\n" + "=" * 65)
    print("REGISTRY SUMMARY")
    print("=" * 65)

    print(f"Registered locations: {len(locations)}")
    print(f"Excluded candidates: {len(excluded)}")
    print(f"Cities represented: {len(city_counts)}")
    print(f"Development enabled: {development_count}")
    print(f"Production enabled: {production_count}")
    print(f"Output file: {output_path}")

    print("\nPROVISIONAL LOCATION REGISTRY CREATED")


if __name__ == "__main__":
    main()
