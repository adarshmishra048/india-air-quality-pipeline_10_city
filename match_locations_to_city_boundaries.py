import json
from pathlib import Path
from datetime import datetime, timezone

from shapely.geometry import Point, shape
from shapely.ops import unary_union

BOUNDARY_DIR = Path("data/reference/city_boundaries")
REVIEW_DIR = Path("data/discovery/location_reviews")
OUTPUT_DIR = Path("data/discovery/location_spatial_matches")


def load_latest_review_file():
    files = sorted(
        REVIEW_DIR.glob("*.json"),
        key=lambda path: path.stat().st_mtime,
    )

    if not files:
        raise FileNotFoundError("No location review files found.")

    review_file = files[-1]

    with review_file.open("r", encoding="utf-8") as file:
        data = json.load(file)

    if isinstance(data, list):
        candidates = data
    elif isinstance(data, dict):
        candidates = data.get("candidates")

    if not isinstance(candidates, list):
        raise ValueError("Review file must contain a candidates list.")

    return review_file, candidates


def load_city_boundary(city_id):
    city_dir = BOUNDARY_DIR / city_id
    geojson_files = list(city_dir.glob("*.geojson"))

    if not geojson_files:
        raise FileNotFoundError(f"No GeoJSON boundary file found for {city_id}.")

    geometries = []
    feature_count = 0

    for geojson_file in geojson_files:
        with geojson_file.open("r", encoding="utf-8") as file:
            data = json.load(file)

        if data.get("type") == "FeatureCollection":
            features = data.get("features", [])
        elif data.get("type") == "Feature":
            features = [data]
        else:
            raise ValueError(f"Unsupported GeoJSON structure: {geojson_file}")

        for feature in features:
            geometry_data = feature.get("geometry")

            if not geometry_data:
                continue

            geometry = shape(geometry_data)

            if geometry.is_empty or not geometry.is_valid:
                raise ValueError(f"Invalid geometry in {geojson_file}")

            if geometry.geom_type not in ("Polygon", "MultiPolygon"):
                raise ValueError(
                    f"Unsupported geometry type in {geojson_file}: "
                    f"{geometry.geom_type}"
                )

            geometries.append(geometry)
            feature_count += 1

    if not geometries:
        raise ValueError(f"No usable geometries found for {city_id}.")

    combined_geometry = unary_union(geometries)

    if combined_geometry.is_empty or not combined_geometry.is_valid:
        raise ValueError(f"Combined boundary geometry is invalid for {city_id}.")

    return {
        "geometry": combined_geometry,
        "feature_count": feature_count,
        "files": [str(path) for path in geojson_files],
    }


def load_all_boundaries():
    boundaries = {}

    city_dirs = sorted(path for path in BOUNDARY_DIR.iterdir() if path.is_dir())

    for city_dir in city_dirs:
        city_id = city_dir.name

        print(f"Loading boundary: {city_id}")

        boundaries[city_id] = load_city_boundary(city_id)

    return boundaries


def match_candidate(candidate, boundaries):
    result = dict(candidate)

    latitude = candidate.get("latitude")
    longitude = candidate.get("longitude")

    if latitude is None or longitude is None:
        result["spatial_review"] = {
            "status": "missing_coordinates",
            "matched_city_ids": [],
            "suggested_city_id": None,
        }
        return result

    try:
        latitude = float(latitude)
        longitude = float(longitude)
    except (TypeError, ValueError):
        result["spatial_review"] = {
            "status": "missing_coordinates",
            "matched_city_ids": [],
            "suggested_city_id": None,
            "reason": "coordinates_not_numeric",
        }
        return result

    if not -90 <= latitude <= 90 or not -180 <= longitude <= 180:
        result["spatial_review"] = {
            "status": "missing_coordinates",
            "matched_city_ids": [],
            "suggested_city_id": None,
            "reason": "coordinates_out_of_range",
        }
        return result

    # Shapely uses Point(longitude, latitude).
    point = Point(longitude, latitude)

    matched_city_ids = []

    for city_id, boundary_info in boundaries.items():
        if boundary_info["geometry"].covers(point):
            matched_city_ids.append(city_id)

    if len(matched_city_ids) == 1:
        status = "unique_spatial_match"
        suggested_city_id = matched_city_ids[0]

    elif len(matched_city_ids) > 1:
        status = "multiple_spatial_matches"
        suggested_city_id = None

    else:
        status = "no_spatial_match"
        suggested_city_id = None

    result["spatial_review"] = {
        "status": status,
        "matched_city_ids": matched_city_ids,
        "suggested_city_id": suggested_city_id,
        "latitude": latitude,
        "longitude": longitude,
        "spatial_predicate": "covers",
    }

    # Deliberately preserve the existing administrative review status.
    return result


def main():
    print("=" * 65)
    print("OPENAQ LOCATION POINT-IN-POLYGON MATCHING")
    print("=" * 65)

    review_file, candidates = load_latest_review_file()

    print(f"\nReview source: {review_file}")
    print(f"Candidates loaded: {len(candidates)}")

    boundaries = load_all_boundaries()

    print(f"\nCity boundaries loaded: {len(boundaries)}")

    boundary_metadata = {
        city_id: {
            "feature_count": info["feature_count"],
            "files": info["files"],
        }
        for city_id, info in boundaries.items()
    }

    results = [match_candidate(candidate, boundaries) for candidate in candidates]

    counts = {
        "unique_spatial_match": 0,
        "multiple_spatial_matches": 0,
        "no_spatial_match": 0,
        "missing_coordinates": 0,
    }

    for candidate in results:
        status = candidate["spatial_review"]["status"]
        counts[status] += 1

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    report = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_review_file": str(review_file),
        "boundary_metadata": boundary_metadata,
        "total_candidates": len(results),
        "summary": counts,
        "candidates": results,
    }

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_file = OUTPUT_DIR / f"{run_id}.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(report, file, indent=2, ensure_ascii=False)

    print("\n" + "=" * 65)
    print("SPATIAL MATCHING SUMMARY")
    print("=" * 65)

    print(f"Total candidates: {len(results)}")
    print(f"Unique spatial matches: " f"{counts['unique_spatial_match']}")
    print(f"Multiple spatial matches: " f"{counts['multiple_spatial_matches']}")
    print(f"No spatial matches: " f"{counts['no_spatial_match']}")
    print(f"Missing/invalid coordinates: " f"{counts['missing_coordinates']}")

    print(f"\nReport saved: {output_file}")
    print("\nSPATIAL MATCHING COMPLETED")


if __name__ == "__main__":
    main()
