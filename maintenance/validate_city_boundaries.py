import json
from pathlib import Path

from shapely.geometry import shape
from shapely.ops import unary_union
from shapely.validation import explain_validity

BOUNDARY_DIR = Path("data/reference/city_boundaries")

SUPPORTED_TYPES = {"Polygon", "MultiPolygon"}

INDIA_BOUNDS = {
    "min_longitude": 68,
    "max_longitude": 98,
    "min_latitude": 6,
    "max_latitude": 38,
}


def load_geojson(file_path):
    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def extract_geometries(data):
    geojson_type = data.get("type")

    if geojson_type == "FeatureCollection":
        features = data.get("features", [])

    elif geojson_type == "Feature":
        features = [data]

    else:
        raise ValueError(f"Unsupported GeoJSON type: {geojson_type}")

    geometries = []

    for index, feature in enumerate(features):
        geometry_data = feature.get("geometry")

        if not geometry_data:
            raise ValueError(f"Feature {index} has no geometry.")

        geometries.append(shape(geometry_data))

    return geometries


def validate_city_boundary(city_id, file_path):
    print(f"\nValidating: {city_id}")

    data = load_geojson(file_path)
    geometries = extract_geometries(data)

    invalid_features = []
    empty_features = []
    unsupported_features = []

    for index, geometry in enumerate(geometries):

        if geometry.is_empty:
            empty_features.append(index)
            continue

        if geometry.geom_type not in SUPPORTED_TYPES:
            unsupported_features.append(
                {"feature_index": index, "geometry_type": geometry.geom_type}
            )

        if not geometry.is_valid:
            invalid_features.append(
                {"feature_index": index, "reason": explain_validity(geometry)}
            )

    non_empty = [geometry for geometry in geometries if not geometry.is_empty]

    bounds = None
    combined_geometry = None
    union_error = None

    if non_empty:
        combined_bounds = unary_union(non_empty).bounds

        min_lon, min_lat, max_lon, max_lat = combined_bounds

        bounds = {
            "min_longitude": min_lon,
            "min_latitude": min_lat,
            "max_longitude": max_lon,
            "max_latitude": max_lat,
        }

        india_bounds_valid = (
            INDIA_BOUNDS["min_longitude"] <= min_lon <= INDIA_BOUNDS["max_longitude"]
            and INDIA_BOUNDS["min_longitude"]
            <= max_lon
            <= INDIA_BOUNDS["max_longitude"]
            and INDIA_BOUNDS["min_latitude"] <= min_lat <= INDIA_BOUNDS["max_latitude"]
            and INDIA_BOUNDS["min_latitude"] <= max_lat <= INDIA_BOUNDS["max_latitude"]
        )

        if not invalid_features and not unsupported_features:
            try:
                combined_geometry = unary_union(non_empty)
            except Exception as error:
                union_error = str(error)
    else:
        india_bounds_valid = False

    geometry_valid = (
        len(invalid_features) == 0
        and len(empty_features) == 0
        and len(unsupported_features) == 0
        and combined_geometry is not None
        and combined_geometry.is_valid
        and india_bounds_valid
    )

    result = {
        "city_id": city_id,
        "source_file": str(file_path),
        "total_features": len(geometries),
        "geometry_types": sorted({geometry.geom_type for geometry in geometries}),
        "invalid_features": invalid_features,
        "empty_features": empty_features,
        "unsupported_features": unsupported_features,
        "bounds": bounds,
        "india_coordinate_bounds_check": india_bounds_valid,
        "union_geometry_type": (
            combined_geometry.geom_type if combined_geometry is not None else None
        ),
        "union_is_valid": (
            combined_geometry.is_valid if combined_geometry is not None else False
        ),
        "union_error": union_error,
        "validation_status": ("passed" if geometry_valid else "failed"),
    }

    print(f"Features: {len(geometries)}")
    print(f"Invalid features: {len(invalid_features)}")
    print(f"Empty features: {len(empty_features)}")
    print(f"Unsupported features: {len(unsupported_features)}")
    print(f"Coordinate bounds valid: {india_bounds_valid}")
    print(f"Validation: {result['validation_status'].upper()}")

    return result


def main():
    print("=" * 65)
    print("CITY BOUNDARY GEOMETRY VALIDATION")
    print("=" * 65)

    results = []

    for city_dir in sorted(BOUNDARY_DIR.iterdir()):

        if not city_dir.is_dir():
            continue

        geojson_files = list(city_dir.glob("*.geojson"))

        if len(geojson_files) != 1:
            print(
                f"\nSkipping {city_dir.name}: "
                f"expected one GeoJSON file, found {len(geojson_files)}"
            )
            continue

        try:
            result = validate_city_boundary(city_dir.name, geojson_files[0])

        except Exception as error:
            result = {
                "city_id": city_dir.name,
                "validation_status": "failed",
                "error": str(error),
            }

            print(f"ERROR: {error}")

        results.append(result)

    passed = sum(result["validation_status"] == "passed" for result in results)

    failed = len(results) - passed

    report = {
        "total_cities": len(results),
        "passed": passed,
        "failed": failed,
        "results": results,
    }

    output_file = BOUNDARY_DIR / "validation_report.json"

    output_file.write_text(json.dumps(report, indent=4), encoding="utf-8")

    print("\n" + "=" * 65)
    print("VALIDATION SUMMARY")
    print("=" * 65)

    print(f"Cities checked: {len(results)}")
    print(f"Passed: {passed}")
    print(f"Failed: {failed}")
    print(f"Report: {output_file}")


if __name__ == "__main__":
    main()
