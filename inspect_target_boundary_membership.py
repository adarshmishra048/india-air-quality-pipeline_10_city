import json
from pathlib import Path

from shapely.geometry import Point, shape
from shapely.ops import unary_union

BOUNDARY_FILES = {
    "kolkata": Path("data/reference/city_boundaries/kolkata/kolkata.geojson"),
    "ahmedabad": Path("data/reference/city_boundaries/ahmedabad/Wards.geojson"),
}

TARGETS = [
    {
        "location_id": 6981,
        "name": "Fort William",
        "city_id": "kolkata",
        "latitude": 22.55664,
        "longitude": 88.342674,
    },
    {
        "location_id": 228297,
        "name": "SVPI Airport Hansol",
        "city_id": "ahmedabad",
        "latitude": 23.076793,
        "longitude": 72.627874,
    },
    {
        "location_id": 228303,
        "name": "SAC ISRO Bopal",
        "city_id": "ahmedabad",
        "latitude": 23.041137,
        "longitude": 72.456691,
    },
]


def load_boundary(path):
    with path.open("r", encoding="utf-8") as file:
        data = json.load(file)

    if data.get("type") != "FeatureCollection":
        raise ValueError(f"Invalid GeoJSON: {path}")

    geometries = []

    for feature in data.get("features", []):
        geometry_data = feature.get("geometry")

        if geometry_data is None:
            continue

        geometry = shape(geometry_data)

        if not geometry.is_valid:
            raise ValueError(f"Invalid geometry found in {path}")

        if not geometry.is_empty:
            geometries.append(geometry)

    if not geometries:
        raise ValueError(f"No usable geometries found in {path}")

    return geometries, unary_union(geometries)


def inspect_targets():
    print("=" * 65)
    print("TARGET LOCATION BOUNDARY MEMBERSHIP")
    print("=" * 65)

    boundaries = {}

    for city_id, path in BOUNDARY_FILES.items():
        features, combined_boundary = load_boundary(path)

        boundaries[city_id] = {
            "features": features,
            "combined": combined_boundary,
        }

        print(f"\n{city_id}: {len(features)} valid geometries loaded")

    print("\n" + "=" * 65)

    for target in TARGETS:
        city_id = target["city_id"]

        # GeoJSON coordinates use longitude, latitude.
        point = Point(
            target["longitude"],
            target["latitude"],
        )

        features = boundaries[city_id]["features"]
        combined = boundaries[city_id]["combined"]

        matching_features = [
            index for index, geometry in enumerate(features) if geometry.covers(point)
        ]

        inside_union = combined.covers(point)
        inside_strictly = combined.contains(point)

        print(f"\nLocation ID: {target['location_id']}")
        print(f"Name: {target['name']}")
        print(f"City: {city_id}")
        print(f"Coordinates: " f"{target['latitude']}, {target['longitude']}")
        print(f"Inside boundary union: {inside_union}")
        print(f"Strictly inside boundary: {inside_strictly}")
        print(f"Matching feature indexes: {matching_features}")

        if inside_union and not inside_strictly:
            print("Spatial result: ON BOUNDARY")
        elif inside_union:
            print("Spatial result: INSIDE")
        else:
            print("Spatial result: OUTSIDE")


if __name__ == "__main__":
    inspect_targets()
