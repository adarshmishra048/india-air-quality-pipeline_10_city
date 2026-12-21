import json
from pathlib import Path

from shapely.geometry import shape
from shapely.ops import unary_union

FILES = {
    "kolkata": Path("data/reference/city_boundaries/kolkata/kolkata.geojson"),
    "ahmedabad": Path("data/reference/city_boundaries/ahmedabad/Wards.geojson"),
}


TARGETS = {
    "kolkata": [
        ("Fort William", 22.55664, 88.342674),
    ],
    "ahmedabad": [
        ("SVPI Airport Hansol", 23.076793, 72.627874),
        ("SAC ISRO Bopal", 23.041137, 72.456691),
    ],
}


def inspect_city(city_id, path):
    with path.open(encoding="utf-8") as file:
        data = json.load(file)

    geometries = [
        shape(feature["geometry"])
        for feature in data["features"]
        if feature.get("geometry")
    ]

    boundary = unary_union(geometries)

    min_lon, min_lat, max_lon, max_lat = boundary.bounds

    print(f"\nCITY: {city_id.upper()}")
    print("-" * 55)

    print("Feature count:", len(geometries))
    print("Geometry type:", boundary.geom_type)

    print("\nBoundary bounds:")
    print(f"Longitude: {min_lon} to {max_lon}")
    print(f"Latitude:  {min_lat} to {max_lat}")

    print("\nTarget coordinate checks:")

    for name, latitude, longitude in TARGETS[city_id]:
        within_bbox = min_lon <= longitude <= max_lon and min_lat <= latitude <= max_lat

        print(f"\n{name}")
        print("Longitude:", longitude)
        print("Latitude:", latitude)
        print("Inside bounding box:", within_bbox)
        print(
            "Inside geometry:",
            boundary.covers(
                __import__("shapely.geometry", fromlist=["Point"]).Point(
                    longitude, latitude
                )
            ),
        )


def main():
    print("=" * 65)
    print("BOUNDARY GEOMETRY BOUNDS INSPECTION")
    print("=" * 65)

    for city_id, path in FILES.items():
        inspect_city(city_id, path)


if __name__ == "__main__":
    main()
