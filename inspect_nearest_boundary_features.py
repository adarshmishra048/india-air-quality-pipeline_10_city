import json
from pathlib import Path

from shapely.geometry import Point, shape
from shapely.ops import nearest_points

FILES = {
    "kolkata": Path("data/reference/city_boundaries/kolkata/kolkata.geojson"),
    "ahmedabad": Path("data/reference/city_boundaries/ahmedabad/Wards.geojson"),
}

TARGETS = [
    {
        "name": "Fort William",
        "city_id": "kolkata",
        "latitude": 22.55664,
        "longitude": 88.342674,
    },
    {
        "name": "SVPI Airport Hansol",
        "city_id": "ahmedabad",
        "latitude": 23.076793,
        "longitude": 72.627874,
    },
    {
        "name": "SAC ISRO Bopal",
        "city_id": "ahmedabad",
        "latitude": 23.041137,
        "longitude": 72.456691,
    },
]


def load_features(path):
    with path.open(encoding="utf-8") as file:
        data = json.load(file)

    return [
        {
            "index": index,
            "geometry": shape(feature["geometry"]),
            "properties": feature.get("properties", {}),
        }
        for index, feature in enumerate(data["features"])
        if feature.get("geometry")
    ]


def inspect_target(target, features):
    point = Point(
        target["longitude"],
        target["latitude"],
    )

    distances = []

    for feature in features:
        geometry = feature["geometry"]
        distance_degrees = geometry.distance(point)

        # Approximate local conversion from degrees to metres.
        latitude_scale = 111_320
        longitude_scale = 111_320 * abs(
            __import__("math").cos(__import__("math").radians(target["latitude"]))
        )

        distance_meters = (
            (distance_degrees * latitude_scale)
            if distance_degrees == 0
            else distance_degrees * ((latitude_scale + longitude_scale) / 2)
        )

        nearest_point, _ = nearest_points(point, geometry)

        distances.append(
            {
                "index": feature["index"],
                "distance_meters": distance_meters,
                "nearest_point": (
                    nearest_point.x,
                    nearest_point.y,
                ),
                "properties": feature["properties"],
            }
        )

    distances.sort(key=lambda item: item["distance_meters"])

    print("\n" + "=" * 65)
    print("LOCATION:", target["name"])
    print("CITY:", target["city_id"])
    print("=" * 65)

    for item in distances[:3]:
        print("\nFeature index:", item["index"])
        print(
            "Approximate distance (metres):",
            round(item["distance_meters"], 2),
        )
        print("Nearest boundary coordinate:", item["nearest_point"])
        print("Properties:", item["properties"])


def main():
    city_features = {}

    for city_id, path in FILES.items():
        city_features[city_id] = load_features(path)

    for target in TARGETS:
        inspect_target(
            target,
            city_features[target["city_id"]],
        )


if __name__ == "__main__":
    main()
