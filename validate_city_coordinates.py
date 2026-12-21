import json
from pathlib import Path

file_path = Path("config/city_coordinates.json")

with file_path.open("r", encoding="utf-8") as file:
    coordinates = json.load(file)

if not isinstance(coordinates, list):
    raise ValueError("Coordinates configuration must be a list.")

city_ids = set()

for city in coordinates:

    required_fields = ["city_id", "latitude", "longitude", "search_radius_meters"]

    for field in required_fields:
        if field not in city:
            raise ValueError(f"Missing field {field} in city configuration.")

    city_id = city["city_id"]

    if city_id in city_ids:
        raise ValueError(f"Duplicate city ID: {city_id}")

    city_ids.add(city_id)

    latitude = city["latitude"]
    longitude = city["longitude"]
    radius = city["search_radius_meters"]

    if (
        isinstance(latitude, bool)
        or not isinstance(latitude, (int, float))
        or not -90 <= latitude <= 90
    ):
        raise ValueError(f"Invalid latitude for {city_id}")

    if (
        isinstance(longitude, bool)
        or not isinstance(longitude, (int, float))
        or not -180 <= longitude <= 180
    ):
        raise ValueError(f"Invalid longitude for {city_id}")

    if (
        isinstance(radius, bool)
        or not isinstance(radius, int)
        or not 1 <= radius <= 25000
    ):
        raise ValueError(f"Invalid search radius for {city_id}")


print("=" * 45)
print("CITY COORDINATES VALIDATION")
print("=" * 45)

print(f"Cities configured: {len(coordinates)}")
print("All coordinates are valid.")
print("All city IDs are unique.")
print("All search radii are within 25 km.")

print("\nVALIDATION PASSED")
