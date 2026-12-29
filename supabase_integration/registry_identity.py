"""Offline identity checks for the ten-city development pilot registry."""

import json

CITIES = frozenset(
    "ahmedabad bengaluru chennai delhi hyderabad jaipur kolkata lucknow mumbai pune".split()
)
UNIT = "µg/m³"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "Duplicate JSON key in registry.")
        result[key] = value
    return result


def reject_constant(value):
    raise ValueError("Non-finite JSON constant in registry.")


def decode_registry(raw):
    return json.loads(
        raw, object_pairs_hook=unique_pairs, parse_constant=reject_constant
    )


def index(rows, key, label):
    require(type(rows) is list and len(rows) == 10, f"Expected ten {label}.")
    result = {}
    for row in rows:
        require(type(row) is dict, f"Invalid {label} row.")
        value = row.get(key)
        if key == "city_id":
            require(type(value) is str and value in CITIES, "Unknown city.")
        else:
            require(type(value) is int and 0 < value < 2**63, f"Invalid {key}.")
        require(value not in result, f"Duplicate {key}.")
        result[value] = row
    return result


def fields(row, expected):
    for key, value in expected.items():
        actual = row.get(key)
        require(
            type(actual) is type(value) and actual == value,
            f"Registry field mismatch: {key}.",
        )


def validate_registry(documents):
    """Return city -> (sensor ID, location ID), rejecting inconsistent pilot data."""
    require(
        set(documents)
        == {"cities.json", "locations.json", "sensors.json", "manifest.json"},
        "Missing or unexpected registry document.",
    )
    cities = index(documents["cities.json"], "city_id", "cities")
    locations = index(documents["locations.json"], "location_id", "locations")
    sensors = index(documents["sensors.json"], "sensor_id", "sensors")
    for city, row in cities.items():
        fields(row, {"country_code": "IN", "city_name": city.capitalize()})
    location_cities = set()
    for row in locations.values():
        city = row.get("city_id")
        require(
            type(city) is str and city in cities and city not in location_cities,
            "Invalid or duplicate location city.",
        )
        location_cities.add(city)
        fields(
            row,
            {
                "development_enabled": True,
                "production_enabled": False,
                "pipeline_status": "enabled_for_testing",
                "is_monitor": True,
                "is_mobile": False,
            },
        )
    result = {}
    for sensor, row in sensors.items():
        city, location = row.get("city_id"), row.get("location_id")
        require(
            type(city) is str and city in cities and city not in result,
            "Invalid or duplicate sensor city.",
        )
        require(
            type(location) is int
            and location in locations
            and locations[location]["city_id"] == city,
            "Sensor location mismatch.",
        )
        fields(
            row,
            {
                "development_ingestion_eligible": True,
                "pipeline_enabled": True,
                "production_enabled": False,
                "activation_scope": "development_pilot",
                "parameter": "pm25",
                "parameter_id": 2,
                "unit": UNIT,
                "standard_unit": UNIT,
            },
        )
        factor = row.get("conversion_factor")
        require(
            type(factor) in (int, float) and factor == 1, "Invalid conversion factor."
        )
        result[city] = (sensor, location)
    manifest = documents["manifest.json"]
    require(type(manifest) is dict, "Invalid registry manifest.")
    fields(
        manifest,
        {
            "activation_scope": "development_pilot",
            "target_parameter": "pm25",
            "standard_unit": UNIT,
            "sensors_per_city": 1,
            "selected_cities": 10,
            "selected_locations": 10,
            "selected_sensors": 10,
            "pipeline_enabled_sensors": 10,
            "production_enabled_sensors": 0,
        },
    )
    ids = manifest.get("selected_sensor_ids")
    require(
        type(ids) is list
        and len(ids) == 10
        and all(type(i) is int for i in ids)
        and set(ids) == set(sensors),
        "Manifest sensor inventory mismatch.",
    )
    require(set(result) == CITIES, "Incomplete city inventory.")
    return result


def validate_identity(inventory, city, sensor, location):
    require(
        type(city) is str
        and type(sensor) is int
        and type(location) is int
        and inventory.get(city) == (sensor, location),
        "Extraction identity does not match registry.",
    )
