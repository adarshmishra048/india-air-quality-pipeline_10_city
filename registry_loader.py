import json

from pathlib import Path
from collections import Counter

CONFIG_DIR = Path("config")

PILOT_SCOPE = "development_pilot"

PILOT_PARAMETER = "pm25"

PILOT_UNIT = "µg/m³"


def read_json(file_path):
    """Read a JSON file."""

    file_path = Path(file_path)

    if not file_path.is_file():
        raise FileNotFoundError(f"Registry file not found: {file_path}")

    try:

        with file_path.open(
            "r",
            encoding="utf-8",
        ) as file:

            return json.load(file)

    except json.JSONDecodeError as error:

        raise ValueError(f"Invalid JSON in {file_path}: {error}") from error


def load_json(filename, registry_dir=CONFIG_DIR):
    """Load a JSON registry array."""

    file_path = Path(registry_dir) / filename

    data = read_json(file_path)

    if not isinstance(data, list):
        raise ValueError(f"{filename} must contain a JSON array.")

    return data


def check_required_fields(
    record,
    required_fields,
    filename,
):
    """Validate required registry fields."""

    if not isinstance(record, dict):
        raise ValueError(f"Every record in {filename} " f"must be a JSON object.")

    missing_fields = [field for field in required_fields if field not in record]

    if missing_fields:
        raise ValueError(f"{filename}: missing fields {missing_fields}")


def check_unique_ids(records, id_field, filename):
    """Validate registry IDs and detect duplicates."""

    ids = []

    for record in records:

        value = record[id_field]

        if id_field == "city_id":

            if not isinstance(value, str) or not value.strip():
                raise ValueError(f"Invalid city ID in {filename}.")

        else:

            if type(value) is not int or value <= 0:
                raise ValueError(f"Invalid {id_field} in {filename}: " f"{value}")

        ids.append(value)

    if len(ids) != len(set(ids)):
        raise ValueError(f"Duplicate {id_field} found in {filename}.")


def validate_pilot_manifest(
    registry_dir,
    registries,
):
    """Validate a completed development pilot registry."""

    manifest_path = Path(registry_dir) / "manifest.json"

    manifest = read_json(manifest_path)

    if not isinstance(manifest, dict):
        raise ValueError("Invalid pilot manifest.")

    if manifest.get("activation_scope") != PILOT_SCOPE:
        raise ValueError("Registry is not a development pilot.")

    if manifest.get("run_id") != Path(registry_dir).name:
        raise ValueError("Pilot manifest run ID mismatch.")

    if manifest.get("target_parameter") != PILOT_PARAMETER:
        raise ValueError("Unexpected pilot parameter.")

    if manifest.get("standard_unit") != PILOT_UNIT:
        raise ValueError("Unexpected pilot standard unit.")

    if manifest.get("sensors_per_city") != 1:
        raise ValueError("Pilot requires one sensor per city.")

    if manifest.get("production_enabled_sensors") != 0:
        raise ValueError("Production activation detected.")

    cities = registries["cities"]
    locations = registries["locations"]
    sensors = registries["sensors"]

    if not cities or not locations or not sensors:
        raise ValueError("Pilot registries must not be empty.")

    expected_counts = {
        "selected_cities": len(cities),
        "selected_locations": len(locations),
        "selected_sensors": len(sensors),
        "pipeline_enabled_sensors": len(sensors),
    }

    for field, expected in expected_counts.items():

        if manifest.get(field) != expected:
            raise ValueError(f"Pilot manifest count mismatch: {field}")

    sensor_ids = {sensor["sensor_id"] for sensor in sensors}

    manifest_ids = manifest.get("selected_sensor_ids")

    if not isinstance(manifest_ids, list):
        raise ValueError("Invalid manifest sensor IDs.")

    if len(manifest_ids) != len(sensor_ids) or set(manifest_ids) != sensor_ids:

        raise ValueError("Pilot manifest sensor ID mismatch.")

    location_lookup = {location["location_id"]: location for location in locations}

    city_ids = {city["city_id"] for city in cities}

    city_sensor_counts = Counter()

    for location in locations:

        if location.get("classification_status") != "provisional":
            raise ValueError("Unexpected location classification.")

        if location.get("development_enabled") is not True:
            raise ValueError("Pilot location is development-disabled.")

        if location.get("production_enabled") is not False:
            raise ValueError("Production location detected.")

        if location.get("pipeline_status") != "enabled_for_testing":
            raise ValueError("Invalid pilot location status.")

        if location.get("is_monitor") is not True:
            raise ValueError(
                "Pilot location is not a confirmed monitor " "in the stored metadata."
            )

        if location.get("is_mobile") is not False:
            raise ValueError("Mobile or unknown pilot location.")

    for sensor in sensors:

        sensor_id = sensor["sensor_id"]

        location = location_lookup[sensor["location_id"]]

        if sensor.get("city_id") != location["city_id"]:
            raise ValueError(f"Pilot sensor city mismatch: {sensor_id}")

        if sensor.get("activation_scope") != PILOT_SCOPE:
            raise ValueError(f"Invalid activation scope: {sensor_id}")

        if sensor["pipeline_enabled"] is not True:
            raise ValueError(f"Pilot sensor disabled: {sensor_id}")

        if sensor.get("production_enabled") is not False:
            raise ValueError(f"Production sensor detected: {sensor_id}")

        if sensor.get("development_ingestion_eligible") is not True:
            raise ValueError(f"Ineligible pilot sensor: {sensor_id}")

        if sensor["parameter"] != PILOT_PARAMETER:
            raise ValueError(f"Invalid pilot parameter: {sensor_id}")

        if sensor["unit"] != PILOT_UNIT:
            raise ValueError(f"Invalid pilot unit: {sensor_id}")

        if sensor.get("standard_unit") != PILOT_UNIT:
            raise ValueError(f"Invalid standard unit: {sensor_id}")

        if sensor.get("conversion_factor") != 1.0:
            raise ValueError(f"Invalid conversion factor: {sensor_id}")

        if sensor["sensor_status"] != "recent":
            raise ValueError(f"Invalid stored freshness status: {sensor_id}")

        city_sensor_counts[location["city_id"]] += 1

    if set(city_sensor_counts) != city_ids:
        raise ValueError("Pilot city coverage mismatch.")

    for city_id in city_ids:

        if city_sensor_counts[city_id] != 1:
            raise ValueError(f"Expected one pilot sensor for {city_id}.")

    referenced_locations = {sensor["location_id"] for sensor in sensors}

    if referenced_locations != set(location_lookup):
        raise ValueError("Pilot location coverage mismatch.")

    return manifest


def load_registries(registry_dir=CONFIG_DIR):
    """Load and validate all three registries."""

    registry_dir = Path(registry_dir)

    cities = load_json(
        "cities.json",
        registry_dir,
    )

    locations = load_json(
        "locations.json",
        registry_dir,
    )

    sensors = load_json(
        "sensors.json",
        registry_dir,
    )

    for city in cities:

        check_required_fields(
            city,
            [
                "city_id",
                "city_name",
                "country_code",
            ],
            "cities.json",
        )

    for location in locations:

        check_required_fields(
            location,
            [
                "location_id",
                "location_name",
                "city_id",
                "provider",
                "classification_status",
                "pipeline_status",
            ],
            "locations.json",
        )

    for sensor in sensors:

        check_required_fields(
            sensor,
            [
                "sensor_id",
                "location_id",
                "parameter",
                "unit",
                "sensor_status",
                "pipeline_enabled",
            ],
            "sensors.json",
        )

    check_unique_ids(
        cities,
        "city_id",
        "cities.json",
    )

    check_unique_ids(
        locations,
        "location_id",
        "locations.json",
    )

    check_unique_ids(
        sensors,
        "sensor_id",
        "sensors.json",
    )

    city_ids = {city["city_id"] for city in cities}

    location_ids = {location["location_id"] for location in locations}

    for location in locations:

        if location["city_id"] not in city_ids:
            raise ValueError(
                f"Location {location['location_id']} "
                f"references unknown city "
                f"{location['city_id']}."
            )

    for sensor in sensors:

        sensor_id = sensor["sensor_id"]

        if sensor["location_id"] not in location_ids:
            raise ValueError(f"Sensor {sensor_id} references " f"unknown location.")

        if not isinstance(
            sensor["pipeline_enabled"],
            bool,
        ):

            raise ValueError(
                f"Sensor {sensor_id}: " f"pipeline_enabled must be boolean."
            )

        if not isinstance(sensor["parameter"], str) or not sensor["parameter"].strip():

            raise ValueError(f"Sensor {sensor_id}: invalid parameter.")

        if not isinstance(sensor["unit"], str) or not sensor["unit"].strip():

            raise ValueError(f"Sensor {sensor_id}: invalid unit.")

    registries = {
        "cities": cities,
        "locations": locations,
        "sensors": sensors,
    }

    is_default_registry = registry_dir.resolve() == CONFIG_DIR.resolve()

    manifest_path = registry_dir / "manifest.json"

    if not is_default_registry or manifest_path.exists():

        manifest = validate_pilot_manifest(
            registry_dir,
            registries,
        )

        registries["manifest"] = manifest

        registries["registry_type"] = PILOT_SCOPE

    else:

        registries["manifest"] = None

        registries["registry_type"] = "original_config"

    registries["registry_dir"] = str(registry_dir)

    return registries


def get_enabled_sensors_by_city(
    registries,
    city_id,
    parameter=None,
):
    """Return enabled sensors belonging to a city."""

    city_ids = {city["city_id"] for city in registries["cities"]}

    if city_id not in city_ids:
        raise ValueError(f"Unknown city: {city_id}")

    city_locations = {
        location["location_id"]
        for location in registries["locations"]
        if location["city_id"] == city_id
    }

    return [
        sensor
        for sensor in registries["sensors"]
        if (
            sensor["location_id"] in city_locations
            and sensor["pipeline_enabled"] is True
            and (parameter is None or sensor["parameter"] == parameter)
        )
    ]


if __name__ == "__main__":

    registries = load_registries()

    print("=" * 55)
    print("REGISTRY VALIDATION RESULTS")
    print("=" * 55)

    print(f"Registry directory: " f"{registries['registry_dir']}")

    print(f"Registry type: " f"{registries['registry_type']}")

    print(f"Cities loaded: {len(registries['cities'])}")
    print(f"Locations loaded: {len(registries['locations'])}")
    print(f"Sensors loaded: {len(registries['sensors'])}")

    print("\nENABLED PM2.5 SENSORS IN DELHI")

    sensors = get_enabled_sensors_by_city(
        registries,
        city_id="delhi",
        parameter="pm25",
    )

    for sensor in sensors:
        print(sensor)

    print("\nREGISTRY VALIDATION: PASSED")
