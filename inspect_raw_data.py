
import json
from pathlib import Path

from duplicate_detection import classify_measurements


# 1. Load the Bronze raw JSON file.
file_path = Path(
    "data/bronze/openaq/measurements/"
    "sensor_id=12234778/"
    "20261217T114604202705Z.json"
)

with file_path.open("r", encoding="utf-8") as file:
    data = json.load(file)


# 2. Extract measurements.
measurements = []

for record in data["results"]:
    timestamp = (
        record.get("period", {})
        .get("datetimeFrom", {})
        .get("utc")
    )

    parameter_info = record.get("parameter", {})

    measurements.append({
        "sensor_id": 12234778,
        "timestamp": timestamp,
        "value": record.get("value"),
        "parameter": parameter_info.get("name"),
        "unit": parameter_info.get("units"),
    })


# 3. Run duplicate detection.
result = classify_measurements(measurements)

summary = result["summary"]


# 4. Display summary.
print("\nDUPLICATE DETECTION SUMMARY")
print("-" * 40)

for key, value in summary.items():
    print(f"{key}: {value}")


# 5. Display exact duplicate groups.
print("\nEXACT DUPLICATE GROUPS")
print("-" * 40)

for group in result["exact_duplicate_groups"]:
    print(group)


# 6. Display conflicting groups.
print("\nCONFLICTING GROUPS")
print("-" * 40)

for group in result["conflicting_groups"]:
    print(group)


# 7. Display records requiring investigation.
print("\nRECORDS REQUIRING INVESTIGATION")
print("-" * 40)

for record in result["classified_records"]:
    if record["duplicate_group_status"] == "conflicting":
        print(record)
