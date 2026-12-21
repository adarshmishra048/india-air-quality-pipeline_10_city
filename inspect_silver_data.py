import json
from pathlib import Path

silver_dir = Path("data/silver/openaq/measurements/sensor_id=12234778")

silver_files = sorted(silver_dir.glob("*.json"))

if not silver_files:
    raise FileNotFoundError("No Silver files found.")

latest_file = silver_files[-1]

with latest_file.open("r", encoding="utf-8") as file:
    data = json.load(file)

records = data["records"]

print("SILVER FILE INSPECTION")
print("-" * 40)

print("Source file:", data["source_file"])
print("Sensor ID:", data["sensor_id"])
print("Total records:", data["total_records"])
print("Actual records:", len(records))

print("\nFIRST THREE SILVER RECORDS")
print("-" * 40)

for record in records[:3]:
    print(record)

print("\nQUALITY STATUS COUNTS")
print("-" * 40)

status_counts = {}

for record in records:
    status = record["quality_status"]
    status_counts[status] = status_counts.get(status, 0) + 1

for status, count in status_counts.items():
    print(f"{status}: {count}")
