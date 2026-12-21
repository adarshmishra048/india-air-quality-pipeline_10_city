
import json
from pathlib import Path

gold_dir = Path(
    "data/gold/openaq/daily_summary/sensor_id=12234778"
)

gold_files = sorted(gold_dir.glob("*.json"))

if not gold_files:
    raise FileNotFoundError("No Gold files found.")

latest_file = gold_files[-1]

with latest_file.open("r", encoding="utf-8") as file:
    data = json.load(file)

print("GOLD FILE INSPECTION")
print("-" * 40)

print("Source file:", data["source_file"])
print("Sensor ID:", data["sensor_id"])
print("Total summaries:", data["total_daily_summaries"])

for summary in data["daily_summaries"]:
    print("\nDAILY SUMMARY")
    for key, value in summary.items():
        print(f"{key}: {value}")
