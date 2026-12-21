import json
from pathlib import Path

manifest_dir = Path("data/metadata/extraction_manifests")

manifest_files = sorted(manifest_dir.glob("*.json"))

if not manifest_files:
    raise FileNotFoundError("No extraction manifests found.")

latest_file = manifest_files[-1]

with latest_file.open("r", encoding="utf-8") as file:
    manifest = json.load(file)


print("=" * 50)
print("EXTRACTION MANIFEST INSPECTION")
print("=" * 50)

print(f"Run ID: {manifest['run_id']}")
print(f"Created at: {manifest['created_at']}")

print("\nRUN SUMMARY")
print(f"Total sensors: {manifest['total_sensors']}")
print(f"Successful: {manifest['successful_sensors']}")
print(f"Failed: {manifest['failed_sensors']}")
print(f"Total measurements: {manifest['total_measurements']}")

print("\nSENSOR DETAILS")

for extraction in manifest["extractions"]:
    print("-" * 40)

    for key, value in extraction.items():
        print(f"{key}: {value}")
