from duplicate_detection import classify_measurements

measurements = [
    {"sensor_id": 12234778, "timestamp": "10:00", "value": 85},
    {"sensor_id": 12234778, "timestamp": "10:15", "value": 90},
    {"sensor_id": 12234778, "timestamp": "10:15", "value": 90},
    {"sensor_id": 12234778, "timestamp": "10:15", "value": 105},
    {"sensor_id": 12234778, "timestamp": "10:30", "value": 95},
    {"sensor_id": 12234779, "timestamp": "10:15", "value": 90},
    # A separate group containing only exact duplicates.
    {"sensor_id": 12234779, "timestamp": "10:30", "value": 80},
    {"sensor_id": 12234779, "timestamp": "10:30", "value": 80},
]


result = classify_measurements(measurements)


print("\nCLASSIFIED RECORDS")
print("-" * 40)

for record in result["classified_records"]:
    print(record)

print("\nFINAL SUMMARY")
print("-" * 40)

for key, value in result["summary"].items():
    print(f"{key}: {value}")
