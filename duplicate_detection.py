from collections import defaultdict, Counter


def classify_measurements(measurements):
    grouped_measurements = defaultdict(list)

    # Group by sensor ID and timestamp.
    for measurement in measurements:
        key = (
            measurement.get("sensor_id"),
            measurement.get("timestamp"),
        )
        grouped_measurements[key].append(measurement)

    unique_groups = []
    exact_duplicate_groups = []
    conflicting_groups = []
    classified_records = []

    summary = {
        "total_records": len(measurements),
        "total_groups": len(grouped_measurements),
        "unique_groups": 0,
        "exact_duplicate_groups": 0,
        "conflicting_groups": 0,
        "exact_duplicate_records": 0,
        "conflicting_records": 0,
    }

    for key, records in grouped_measurements.items():
        values = [record.get("value") for record in records]
        value_counts = Counter(values)

        distinct_values = len(value_counts)

        group_info = {
            "key": key,
            "values": values,
            "total_records": len(records),
            "distinct_values": distinct_values,
        }

        if len(records) == 1:
            group_status = "unique"
            unique_groups.append(group_info)
            summary["unique_groups"] += 1

        elif distinct_values == 1:
            group_status = "exact_duplicate"
            exact_duplicate_groups.append(group_info)
            summary["exact_duplicate_groups"] += 1

        else:
            group_status = "conflicting"
            conflicting_groups.append(group_info)
            summary["conflicting_groups"] += 1
            summary["conflicting_records"] += len(records)

        # Count extra occurrences beyond the first.
        duplicate_count = sum(count - 1 for count in value_counts.values())
        summary["exact_duplicate_records"] += duplicate_count

        # Annotate individual records.
        seen_values = []

        for record in records:
            value = record.get("value")
            is_extra_duplicate = value in seen_values

            if not is_extra_duplicate:
                seen_values.append(value)

            classified_records.append(
                {
                    **record,
                    "duplicate_group_status": group_status,
                    "is_extra_duplicate": is_extra_duplicate,
                }
            )

    return {
        "summary": summary,
        "unique_groups": unique_groups,
        "exact_duplicate_groups": exact_duplicate_groups,
        "conflicting_groups": conflicting_groups,
        "classified_records": classified_records,
    }
