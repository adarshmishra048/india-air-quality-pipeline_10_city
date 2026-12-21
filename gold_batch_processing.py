"""Generate development-only sensor daily summaries from one explicit Silver batch."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
from uuid import uuid4

OUTPUT_DIR = Path("data/gold/openaq/daily_summary_batches")
STATUSES = ("accepted", "duplicate", "quarantined", "needs_review", "invalid")
DAY_SECONDS = 86400


def require(condition, message):
    if not condition:
        raise ValueError(message)


def timestamp(value):
    require(isinstance(value, str), "Missing timestamp.")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    require(dt.tzinfo is not None, "Timestamp must include timezone.")
    return dt.astimezone(timezone.utc)


def iso(dt):
    return dt.isoformat().replace("+00:00", "Z")


def finite_number(value):
    try:
        return type(value) in (int, float) and math.isfinite(value)
    except OverflowError:
        return False


def valid_count(value):
    return type(value) is int and value >= 0


def reconcile_counts(rows, declared, label):
    require(isinstance(declared, dict), f"{label}: missing quality counts.")
    actual = Counter(r.get("processing_status") for r in rows)
    require(set(actual) <= set(STATUSES), f"{label}: unknown quality status.")
    require(
        set(declared) == set(STATUSES), f"{label}: unexpected quality count fields."
    )
    require(
        all(valid_count(declared[s]) and actual[s] == declared[s] for s in STATUSES),
        f"{label}: quality counts do not reconcile.",
    )
    return {s: actual[s] for s in STATUSES}


def validate_window(summary):
    start = timestamp(summary["datetime_from"])
    end = timestamp(summary["datetime_to"])
    require(
        start.hour == start.minute == start.second == start.microsecond == 0
        and (end - start).total_seconds() == DAY_SECONDS,
        "Expected one complete UTC calendar day.",
    )
    require(
        summary.get("window_seconds") == DAY_SECONDS, "Silver window duration mismatch."
    )
    return start, end


def summarize_sensor(summary, rows, threshold):
    sensor_id = summary["sensor_id"]
    label = f"Sensor {sensor_id}"
    start, end = validate_window(summary)

    require(
        summary.get("parameter") == "pm25" and summary.get("unit") == "µg/m³",
        f"{label}: this pilot supports PM2.5 in µg/m³ only.",
    )
    require(
        summary.get("raw_record_count") == len(rows), f"{label}: raw count mismatch."
    )
    quality = reconcile_counts(rows, summary.get("quality_counts"), label)

    accepted = []
    lineage = set()
    for row in rows:
        for key in ("sensor_id", "location_id", "city_id", "parameter", "unit"):
            require(row.get(key) == summary.get(key), f"{label}: {key} mismatch.")
        require(
            type(row.get("include_in_gold")) is bool
            and row["include_in_gold"] == (row["processing_status"] == "accepted"),
            f"{label}: inconsistent Gold inclusion flag.",
        )
        raw_file = row.get("source_raw_file")
        index = row.get("source_record_index")
        page = row.get("source_page")
        require(
            isinstance(raw_file, str)
            and raw_file
            and valid_count(index)
            and valid_count(page)
            and page >= 1,
            f"{label}: missing Bronze record lineage.",
        )
        key = (raw_file, index)
        require(key not in lineage, f"{label}: repeated Bronze record reference.")
        lineage.add(key)
        if not row["include_in_gold"]:
            continue

        require(
            row.get("validation_status") == "valid"
            and row.get("source_flag_status") == "unflagged"
            and row.get("duplicate_group_status") in ("unique", "exact_duplicate")
            and row.get("source_percent_complete") == 100
            and row.get("source_percent_coverage") == 100,
            f"{label}: accepted record has incompatible quality metadata.",
        )
        value = row.get("value")
        require(
            finite_number(value) and value >= 0, f"{label}: invalid accepted value."
        )
        a, b = timestamp(row["timestamp_start"]), timestamp(row["timestamp_end"])
        interval = (b - a).total_seconds()
        require(
            interval > 0 and interval == row.get("interval_seconds"),
            f"{label}: invalid accepted interval.",
        )
        clipped_start, clipped_end = max(a, start), min(b, end)
        seconds = (clipped_end - clipped_start).total_seconds()
        require(
            seconds > 0
            and seconds == row.get("window_overlap_seconds")
            and timestamp(row["window_overlap_start"]) == clipped_start
            and timestamp(row["window_overlap_end"]) == clipped_end,
            f"{label}: incorrect window overlap.",
        )
        accepted.append((clipped_start, clipped_end, seconds, value))

    accepted.sort(key=lambda row: row[0])
    for previous, current in zip(accepted, accepted[1:]):
        require(previous[1] <= current[0], f"{label}: overlapping accepted periods.")

    observed = sum(r[2] for r in accepted)
    require(0 <= observed <= DAY_SECONDS, f"{label}: invalid covered duration.")
    require(
        summary.get("accepted_record_count") == len(accepted)
        and summary.get("accepted_covered_seconds") == observed
        and summary.get("missing_accepted_seconds") == DAY_SECONDS - observed,
        f"{label}: Silver accepted records/duration mismatch.",
    )
    coverage = 100 * observed / DAY_SECONDS
    require(
        summary.get("coverage_percentage") == round(coverage, 2),
        f"{label}: Silver coverage percentage mismatch.",
    )

    # Normalize weights before multiplying, avoiding unnecessarily large products.
    # Boundary-crossing values are assumed representative of their clipped duration.
    mean = math.fsum(r[3] * (r[2] / observed) for r in accepted) if accepted else None
    if mean is not None:
        require(finite_number(mean), f"{label}: non-finite aggregate.")
    quality_status = (
        "no_accepted_data"
        if not accepted
        else "sufficient_coverage" if coverage >= threshold else "insufficient_coverage"
    )

    return {
        "sensor_id": sensor_id,
        "location_id": summary["location_id"],
        "city_id": summary["city_id"],
        "city_name": summary.get("city_name", summary["city_id"]),
        "date": start.date().isoformat(),
        "date_timezone": "UTC",
        "datetime_from": iso(start),
        "datetime_to": iso(end),
        "parameter": summary["parameter"],
        "unit": summary["unit"],
        "aggregation_level": "sensor_daily",
        "average_method": "duration_weighted_over_accepted_time",
        "average_value": round(mean, 2) if mean is not None else None,
        "minimum_value": min((r[3] for r in accepted), default=None),
        "maximum_value": max((r[3] for r in accepted), default=None),
        "raw_record_count": len(rows),
        "measurement_count": len(accepted),
        "excluded_record_count": len(rows) - len(accepted),
        "quality_counts": quality,
        "nominal_expected_records": summary.get("nominal_expected_records"),
        "interval_seconds_observed": summary.get("interval_seconds_observed"),
        "window_seconds": DAY_SECONDS,
        "covered_seconds": observed,
        "missing_seconds": DAY_SECONDS - observed,
        "coverage_percentage": round(coverage, 2),
        "minimum_coverage_percentage": threshold,
        "quality_status": quality_status,
        "development_aggregation_eligible": quality_status == "sufficient_coverage",
        "production_approved": False,
    }


def build_gold(silver, threshold=75.0):
    require(
        finite_number(threshold) and 0 < threshold <= 100,
        "Coverage threshold must be greater than zero and at most 100.",
    )
    require(isinstance(silver, dict), "Silver batch must be a JSON object.")
    require(
        silver.get("registry_type") == "development_pilot"
        and silver.get("production_approved") is False,
        "Only development-pilot Silver batches are supported.",
    )
    for key in ("run_id", "extraction_run_id", "source_manifest"):
        require(
            isinstance(silver.get(key), str) and silver[key],
            f"Missing Silver lineage: {key}.",
        )
    rows, summaries = silver.get("records"), silver.get("sensor_summaries")
    require(
        isinstance(rows, list)
        and all(isinstance(r, dict) for r in rows)
        and isinstance(summaries, list)
        and bool(summaries)
        and all(isinstance(s, dict) for s in summaries),
        "Invalid Silver batch records or sensor summaries.",
    )
    require(
        silver.get("total_sensors") == len(summaries)
        and len(rows) == silver.get("total_silver_records")
        and len(rows) == silver.get("total_bronze_records"),
        "Silver total count mismatch.",
    )
    quality = reconcile_counts(rows, silver.get("quality_counts"), "Silver batch")
    groups = defaultdict(list)
    for row in rows:
        require(
            type(row.get("sensor_id")) is int and row["sensor_id"] > 0,
            "Invalid row sensor ID.",
        )
        require(
            row.get("registry_type") == "development_pilot"
            and row.get("extraction_run_id") == silver["extraction_run_id"],
            "Silver record lineage or registry type mismatch.",
        )
        groups[row["sensor_id"]].append(row)

    ids = set()
    result = []
    for summary in summaries:
        sensor_id = summary.get("sensor_id")
        require(
            type(sensor_id) is int and sensor_id > 0 and sensor_id not in ids,
            "Invalid or duplicate sensor summary ID.",
        )
        require(
            type(summary.get("location_id")) is int
            and summary["location_id"] > 0
            and isinstance(summary.get("city_id"), str)
            and summary["city_id"],
            "Missing sensor location or city ID.",
        )
        ids.add(sensor_id)
        result.append(summarize_sensor(summary, groups.get(sensor_id, []), threshold))

    require(set(groups) <= ids, "Silver contains records for an unregistered sensor.")
    require(len({r["date"] for r in result}) == 1, "Mixed UTC dates in Silver batch.")
    require(
        sum(r["raw_record_count"] for r in result) == len(rows)
        and sum(r["measurement_count"] for r in result) == quality["accepted"],
        "Silver/Gold measurement reconciliation failed.",
    )
    return sorted(result, key=lambda r: (r["city_id"], r["sensor_id"]))


def run_gold(silver_path, output_dir=OUTPUT_DIR, threshold=75.0):
    silver_path = Path(silver_path)
    source = silver_path.read_bytes()
    silver = json.loads(source)
    summaries = build_gold(silver, threshold)
    statuses = Counter(r["quality_status"] for r in summaries)
    eligible = sum(r["development_aggregation_eligible"] for r in summaries)
    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:12]
    result = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_silver_file": str(silver_path),
        "source_silver_sha256": hashlib.sha256(source).hexdigest(),
        "source_silver_run_id": silver["run_id"],
        "source_extraction_run_id": silver["extraction_run_id"],
        "source_extraction_manifest": silver["source_manifest"],
        "registry_type": "development_pilot",
        "production_approved": False,
        "date": summaries[0]["date"],
        "date_timezone": "UTC",
        "minimum_coverage_percentage": threshold,
        "total_summaries": len(summaries),
        "total_silver_records": len(silver["records"]),
        "total_accepted_measurements": sum(r["measurement_count"] for r in summaries),
        "total_excluded_records": sum(r["excluded_record_count"] for r in summaries),
        "development_eligible_summaries": eligible,
        "quality_status_counts": dict(statuses),
        "daily_summaries": summaries,
    }
    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{run_id}.json"
    temporary = directory / f".{run_id}.tmp"
    try:
        with temporary.open("x", encoding="utf-8") as file:
            json.dump(result, file, indent=2, ensure_ascii=False, allow_nan=False)
            file.flush()
            os.fsync(file.fileno())
        os.link(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)

    print("=" * 94)
    print("MULTI-CITY GOLD - SENSOR DAILY SUMMARIES")
    print("=" * 94)
    print(f"Silver source: {silver_path}")
    print(f"UTC date: {result['date']}")
    print("Parameter: pm25 | Unit: µg/m³")
    print(f"Development coverage threshold: {threshold:g}%")
    print(
        f"{'City':<14} {'Sensor':>10} {'Count':>6} {'Mean':>9} {'Min':>8} {'Max':>8} {'Coverage':>10}  Status"
    )
    for row in summaries:

        def fmt(key):
            return f"{row[key]:.2f}" if row[key] is not None else "N/A"

        print(
            f"{row['city_id']:<14} {row['sensor_id']:>10} {row['measurement_count']:>6} "
            f"{fmt('average_value'):>9} {fmt('minimum_value'):>8} {fmt('maximum_value'):>8} "
            f"{row['coverage_percentage']:>9.2f}%  {row['quality_status']}"
        )
    print("\nGOLD PROCESSING SUMMARY")
    print(f"Daily summaries: {len(summaries)}")
    print(f"Accepted Silver measurements: {result['total_accepted_measurements']}")
    print(f"Excluded Silver measurements: {result['total_excluded_records']}")
    for status in ("sufficient_coverage", "insufficient_coverage", "no_accepted_data"):
        print(f"{status}: {statuses[status]}")
    print(f"Development eligible summaries: {eligible}")
    print("Silver/Gold count reconciliation: PASSED")
    print("Production approved: False")
    print("API requests made: 0")
    print(f"Gold file saved: {path}")
    print("\nGOLD PROCESSING COMPLETED")
    return path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--silver", required=True, type=Path)
    parser.add_argument("--min-coverage", type=float, default=75.0)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    args = parser.parse_args()
    run_gold(args.silver, args.output_dir, args.min_coverage)
