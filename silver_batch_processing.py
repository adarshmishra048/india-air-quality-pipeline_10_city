"""Manifest-driven Silver processing for the development PM2.5 pilot."""

import argparse
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
import json
import math
import os
from pathlib import Path
import re
from uuid import uuid4

from bronze_batch_reader import read_bronze_batch, require

OUTPUT_DIR = Path("data/silver/openaq/measurement_batches")
STATUSES = ("accepted", "duplicate", "quarantined", "needs_review", "invalid")


def utc_timestamp(value):
    if not isinstance(value, str):
        raise ValueError("Missing timestamp")
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        raise ValueError("Timestamp has no timezone")
    return dt.astimezone(timezone.utc)


def iso(dt):
    return dt.isoformat().replace("+00:00", "Z") if dt is not None else None


def as_object(value):
    return value if isinstance(value, dict) else {}


def number(value):
    return type(value) in (int, float) and math.isfinite(value)


def duration_seconds(value):
    if not isinstance(value, str):
        raise ValueError("Missing interval")
    found = re.fullmatch(r"(\d{2,}):([0-5]\d):([0-5]\d)", value)
    if not found:
        raise ValueError("Invalid interval")
    hours, minutes, seconds = map(int, found.groups())
    result = hours * 3600 + minutes * 60 + seconds
    if result <= 0:
        raise ValueError("Nonpositive interval")
    return result


def read_period_timestamp(obj):
    obj = as_object(obj)
    dt = utc_timestamp(obj.get("utc"))
    if obj.get("local") is not None and utc_timestamp(obj["local"]) != dt:
        raise ValueError("UTC and local timestamps disagree")
    return dt


def normalize_record(source, entry, manifest, window_start, window_end):
    raw = as_object(source["raw"])
    param = as_object(raw.get("parameter"))
    period = as_object(raw.get("period"))
    flags = as_object(raw.get("flagInfo"))
    coverage = as_object(raw.get("coverage"))
    errors, reviews = [], []
    if not isinstance(source["raw"], dict):
        errors.append("invalid_measurement_object")
    value = raw.get("value")
    try:
        valid_value = number(value) and value >= 0
    except OverflowError:
        valid_value = False
    if not valid_value:
        errors.append("invalid_value")
    if param.get("name") != entry["parameter"]:
        errors.append("parameter_mismatch")
    if param.get("units") != entry["unit"]:
        errors.append("unit_mismatch")

    start = end = midpoint = clip_start = clip_end = None
    interval = None
    overlap = 0
    try:
        start = read_period_timestamp(period.get("datetimeFrom"))
        end = read_period_timestamp(period.get("datetimeTo"))
        interval = duration_seconds(period.get("interval"))
        if end <= start or (end - start).total_seconds() != interval:
            raise ValueError("Period duration mismatch")
        midpoint = start + (end - start) / 2
        clip_start, clip_end = max(start, window_start), min(end, window_end)
        overlap = max(0, (clip_end - clip_start).total_seconds())
        if not overlap:
            clip_start = clip_end = None
            errors.append("outside_requested_window")
    except (ValueError, TypeError, OverflowError):
        errors.append("invalid_measurement_period")
        clip_start = clip_end = None
        overlap = 0

    flag = flags.get("hasFlags")
    flag_status = (
        "unflagged" if flag is False else "flagged" if flag is True else "unknown"
    )
    if flag_status != "unflagged":
        reviews.append("source_" + flag_status)

    source_percent = {}
    for key in ("percentComplete", "percentCoverage"):
        v = coverage.get(key)
        try:
            valid_percent = number(v) and 0 <= v <= 100
        except OverflowError:
            valid_percent = False
        source_percent[key] = v if valid_percent else None
        if not valid_percent:
            reviews.append("source_" + key + "_unknown_or_invalid")
        elif v < 100:
            reviews.append("source_" + key + "_below_100")

    status = "invalid" if errors else "needs_review" if reviews else "accepted"
    record = {
        "sensor_id": entry["sensor_id"],
        "location_id": entry["location_id"],
        "location_name": entry.get("location_name"),
        "city_id": entry["city_id"],
        "city_name": entry.get("city_name", entry["city_id"]),
        "parameter": entry["parameter"],
        "unit": entry["unit"],
        "reported_parameter": (
            param.get("name") if isinstance(param.get("name"), str) else None
        ),
        "reported_unit": (
            param.get("units") if isinstance(param.get("units"), str) else None
        ),
        "value": value if valid_value else None,
        "timestamp": iso(start),
        "timestamp_start": iso(start),
        "timestamp_end": iso(end),
        "timestamp_midpoint": iso(midpoint),
        "interval_seconds": interval,
        "window_overlap_start": iso(clip_start),
        "window_overlap_end": iso(clip_end),
        "window_overlap_seconds": overlap,
        "validation_status": "invalid" if errors else "valid",
        "source_flag_status": flag_status,
        "source_percent_complete": source_percent["percentComplete"],
        "source_percent_coverage": source_percent["percentCoverage"],
        "duplicate_group_status": "unique",
        "processing_status": status,
        "quality_reasons": errors + reviews,
        "include_in_gold": status == "accepted",
        "source_raw_file": source["source_raw_file"],
        "source_page": source["source_page"],
        "source_record_index": source["source_record_index"],
        "extraction_run_id": manifest["run_id"],
        "registry_type": entry.get("registry_type"),
        "registry_run_id": entry.get("registry_run_id"),
    }
    return record


def set_status(record, status, reason):
    record["processing_status"] = status
    record["include_in_gold"] = status == "accepted"
    record["quality_reasons"].append(reason)


def classify_duplicates(records):
    groups = defaultdict(list)
    for record in records:
        if record["timestamp_start"] is not None:
            groups[record["timestamp_start"]].append(record)

    keys = (
        "timestamp_end",
        "interval_seconds",
        "value",
        "reported_parameter",
        "reported_unit",
        "source_flag_status",
        "source_percent_complete",
        "source_percent_coverage",
        "validation_status",
    )
    for group in groups.values():
        if len(group) < 2:
            continue
        valid = [r for r in group if r["validation_status"] == "valid"]
        signatures = {tuple(r[k] for k in keys) for r in valid}
        conflict = len(signatures) > 1 or len(valid) != len(group)
        for record in group:
            record["duplicate_group_status"] = (
                "conflicting" if conflict else "exact_duplicate"
            )
        if conflict:
            for record in valid:
                set_status(record, "quarantined", "conflicting_timestamp_group")
        else:
            # Keep the first occurrence; it may itself require review.
            for record in group[1:]:
                set_status(record, "duplicate", "exact_duplicate")


def quarantine_overlaps(records):
    """Exclude every otherwise accepted period involved in a time overlap."""
    accepted = sorted(
        (r for r in records if r["include_in_gold"]),
        key=lambda r: utc_timestamp(r["timestamp_start"]),
    )
    active = []
    conflicts = set()
    for record in accepted:
        start = utc_timestamp(record["timestamp_start"])
        end = utc_timestamp(record["timestamp_end"])
        active = [
            (other_end, other) for other_end, other in active if other_end > start
        ]
        for _, other in active:
            conflicts.add(id(other))
            conflicts.add(id(record))
        active.append((end, record))
    for record in accepted:
        if id(record) in conflicts:
            set_status(record, "quarantined", "overlapping_measurement_periods")


def covered_seconds(records):
    """Union of the clipped periods, so repeated/overlapping time counts once."""
    periods = sorted(
        (
            utc_timestamp(r["window_overlap_start"]),
            utc_timestamp(r["window_overlap_end"]),
        )
        for r in records
        if r["window_overlap_seconds"] > 0
    )
    if not periods:
        return 0
    start, end = periods[0]
    seconds = 0
    for next_start, next_end in periods[1:]:
        if next_start <= end:
            end = max(end, next_end)
        else:
            seconds += (end - start).total_seconds()
            start, end = next_start, next_end
    return seconds + (end - start).total_seconds()


def process_sensor(batch, manifest):
    entry = batch["extraction"]
    require(
        entry.get("registry_type") == "development_pilot",
        "This processor accepts development_pilot extractions only.",
    )
    require(
        entry["parameter"] == "pm25" and entry["unit"] == "µg/m³",
        "This pilot processor expects PM2.5 in µg/m³.",
    )
    start, end = utc_timestamp(entry["datetime_from"]), utc_timestamp(
        entry["datetime_to"]
    )
    require(end > start, "Invalid extraction window.")
    window_seconds = (end - start).total_seconds()
    records = [
        normalize_record(r, entry, manifest, start, end) for r in batch["raw_records"]
    ]
    classify_duplicates(records)
    quarantine_overlaps(records)
    accepted = [r for r in records if r["include_in_gold"]]
    statuses = Counter(r["processing_status"] for r in records)
    require(
        sum(statuses[s] for s in STATUSES) == len(records),
        "Quality counts do not reconcile.",
    )
    observed = covered_seconds(records)
    covered = covered_seconds(accepted)
    require(0 <= covered <= observed <= window_seconds, "Coverage out of range.")
    intervals = sorted(
        {
            r["interval_seconds"]
            for r in records
            if r["window_overlap_seconds"] > 0 and r["interval_seconds"]
        }
    )
    nominal = None
    if len(intervals) == 1 and window_seconds % intervals[0] == 0:
        nominal = int(window_seconds / intervals[0])
    summary = {
        "city_id": entry["city_id"],
        "city_name": entry.get("city_name", entry["city_id"]),
        "location_id": entry["location_id"],
        "sensor_id": entry["sensor_id"],
        "parameter": entry["parameter"],
        "unit": entry["unit"],
        "datetime_from": iso(start),
        "datetime_to": iso(end),
        "interval_seconds_observed": intervals,
        "nominal_expected_records": nominal,
        "raw_record_count": len(records),
        "accepted_record_count": len(accepted),
        "quality_counts": {s: statuses[s] for s in STATUSES},
        "window_seconds": window_seconds,
        "observed_period_covered_seconds": observed,
        "observed_period_coverage_percentage": round(
            100 * observed / window_seconds, 2
        ),
        "accepted_covered_seconds": covered,
        "missing_accepted_seconds": window_seconds - covered,
        "coverage_percentage": round(100 * covered / window_seconds, 2),
    }
    return records, summary


def run_processing(manifest_path, output_dir=OUTPUT_DIR):
    manifest, batches = read_bronze_batch(manifest_path)
    # Prevent a batch with multiple extraction windows from masquerading as one day.
    windows = {
        (
            utc_timestamp(b["extraction"]["datetime_from"]),
            utc_timestamp(b["extraction"]["datetime_to"]),
        )
        for b in batches
    }
    require(len(windows) == 1, "All sensors must share one extraction window.")
    records, summaries = [], []
    for batch in batches:
        rows, summary = process_sensor(batch, manifest)
        records.extend(rows)
        summaries.append(summary)

    counts = Counter(r["processing_status"] for r in records)
    require(
        len(records) == manifest["total_measurements"],
        "Bronze/Silver reconciliation failed.",
    )
    require(
        sum(counts[s] for s in STATUSES) == len(records),
        "Global quality reconciliation failed.",
    )
    require(
        sum(s["accepted_record_count"] for s in summaries) == counts["accepted"],
        "Accepted record reconciliation failed.",
    )
    now = datetime.now(timezone.utc)
    run_id = now.strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:12]
    result = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_manifest": str(manifest_path),
        "extraction_run_id": manifest["run_id"],
        "registry_type": "development_pilot",
        "production_approved": False,
        "total_sensors": len(summaries),
        "total_bronze_records": len(records),
        "total_silver_records": len(records),
        "quality_counts": {s: counts[s] for s in STATUSES},
        "coverage_method": "union_of_accepted_periods_clipped_to_extraction_window",
        "sensor_summaries": summaries,
        "records": records,
    }

    directory = Path(output_dir)
    directory.mkdir(parents=True, exist_ok=True)
    output = directory / f"{run_id}.json"
    temporary = directory / f".{run_id}.tmp"
    try:
        with temporary.open("x", encoding="utf-8") as file:
            json.dump(result, file, ensure_ascii=False, indent=2, allow_nan=False)
            file.flush()
            os.fsync(file.fileno())
        # Publish a complete new file; never overwrite an existing Silver batch.
        os.link(temporary, output)
    finally:
        temporary.unlink(missing_ok=True)

    print("=" * 78)
    print("MANIFEST-DRIVEN MULTI-CITY SILVER PROCESSING")
    print("=" * 78)
    print(f"Source manifest: {manifest_path}")
    print(f"Extraction run: {manifest['run_id']}")
    print(
        f"{'City':<14} {'Sensor':>10} {'Minutes':>8} {'Raw':>6} {'Accepted':>9} {'Coverage':>10}"
    )
    for s in summaries:
        intervals = (
            ",".join(f"{i / 60:g}" for i in s["interval_seconds_observed"]) or "unknown"
        )
        print(
            f"{s['city_id']:<14} {s['sensor_id']:>10} {intervals:>8} "
            f"{s['raw_record_count']:>6} {s['accepted_record_count']:>9} "
            f"{s['coverage_percentage']:>9.2f}%"
        )
    print("\nSILVER QUALITY SUMMARY")
    print(f"Total sensors: {len(summaries)}")
    print(f"Total Bronze records: {len(records)}")
    print(f"Total Silver records: {len(records)}")
    for status in STATUSES:
        print(f"{status}: {counts[status]}")
    print("Bronze/Silver count reconciliation: PASSED")
    print("Quality count reconciliation: PASSED")
    print("API requests made: 0")
    print("Production approved: False")
    print(f"Silver file saved: {output}")
    print("\nSILVER PROCESSING COMPLETED")
    return output


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--output-dir", type=Path, default=OUTPUT_DIR)
    args = parser.parse_args()
    run_processing(args.manifest, args.output_dir)
