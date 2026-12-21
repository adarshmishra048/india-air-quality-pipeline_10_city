"""Offline Gold tests: python -m unittest -v test_gold_batch_processing.py"""

from collections import Counter
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from gold_batch_processing import STATUSES, build_gold, run_gold

START = datetime(2026, 12, 19, tzinfo=timezone.utc)
END = START + timedelta(days=1)


def iso(dt):
    return dt.isoformat().replace("+00:00", "Z")


def record(start_minutes, duration_minutes, value=100, status="accepted", index=0):
    start = START + timedelta(minutes=start_minutes)
    end = start + timedelta(minutes=duration_minutes)
    a, b = max(start, START), min(end, END)
    overlap = max(0, (b - a).total_seconds())
    return {
        "sensor_id": 123,
        "location_id": 1,
        "city_id": "delhi",
        "parameter": "pm25",
        "unit": "µg/m³",
        "timestamp_start": iso(start),
        "timestamp_end": iso(end),
        "interval_seconds": duration_minutes * 60,
        "window_overlap_start": iso(a) if overlap else None,
        "window_overlap_end": iso(b) if overlap else None,
        "window_overlap_seconds": overlap,
        "value": value,
        "processing_status": status,
        "include_in_gold": status == "accepted",
        "validation_status": "invalid" if status == "invalid" else "valid",
        "source_flag_status": "unflagged",
        "duplicate_group_status": "unique",
        "source_percent_complete": 100,
        "source_percent_coverage": 100,
        "source_raw_file": "fixture.json",
        "source_record_index": index,
        "source_page": 1,
        "registry_type": "development_pilot",
        "extraction_run_id": "bronze-fixture",
    }


def batch(rows):
    quality = Counter(r["processing_status"] for r in rows)
    counts = {s: quality[s] for s in STATUSES}
    covered = sum(r["window_overlap_seconds"] for r in rows if r["include_in_gold"])
    summary = {
        "sensor_id": 123,
        "location_id": 1,
        "city_id": "delhi",
        "parameter": "pm25",
        "unit": "µg/m³",
        "datetime_from": iso(START),
        "datetime_to": iso(END),
        "window_seconds": 86400,
        "raw_record_count": len(rows),
        "accepted_record_count": counts["accepted"],
        "quality_counts": counts,
        "accepted_covered_seconds": covered,
        "missing_accepted_seconds": 86400 - covered,
        "coverage_percentage": round(100 * covered / 86400, 2),
    }
    return {
        "run_id": "silver-fixture",
        "extraction_run_id": "bronze-fixture",
        "source_manifest": "fixture-manifest.json",
        "registry_type": "development_pilot",
        "production_approved": False,
        "total_sensors": 1,
        "total_bronze_records": len(rows),
        "total_silver_records": len(rows),
        "quality_counts": counts,
        "records": rows,
        "sensor_summaries": [summary],
    }


class GoldTests(unittest.TestCase):
    def test_boundary_weighted_mean(self):
        # 30 minutes at 100, then 60 minutes at 200.
        rows = [record(-30, 60, 100), record(30, 60, 200, index=1)]
        r = build_gold(batch(rows))[0]
        self.assertEqual(r["average_value"], 166.67)
        self.assertEqual(r["minimum_value"], 100)
        self.assertEqual(r["maximum_value"], 200)
        self.assertEqual(r["covered_seconds"], 5400)
        self.assertEqual(r["coverage_percentage"], 6.25)

    def test_equal_periods(self):
        rows = [record(0, 15, 80), record(15, 15, 100, index=1)]
        self.assertEqual(build_gold(batch(rows))[0]["average_value"], 90)

    def test_excluded_records(self):
        rows = [record(0, 60, 100), record(60, 60, 1000, "quarantined", 1)]
        r = build_gold(batch(rows))[0]
        self.assertEqual(r["average_value"], 100)
        self.assertEqual(r["excluded_record_count"], 1)

    def test_threshold_exactly_75_percent(self):
        rows = [record(i * 60, 60, index=i) for i in range(18)]
        r = build_gold(batch(rows))[0]
        self.assertEqual(r["coverage_percentage"], 75)
        self.assertTrue(r["development_aggregation_eligible"])
        self.assertFalse(r["production_approved"])

    def test_below_coverage_threshold(self):
        rows = [record(i * 60, 60, index=i) for i in range(17)]
        r = build_gold(batch(rows))[0]
        self.assertEqual(r["quality_status"], "insufficient_coverage")
        self.assertEqual(r["average_value"], 100)
        self.assertFalse(r["development_aggregation_eligible"])
        self.assertTrue(
            build_gold(batch(rows), 70)[0]["development_aggregation_eligible"]
        )

    def test_empty_sensor(self):
        r = build_gold(batch([]))[0]
        self.assertEqual(r["coverage_percentage"], 0)
        self.assertIsNone(r["average_value"])
        self.assertIsNone(r["minimum_value"])
        self.assertEqual(r["quality_status"], "no_accepted_data")

    def test_overlapping_accepted_records_rejected(self):
        with self.assertRaisesRegex(ValueError, "overlapping accepted periods"):
            build_gold(batch([record(0, 60), record(30, 60, index=1)]))

    def test_inconsistent_overlap_rejected(self):
        data = batch([record(0, 60)])
        data["records"][0]["window_overlap_seconds"] = 7200
        with self.assertRaisesRegex(ValueError, "incorrect window overlap"):
            build_gold(data)

    def test_bad_quality_counts_rejected(self):
        data = batch([record(0, 60)])
        data["quality_counts"]["accepted"] = 2
        with self.assertRaisesRegex(ValueError, "quality counts"):
            build_gold(data)

    def test_invalid_threshold(self):
        with self.assertRaises(ValueError):
            build_gold(batch([]), -1)

    def test_non_daily_window_rejected(self):
        data = batch([record(0, 60)])
        data["sensor_summaries"][0]["datetime_to"] = iso(START + timedelta(hours=12))
        with self.assertRaisesRegex(ValueError, "complete UTC calendar day"):
            build_gold(data)

    def test_output_lineage_and_repeated_runs(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            silver = root / "silver.json"
            silver.write_text(json.dumps(batch([record(0, 60)])), encoding="utf-8")
            first = run_gold(silver, root / "gold")
            second = run_gold(silver, root / "gold")
            self.assertNotEqual(first, second)
            actual = json.loads(first.read_text(encoding="utf-8"))
            self.assertEqual(actual["source_silver_run_id"], "silver-fixture")
            self.assertEqual(actual["source_extraction_run_id"], "bronze-fixture")
            self.assertEqual(actual["total_accepted_measurements"], 1)
            self.assertFalse(actual["production_approved"])
            self.assertEqual(len(actual["source_silver_sha256"]), 64)


if __name__ == "__main__":
    unittest.main()
