"""Offline tests: python -m unittest -v test_silver_batch_processing.py"""

import copy
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from bronze_batch_reader import read_bronze_batch
from silver_batch_processing import process_sensor, run_processing


def measurement(start, end, value=10, interval="01:00:00"):
    return {
        "value": value,
        "parameter": {"name": "pm25", "units": "µg/m³"},
        "period": {
            "interval": interval,
            "datetimeFrom": {"utc": start},
            "datetimeTo": {"utc": end},
        },
        "flagInfo": {"hasFlags": False},
        "coverage": {"percentCoverage": 100, "percentComplete": 100},
    }


def entry():
    return {
        "sensor_id": 123,
        "city_id": "delhi",
        "location_id": 1,
        "parameter": "pm25",
        "unit": "µg/m³",
        "registry_type": "development_pilot",
        "datetime_from": "2026-12-19T00:00:00Z",
        "datetime_to": "2026-12-20T00:00:00Z",
    }


def batch(rows):
    return {
        "extraction": entry(),
        "raw_records": [
            {
                "source_raw_file": "fixture.json",
                "source_page": 1,
                "source_record_index": i,
                "raw": r,
            }
            for i, r in enumerate(rows)
        ],
    }


class SilverTests(unittest.TestCase):
    def process(self, rows):
        return process_sensor(batch(rows), {"run_id": "test"})

    def test_midnight_boundary(self):
        rows, summary = self.process(
            [
                measurement("2026-12-18T23:30:00Z", "2026-12-19T00:30:00Z"),
                measurement("2026-12-19T23:30:00Z", "2026-12-20T00:30:00Z"),
            ]
        )
        self.assertEqual([r["window_overlap_seconds"] for r in rows], [1800, 1800])
        self.assertEqual(summary["accepted_covered_seconds"], 3600)
        self.assertEqual(summary["coverage_percentage"], 4.17)
        self.assertEqual(rows[0]["timestamp_midpoint"], "2026-12-19T00:00:00Z")

    def test_equivalent_timestamps_exact_duplicates(self):
        first = measurement("2026-12-19T00:00:00Z", "2026-12-19T01:00:00Z")
        same = measurement("2026-12-19T05:30:00+05:30", "2026-12-19T06:30:00+05:30")
        rows, summary = self.process([first, same])
        self.assertEqual(
            [r["processing_status"] for r in rows], ["accepted", "duplicate"]
        )
        self.assertEqual(summary["accepted_covered_seconds"], 3600)

    def test_conflicting_values(self):
        a = measurement("2026-12-19T00:00:00Z", "2026-12-19T01:00:00Z")
        b = copy.deepcopy(a)
        b["value"] = 20
        rows, summary = self.process([a, b])
        self.assertEqual(summary["quality_counts"]["quarantined"], 2)
        self.assertEqual(summary["accepted_covered_seconds"], 0)
        self.assertEqual(summary["observed_period_covered_seconds"], 3600)

    def test_invalid_unhashable_value(self):
        a = measurement("2026-12-19T00:00:00Z", "2026-12-19T01:00:00Z")
        b = copy.deepcopy(a)
        b["value"] = {"bad": "value"}
        rows, summary = self.process([a, b])
        self.assertEqual(
            [r["processing_status"] for r in rows], ["quarantined", "invalid"]
        )

    def test_flags_and_partial_source_coverage(self):
        a = measurement("2026-12-19T00:00:00Z", "2026-12-19T01:00:00Z")
        a["flagInfo"]["hasFlags"] = True
        b = measurement("2026-12-19T01:00:00Z", "2026-12-19T02:00:00Z")
        b["coverage"]["percentCoverage"] = 75
        rows, summary = self.process([a, b])
        self.assertEqual(summary["quality_counts"]["needs_review"], 2)
        self.assertFalse(any(r["include_in_gold"] for r in rows))

    def test_overlap_quarantined(self):
        rows, summary = self.process(
            [
                measurement("2026-12-19T00:00:00Z", "2026-12-19T01:00:00Z"),
                measurement("2026-12-19T00:30:00Z", "2026-12-19T01:30:00Z"),
            ]
        )
        self.assertEqual(summary["quality_counts"]["quarantined"], 2)
        self.assertEqual(summary["observed_period_covered_seconds"], 5400)

    def test_15_minute_and_wrong_unit(self):
        a = measurement(
            "2026-12-19T00:00:00Z", "2026-12-19T00:15:00Z", interval="00:15:00"
        )
        b = measurement(
            "2026-12-19T00:15:00Z", "2026-12-19T00:30:00Z", interval="00:15:00"
        )
        b["parameter"]["units"] = "mg/m³"
        rows, summary = self.process([a, b])
        self.assertEqual(summary["nominal_expected_records"], 96)
        self.assertEqual(summary["quality_counts"]["invalid"], 1)
        self.assertEqual(summary["accepted_covered_seconds"], 900)

    def test_manifest_reconciliation_and_output(self):
        with TemporaryDirectory() as directory:
            directory = Path(directory)
            bronze = directory / "sensor_id=123" / "page.json"
            bronze.parent.mkdir()
            row = measurement("2026-12-19T00:00:00Z", "2026-12-19T01:00:00Z")
            bronze.write_text(
                json.dumps({"meta": {"page": 1}, "results": [row]}), encoding="utf-8"
            )
            e = entry() | {
                "status": "success",
                "measurement_count": 1,
                "pages_retrieved": 1,
                "pages_validated": 1,
                "api_reported_total": 1,
                "raw_file_paths": [str(bronze)],
            }
            manifest = {
                "run_id": "fixture",
                "total_sensors": 1,
                "processed_sensors": 1,
                "successful_sensors": 1,
                "no_data_sensors": 0,
                "failed_sensors": 0,
                "interrupted_sensors": 0,
                "unprocessed_sensors": 0,
                "total_measurements": 1,
                "successful_measurements": 1,
                "partial_measurements": 0,
                "total_pages_retrieved": 1,
                "extractions": [e],
            }
            path = directory / "manifest.json"
            path.write_text(json.dumps(manifest), encoding="utf-8")
            output = run_processing(path, directory / "silver")
            result = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(result["quality_counts"]["accepted"], 1)
            self.assertFalse(result["production_approved"])
            self.assertEqual(result["records"][0]["source_raw_file"], str(bronze))
            manifest["total_measurements"] = 2
            path.write_text(json.dumps(manifest), encoding="utf-8")
            with self.assertRaises(ValueError):
                read_bronze_batch(path)


if __name__ == "__main__":
    unittest.main()
