"""Integration tests with actual Bronze reader, Silver and Gold processors."""

from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
import io
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pipeline_replay_orchestrator as orchestrator


def iso(value):
    return value.isoformat().replace("+00:00", "Z")


def create_fixture(root):
    start = datetime(2026, 12, 19, tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    entries = []
    raw_files = []
    # One sensor with exactly 75% time coverage, one with sparse observations.
    for sensor, location, city, count, minutes in (
        (1001, 101, "delhi", 18, 60),
        (1002, 102, "mumbai", 4, 15),
    ):
        rows = []
        for i in range(count):
            a = start + timedelta(minutes=i * minutes)
            b = a + timedelta(minutes=minutes)
            rows.append(
                {
                    "value": 100 + i,
                    "parameter": {"name": "pm25", "units": "µg/m³"},
                    "period": {
                        "interval": f"{minutes // 60:02d}:{minutes % 60:02d}:00",
                        "datetimeFrom": {"utc": iso(a)},
                        "datetimeTo": {"utc": iso(b)},
                    },
                    "flagInfo": {"hasFlags": False},
                    "coverage": {"percentComplete": 100, "percentCoverage": 100},
                }
            )
        path = root / "bronze" / f"sensor_id={sensor}" / "page.json"
        path.parent.mkdir(parents=True)
        path.write_text(
            json.dumps({"meta": {"page": 1, "found": count}, "results": rows}),
            encoding="utf-8",
        )
        raw_files.append(path)
        entries.append(
            {
                "sensor_id": sensor,
                "location_id": location,
                "city_id": city,
                "parameter": "pm25",
                "unit": "µg/m³",
                "registry_type": "development_pilot",
                "datetime_from": iso(start),
                "datetime_to": iso(end),
                "status": "success",
                "measurement_count": count,
                "pages_retrieved": 1,
                "pages_validated": 1,
                "api_reported_total": count,
                "raw_file_paths": [str(path)],
            }
        )
    manifest = {
        "run_id": "test-extraction",
        "total_sensors": 2,
        "processed_sensors": 2,
        "successful_sensors": 2,
        "no_data_sensors": 0,
        "failed_sensors": 0,
        "interrupted_sensors": 0,
        "unprocessed_sensors": 0,
        "total_measurements": 22,
        "successful_measurements": 22,
        "partial_measurements": 0,
        "total_pages_retrieved": 2,
        "extractions": entries,
    }
    path = root / "manifest.json"
    path.write_text(json.dumps(manifest), encoding="utf-8")
    return path, raw_files


class ReplayTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.source, self.raw_files = create_fixture(self.root)
        self.options = {
            "run_dir": self.root / "runs",
            "silver_dir": self.root / "silver",
            "gold_dir": self.root / "gold",
        }

    def execute(self, threshold=75):
        with redirect_stdout(io.StringIO()):
            return orchestrator.run_pipeline(self.source, threshold, **self.options)

    def ledger(self, path=None):
        if path is None:
            paths = list(self.options["run_dir"].glob("*.json"))
            self.assertEqual(len(paths), 1)
            path = paths[0]
        return json.loads(path.read_text(encoding="utf-8"))

    def test_real_processing_chain(self):
        result = self.ledger(self.execute())
        self.assertEqual(result["status"], "success")
        self.assertTrue(
            all(s["status"] == "success" for s in result["stages"].values())
        )
        counts = result["summary"]
        self.assertEqual(counts["bronze_records"], 22)
        self.assertEqual(counts["silver_records"], 22)
        self.assertEqual(counts["accepted_silver_records"], 22)
        self.assertEqual(counts["gold_daily_summaries"], 2)
        self.assertEqual(counts["development_eligible_summaries"], 1)
        self.assertFalse(result["production_approved"])
        self.assertEqual(result["api_requests_made"], 0)
        self.assertEqual(len(result["input_snapshot"]["bronze_files"]), 2)
        self.assertTrue(Path(result["silver_file"]).is_file())
        self.assertTrue(Path(result["gold_file"]).is_file())

    def test_repeat_preserves_previous_outputs_and_raw_files(self):
        original = [p.read_bytes() for p in [self.source, *self.raw_files]]
        first, second = self.execute(), self.execute(90)
        self.assertNotEqual(first, second)
        one, two = self.ledger(first), self.ledger(second)
        self.assertNotEqual(one["silver_file"], two["silver_file"])
        self.assertNotEqual(one["gold_file"], two["gold_file"])
        self.assertEqual(one["summary"]["development_eligible_summaries"], 1)
        self.assertEqual(two["summary"]["development_eligible_summaries"], 0)
        self.assertEqual(
            original, [p.read_bytes() for p in [self.source, *self.raw_files]]
        )

    def test_missing_bronze_stops_before_silver(self):
        self.raw_files[0].unlink()
        with self.assertRaises(FileNotFoundError), patch.object(
            orchestrator, "run_processing"
        ) as silver:
            self.execute()
        silver.assert_not_called()
        run = self.ledger()
        self.assertEqual(run["status"], "failed")
        self.assertEqual(run["stages"]["input_snapshot"]["status"], "failed")
        self.assertEqual(run["stages"]["silver"]["status"], "pending")
        self.assertIsNone(run["gold_file"])

    def test_silver_failure_prevents_gold(self):
        manifest = json.loads(self.source.read_text(encoding="utf-8"))
        manifest["total_measurements"] += 1
        self.source.write_text(json.dumps(manifest), encoding="utf-8")
        with patch.object(orchestrator, "run_gold") as gold:
            with self.assertRaises(ValueError):
                self.execute()
            gold.assert_not_called()
        run = self.ledger()
        self.assertEqual(run["status"], "failed")
        self.assertEqual(run["error"]["stage"], "silver")
        self.assertEqual(run["stages"]["gold"]["status"], "pending")

    def test_gold_failure_records_silver_artifact(self):
        with patch.object(
            orchestrator, "run_gold", side_effect=RuntimeError("fixture failure")
        ):
            with self.assertRaises(RuntimeError):
                self.execute()
        run = self.ledger()
        self.assertEqual(run["error"]["stage"], "gold")
        self.assertEqual(run["stages"]["silver"]["status"], "success")
        self.assertTrue(Path(run["silver_file"]).is_file())
        self.assertIsNone(run["gold_file"])
        self.assertEqual(run["stages"]["reconciliation"]["status"], "pending")

    def test_changes_to_bronze_are_detected(self):
        actual = orchestrator.run_processing

        def modify_after_processing(*args, **kwargs):
            output = actual(*args, **kwargs)
            with self.raw_files[0].open("a", encoding="utf-8") as file:
                file.write("\n")
            return output

        with patch.object(
            orchestrator, "run_processing", side_effect=modify_after_processing
        ):
            with self.assertRaisesRegex(ValueError, "Bronze input changed"):
                self.execute()
        run = self.ledger()
        self.assertEqual(run["status"], "failed")
        self.assertIsNone(run["gold_file"])

    def test_keyboard_interrupt_marks_interrupted(self):
        with patch.object(orchestrator, "run_gold", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.execute()
        run = self.ledger()
        self.assertEqual(run["status"], "interrupted")
        self.assertEqual(run["stages"]["gold"]["status"], "interrupted")


if __name__ == "__main__":
    unittest.main()
