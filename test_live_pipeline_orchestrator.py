"""Offline integration tests using the real run_extraction.py with stubbed API dependencies."""

from contextlib import redirect_stdout
from datetime import datetime, timedelta
import importlib.util
import io
import json
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from types import ModuleType
import unittest
from unittest.mock import patch

import extraction_manifest
import live_pipeline_orchestrator as live


class FakeExtractionError(Exception):
    def __init__(self, message, partial_result):
        super().__init__(message)
        self.partial_result = partial_result


class LiveTests(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.registry_dir = self.root / "registry"
        self.date = "2020-01-02"
        self.calls = []
        self.failure_sensor = None
        self.interrupted_sensor = None
        self.no_data_sensor = None
        self.freshness = "recent"
        self.cities = sorted(live.PILOT_CITIES)
        self.registries = {
            "registry_type": "development_pilot",
            "registry_dir": str(self.registry_dir),
            "manifest": {"run_id": "fixture-registry"},
            "cities": [{"city_id": c, "city_name": c.title()} for c in self.cities],
            "locations": [
                {
                    "location_id": 101 + i,
                    "location_name": f"{c} fixture",
                    "city_id": c,
                    "production_enabled": False,
                }
                for i, c in enumerate(self.cities)
            ],
            "sensors": [
                {
                    "sensor_id": 1001 + i,
                    "location_id": 101 + i,
                    "pipeline_enabled": True,
                    "production_enabled": False,
                    "parameter": "pm25",
                    "unit": "µg/m³",
                }
                for i in range(len(self.cities))
            ],
        }

        # Import actual user extractor against controlled, network-free dependencies.
        registry = ModuleType("registry_loader")
        registry.load_registries = lambda directory: self.registries

        def get_enabled_sensors_by_city(registries, city_id, parameter):
            locations = {
                l["location_id"]
                for l in registries["locations"]
                if l["city_id"] == city_id
            }
            return [
                s
                for s in registries["sensors"]
                if s["location_id"] in locations
                and s["parameter"] == parameter
                and s["pipeline_enabled"]
            ]

        registry.get_enabled_sensors_by_city = get_enabled_sensors_by_city
        freshness = ModuleType("classify_sensor_freshness")
        freshness.classify_freshness = lambda sensor, reference_time: {
            "status": self.freshness,
            "age_hours": 1,
        }
        measurements = ModuleType("openaq_measurements")
        measurements.MeasurementExtractionError = FakeExtractionError
        measurements.fetch_sensor_measurements = self.fetch
        spec = importlib.util.find_spec("run_extraction")
        self.assertIsNotNone(
            spec, "Put this test beside the existing run_extraction.py."
        )
        self.extractor = importlib.util.module_from_spec(spec)
        with patch.dict(
            sys.modules,
            {
                "registry_loader": registry,
                "classify_sensor_freshness": freshness,
                "openaq_measurements": measurements,
            },
        ):
            spec.loader.exec_module(self.extractor)

        manifest_patch = patch.object(
            extraction_manifest, "MANIFEST_DIR", self.root / "manifests"
        )
        manifest_patch.start()
        self.addCleanup(manifest_patch.stop)
        patcher = patch.object(live, "load_extractor", return_value=self.extractor)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.options = {
            "run_dir": self.root / "runs",
            "silver_dir": self.root / "silver",
            "gold_dir": self.root / "gold",
        }

    def fetch(self, sensor_id, datetime_from, datetime_to, limit):
        self.calls.append(sensor_id)
        if sensor_id == self.interrupted_sensor:
            raise KeyboardInterrupt()
        if sensor_id == self.failure_sensor:
            raise FakeExtractionError(
                "simulated API failure",
                {
                    "measurements": [],
                    "pages_retrieved": 0,
                    "pages_validated": 0,
                    "api_requests_made": 1,
                    "api_reported_total": None,
                    "raw_file_paths": [],
                },
            )
        start = datetime.fromisoformat(datetime_from.replace("Z", "+00:00"))
        n = 0 if sensor_id == self.no_data_sensor else 18 if sensor_id == 1001 else 1
        rows = []
        for i in range(n):
            a = start + timedelta(hours=i)
            b = a + timedelta(hours=1)
            rows.append(
                {
                    "value": 100 + i,
                    "parameter": {"name": "pm25", "units": "µg/m³"},
                    "period": {
                        "interval": "01:00:00",
                        "datetimeFrom": {"utc": a.isoformat()},
                        "datetimeTo": {"utc": b.isoformat()},
                    },
                    "flagInfo": {"hasFlags": False},
                    "coverage": {"percentComplete": 100, "percentCoverage": 100},
                }
            )
        path = self.root / "bronze" / f"sensor_id={sensor_id}" / "page.json"
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(
            json.dumps({"meta": {"page": 1, "found": n}, "results": rows}),
            encoding="utf-8",
        )
        return {
            "measurements": rows,
            "pages_retrieved": 1,
            "pages_validated": 1,
            "api_requests_made": 1,
            "api_reported_total": n,
            "raw_file_paths": [str(path)],
        }

    def run_pipeline(self, execute=True):
        with redirect_stdout(io.StringIO()):
            return live.run_live_pipeline(
                self.registry_dir, self.date, execute=execute, **self.options
            )

    def ledger(self, path=None):
        if path is None:
            files = list(self.options["run_dir"].glob("*.json"))
            self.assertEqual(len(files), 1)
            path = files[0]
        return json.loads(path.read_text(encoding="utf-8"))

    def test_dry_run_makes_no_requests_or_output_files(self):
        self.assertIsNone(self.run_pipeline(execute=False))
        self.assertEqual(self.calls, [])
        self.assertEqual(list(self.root.iterdir()), [])

    def test_successful_real_extractor_to_gold(self):
        result = self.ledger(self.run_pipeline())
        self.assertEqual(result["status"], "success")
        self.assertEqual(len(self.calls), 10)
        self.assertEqual(result["api_requests_made"], 10)
        self.assertFalse(result["production_approved"])
        self.assertEqual(result["summary"]["bronze_records"], 27)
        self.assertEqual(result["summary"]["accepted_silver_records"], 27)
        self.assertEqual(result["summary"]["gold_daily_summaries"], 10)
        self.assertEqual(result["summary"]["development_eligible_summaries"], 1)
        child = live.read_json(result["processing_run_manifest"])
        self.assertEqual(child["api_requests_made"], 0)
        self.assertEqual(child["source_extraction_run_id"], result["extraction_run_id"])
        self.assertTrue(
            all(s["status"] == "success" for s in result["stages"].values())
        )

    def test_no_data_sensor_retained(self):
        self.no_data_sensor = 1002
        result = self.ledger(self.run_pipeline())
        self.assertEqual(result["extraction_summary"]["no_data_sensors"], 1)
        self.assertEqual(
            result["summary"]["gold_quality_status_counts"]["no_accepted_data"], 1
        )
        self.assertEqual(result["summary"]["gold_daily_summaries"], 10)

    def test_stale_registry_stops_before_api(self):
        self.freshness = "stale"
        with self.assertRaisesRegex(ValueError, "Refresh sensor metadata"):
            self.run_pipeline()
        self.assertEqual(self.calls, [])
        result = self.ledger()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error"]["stage"], "preflight")
        self.assertEqual(result["api_requests_made"], 0)

    def test_incomplete_extraction_stops_before_processing(self):
        self.failure_sensor = 1002
        with patch.object(live, "run_pipeline") as replay:
            with self.assertRaisesRegex(ValueError, "Extraction did not complete"):
                self.run_pipeline()
            replay.assert_not_called()
        result = self.ledger()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error"]["stage"], "extraction")
        self.assertEqual(result["api_requests_made"], 2)
        self.assertEqual(result["extraction_summary"]["failed_sensors"], 1)
        self.assertEqual(result["extraction_summary"]["unprocessed_sensors"], 8)
        self.assertTrue(Path(result["extraction_manifest"]).is_file())
        self.assertIsNone(result["silver_file"])

    def test_interrupted_extraction_stops_before_processing(self):
        self.interrupted_sensor = 1002
        with patch.object(live, "run_pipeline") as replay:
            with self.assertRaises(KeyboardInterrupt):
                self.run_pipeline()
            replay.assert_not_called()
        self.assertEqual(self.ledger()["status"], "interrupted")

    def test_processing_failure_retains_extraction_manifest(self):
        with patch.object(live, "run_pipeline", side_effect=ValueError("test failure")):
            with self.assertRaisesRegex(ValueError, "test failure"):
                self.run_pipeline()
        result = self.ledger()
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["error"]["stage"], "processing")
        self.assertEqual(result["api_requests_made"], 10)
        self.assertTrue(Path(result["extraction_manifest"]).is_file())

    def test_non_development_registry_rejected(self):
        self.registries["registry_type"] = "legacy"
        with self.assertRaisesRegex(ValueError, "development_pilot"):
            self.run_pipeline()
        self.assertEqual(self.calls, [])
        self.assertEqual(self.ledger()["error"]["stage"], "preflight")


if __name__ == "__main__":
    unittest.main()
