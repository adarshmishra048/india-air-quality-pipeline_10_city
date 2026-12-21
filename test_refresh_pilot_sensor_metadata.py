import unittest
from datetime import datetime, timezone, timedelta
from unittest.mock import patch
from refresh_pilot_sensor_metadata import refresh_record, refresh_registry, CITIES


class RefreshTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 21, 12, tzinfo=timezone.utc)
        self.location = {"location_id": 1, "location_name": "Test", "city_id": "delhi"}
        self.old = {
            "sensor_id": 2,
            "location_id": 1,
            "city_id": "delhi",
            "parameter_id": 2,
            "parameter": "pm25",
            "unit": "µg/m³",
            "pipeline_enabled": True,
            "production_enabled": False,
            "datetime_last": self.stamp(3),
        }
        self.raw = {
            "id": 2,
            "parameter": {"id": 2, "name": "pm25", "units": "µg/m³"},
            "datetimeFirst": None,
            "datetimeLast": self.stamp(1),
        }

    def stamp(self, hours):
        return {"utc": (self.now - timedelta(hours=hours)).isoformat()}

    def test_refresh_preserves_flags(self):
        result = refresh_record(self.old, self.location, [self.raw], self.now)
        self.assertTrue(result["pipeline_enabled"])
        self.assertFalse(result["production_enabled"])
        self.assertEqual(result["freshness_age_hours"], 1)
        self.assertEqual(self.old["datetime_last"], self.stamp(3))

    def test_missing(self):
        with self.assertRaises(ValueError):
            refresh_record(self.old, self.location, [], self.now)

    def test_duplicate(self):
        with self.assertRaises(ValueError):
            refresh_record(self.old, self.location, [self.raw, self.raw], self.now)

    def test_changed_unit(self):
        self.raw["parameter"]["units"] = "mg/m³"
        with self.assertRaises(ValueError):
            refresh_record(self.old, self.location, [self.raw], self.now)

    def test_regression(self):
        self.raw["datetimeLast"] = self.stamp(4)
        with self.assertRaises(ValueError):
            refresh_record(self.old, self.location, [self.raw], self.now)

    def test_stale(self):
        self.old["datetime_last"] = self.stamp(30)
        self.raw["datetimeLast"] = self.stamp(25)
        with self.assertRaises(ValueError):
            refresh_record(self.old, self.location, [self.raw], self.now)

    @patch("refresh_pilot_sensor_metadata.create_session")
    @patch("refresh_pilot_sensor_metadata.load_registries")
    def test_dry_run(self, load, session):
        load.return_value = {
            "registry_type": "development_pilot",
            "cities": [{"city_id": c} for c in CITIES],
            "sensors": [{}] * 10,
            "locations": [{"location_id": i} for i in range(10)],
        }
        self.assertIsNone(refresh_registry("unused"))
        session.assert_not_called()


if __name__ == "__main__":
    unittest.main()
