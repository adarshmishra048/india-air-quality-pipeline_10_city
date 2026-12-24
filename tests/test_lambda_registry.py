import unittest

from copy import deepcopy
from datetime import datetime, timezone
from unittest.mock import patch

from aws_integration.lambda_config import load_lambda_config
from aws_integration.lambda_event import validate_lambda_event

from aws_integration.lambda_registry import (
    load_ingestion_registry,
    LambdaRegistryError,
    EXPECTED_CITIES,
)


class TestLambdaRegistry(unittest.TestCase):

    def setUp(self):

        self.config = load_lambda_config()

        self.reference_time = datetime(
            2026,
            12,
            22,
            7,
            32,
            45,
            tzinfo=timezone.utc,
        )

        self.request = validate_lambda_event(
            {
                "event_version": "1.0",
                "trigger": "manual",
                "source": "developer",
                "extraction_date": "2026-12-21",
                "parameter": "pm25",
                "execution_mode": "simulation",
            },
            reference_time=self.reference_time,
        )

        self.registry_dir = "simulation/registry"

        self.cities = sorted(EXPECTED_CITIES)

        self.plan = [
            self.make_plan_item(city, index)
            for index, city in enumerate(
                self.cities,
                start=1,
            )
        ]

        self.registries = {
            "registry_type": "development_pilot",
            "registry_dir": self.registry_dir,
            "manifest": {
                "run_id": "simulation-registry",
            },
            "cities": [
                {
                    "city_id": city,
                    "city_name": city.title(),
                }
                for city in self.cities
            ],
            "locations": [item["location"] for item in self.plan],
            "sensors": [item["sensor"] for item in self.plan],
        }

        self.loader = self.start_patch(
            "aws_integration.lambda_registry." "load_registries"
        )

        self.builder = self.start_patch(
            "aws_integration.lambda_registry." "build_extraction_plan"
        )

        self.validator = self.start_patch(
            "aws_integration.lambda_registry." "validate_extraction_plan"
        )

        self.live_http = self.start_patch(
            "requests.sessions.Session.request",
            side_effect=AssertionError("Live HTTP requests are forbidden."),
        )

        self.loader.return_value = self.registries
        self.builder.return_value = self.plan

    def start_patch(self, target, **kwargs):

        patcher = patch(target, **kwargs)

        mocked = patcher.start()

        self.addCleanup(patcher.stop)

        return mocked

    def tearDown(self):

        self.live_http.assert_not_called()

    def make_plan_item(self, city, index):

        sensor_id = 1000 + index
        location_id = 2000 + index

        sensor = {
            "sensor_id": sensor_id,
            "location_id": location_id,
            "city_id": city,
            "parameter": "pm25",
            "unit": "µg/m³",
            "production_enabled": False,
            "pipeline_enabled": True,
            "development_ingestion_eligible": True,
        }

        location = {
            "location_id": location_id,
            "city_id": city,
            "production_enabled": False,
        }

        return {
            "city_id": city,
            "city_name": city.title(),
            "sensor_id": sensor_id,
            "location_id": location_id,
            "location_name": f"{city.title()} Monitor",
            "parameter": "pm25",
            "unit": "µg/m³",
            "sensor": sensor,
            "location": location,
        }

    def execute(self, **overrides):

        arguments = {
            "registry_dir": self.registry_dir,
            "config": self.config,
            "request": self.request,
            "reference_time": self.reference_time,
        }

        arguments.update(overrides)

        return load_ingestion_registry(**arguments)

    # ==================================================
    # SUCCESSFUL VALIDATION
    # ==================================================

    def test_expected_ten_cities(self):

        self.assertEqual(
            EXPECTED_CITIES,
            {
                "delhi",
                "mumbai",
                "kolkata",
                "chennai",
                "bengaluru",
                "hyderabad",
                "lucknow",
                "jaipur",
                "pune",
                "ahmedabad",
            },
        )

    def test_valid_registry(self):

        result = self.execute()

        self.assertEqual(len(result["plan"]), 10)

        self.assertEqual(
            result["registries"],
            self.registries,
        )

        self.assertEqual(
            result["summary"]["validation_status"],
            "passed",
        )

    def test_registry_summary(self):

        summary = self.execute()["summary"]

        self.assertEqual(
            summary["registry_type"],
            "development_pilot",
        )

        self.assertEqual(
            summary["registry_dir"],
            self.registry_dir,
        )

        self.assertEqual(
            summary["registry_run_id"],
            "simulation-registry",
        )

        self.assertEqual(summary["total_cities"], 10)
        self.assertEqual(summary["planned_sensors"], 10)
        self.assertEqual(summary["parameter"], "pm25")

    def test_safety_summary(self):

        summary = self.execute()["summary"]

        self.assertEqual(
            summary["production_enabled_sensors"],
            0,
        )

        self.assertIs(
            summary["production_approved"],
            False,
        )

        self.assertEqual(summary["api_requests_made"], 0)
        self.assertEqual(summary["aws_requests_made"], 0)

    def test_dependencies_called_correctly(self):

        self.execute()

        self.loader.assert_called_once_with(self.registry_dir)

        self.builder.assert_called_once_with(
            self.registries,
            "pm25",
        )

        self.validator.assert_called_once_with(
            self.plan,
            self.registries,
            "pm25",
            self.reference_time,
        )

    def test_reference_time_preserved(self):

        summary = self.execute()["summary"]

        self.assertEqual(
            summary["reference_time"],
            self.reference_time.isoformat(),
        )

    # ==================================================
    # REGISTRY VALIDATION
    # ==================================================

    def test_invalid_registry_type(self):

        self.registries["registry_type"] = "original_config"

        with self.assertRaises(LambdaRegistryError):
            self.execute()

        self.builder.assert_not_called()

    def test_missing_registry_manifest(self):

        self.registries["manifest"] = None

        with self.assertRaises(LambdaRegistryError):
            self.execute()

        self.builder.assert_not_called()

    def test_missing_city(self):

        self.registries["cities"].pop()

        with self.assertRaises(LambdaRegistryError):
            self.execute()

        self.builder.assert_not_called()

    def test_unexpected_city(self):

        self.registries["cities"][0]["city_id"] = "unknown-city"

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_empty_extraction_plan(self):

        self.builder.return_value = []

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_insufficient_sensor_count(self):

        self.builder.return_value = self.plan[:-1]

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_excessive_sensor_count(self):

        plan = deepcopy(self.plan)

        plan.append(self.make_plan_item("delhi", 11))

        self.builder.return_value = plan

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    # ==================================================
    # SAFETY VALIDATION
    # ==================================================

    def test_production_sensor_rejected(self):

        self.plan[0]["sensor"]["production_enabled"] = True

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_production_location_rejected(self):

        self.plan[0]["location"]["production_enabled"] = True

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_ineligible_sensor_rejected(self):

        self.plan[0]["sensor"]["development_ingestion_eligible"] = False

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_unexpected_parameter_rejected(self):

        self.plan[0]["parameter"] = "pm10"

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_unexpected_unit_rejected(self):

        self.plan[0]["unit"] = "mg/m³"

        with self.assertRaises(LambdaRegistryError):
            self.execute()

    def test_naive_reference_time_rejected(self):

        with self.assertRaises(LambdaRegistryError):

            self.execute(reference_time=datetime(2026, 12, 22, 7, 32))

        self.loader.assert_not_called()

    def test_invalid_reference_time_rejected(self):

        with self.assertRaises(LambdaRegistryError):

            self.execute(reference_time="2026-12-22")

        self.loader.assert_not_called()

    # ==================================================
    # DEPENDENCY FAILURE PROPAGATION
    # ==================================================

    def test_registry_loading_failure(self):

        self.loader.side_effect = FileNotFoundError("Registry not found.")

        with self.assertRaises(FileNotFoundError):
            self.execute()

        self.builder.assert_not_called()

    def test_freshness_validation_failure(self):

        self.validator.side_effect = ValueError("Pilot sensor is no longer recent.")

        with self.assertRaisesRegex(
            ValueError,
            "no longer recent",
        ):
            self.execute()

    def test_invalid_configuration_rejected(self):

        config = deepcopy(self.config)

        config["safety"]["cloud_execution_enabled"] = True

        with self.assertRaises(ValueError):
            self.execute(config=config)

        self.loader.assert_not_called()


if __name__ == "__main__":
    unittest.main()
