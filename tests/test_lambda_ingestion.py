import unittest

from copy import deepcopy
from datetime import datetime, timezone
from unittest.mock import Mock, patch

from aws_integration.lambda_config import load_lambda_config
from aws_integration.lambda_event import validate_lambda_event

from aws_integration.lambda_handler import (
    LocalLambdaContext,
    generate_run_id,
    LambdaExecutionBudgetError,
)

from aws_integration.lambda_ingestion import (
    execute_ingestion,
    make_execution_guard,
)

from openaq_measurements import MeasurementExtractionError


class TestLambdaIngestion(unittest.TestCase):

    def setUp(self):

        self.config = load_lambda_config()

        self.reference_time = datetime(
            2026,
            12,
            22,
            8,
            0,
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

        self.context = LocalLambdaContext(
            remaining_time_ms=300000,
        )

        self.run_id = generate_run_id()

        self.session_factory = Mock()
        self.raw_storage_callback = Mock()

        self.cities = [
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
        ]

        self.plan = [
            self.make_plan_item(city, index)
            for index, city in enumerate(
                self.cities,
                start=1,
            )
        ]

        self.registries = {
            "registry_type": "development_pilot",
            "registry_dir": "simulation/registry",
            "manifest": {
                "run_id": self.run_id,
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

        fetch_patch = patch(
            "aws_integration.lambda_ingestion." "fetch_sensor_measurements"
        )

        self.fetch = fetch_patch.start()
        self.addCleanup(fetch_patch.stop)

        self.fetch.return_value = self.make_extraction_result()

        http_patch = patch(
            "requests.sessions.Session.request",
            side_effect=AssertionError("Live HTTP requests are forbidden."),
        )

        self.live_http = http_patch.start()
        self.addCleanup(http_patch.stop)

    def tearDown(self):

        self.live_http.assert_not_called()

        self.session_factory.assert_not_called()
        self.raw_storage_callback.assert_not_called()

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
            "location_name": f"{city.title()} Monitor",
            "city_id": city,
            "production_enabled": False,
        }

        return {
            "city_id": city,
            "city_name": city.title(),
            "location_id": location_id,
            "location_name": location["location_name"],
            "sensor_id": sensor_id,
            "parameter": "pm25",
            "unit": "µg/m³",
            "sensor": sensor,
            "location": location,
        }

    def make_extraction_result(
        self,
        count=2,
        pages=1,
        requests=1,
        reported_total=None,
    ):

        if reported_total is None:
            reported_total = count

        return {
            "measurements": [{"value": 85.0 + index} for index in range(count)],
            "raw_file_paths": [
                f"simulation/page_{page}.json" for page in range(1, pages + 1)
            ],
            "pages_retrieved": pages,
            "pages_validated": pages,
            "api_requests_made": requests,
            "api_reported_total": reported_total,
        }

    def execute(self, **overrides):

        arguments = {
            "config": self.config,
            "request": self.request,
            "context": self.context,
            "run_id": self.run_id,
            "plan": self.plan,
            "registries": self.registries,
            "session_factory": self.session_factory,
            "raw_storage_callback": (self.raw_storage_callback),
        }

        arguments.update(overrides)

        return execute_ingestion(**arguments)

    # ==================================================
    # SUCCESSFUL EXECUTION
    # ==================================================

    def test_successful_ten_city_ingestion(self):

        result = self.execute()
        manifest = result["manifest"]

        self.assertEqual(
            result["status"],
            "simulation_success",
        )

        self.assertIsNone(result["stop_reason"])

        self.assertEqual(manifest["total_sensors"], 10)
        self.assertEqual(manifest["successful_sensors"], 10)
        self.assertEqual(manifest["failed_sensors"], 0)
        self.assertEqual(manifest["unprocessed_sensors"], 0)

        self.assertEqual(manifest["total_measurements"], 20)

        self.assertEqual(manifest["total_pages_retrieved"], 10)

        self.assertEqual(manifest["total_api_requests"], 10)

        self.assertEqual(self.fetch.call_count, 10)

    def test_no_data_sensor(self):

        self.fetch.side_effect = [
            self.make_extraction_result(count=0),
            *[self.make_extraction_result() for _ in range(9)],
        ]

        result = self.execute()
        manifest = result["manifest"]

        self.assertEqual(
            result["status"],
            "simulation_success",
        )

        self.assertEqual(manifest["no_data_sensors"], 1)
        self.assertEqual(manifest["successful_sensors"], 9)
        self.assertEqual(manifest["total_measurements"], 18)

        self.assertEqual(
            manifest["extractions"][0]["status"],
            "no_data",
        )

        self.assertEqual(self.fetch.call_count, 10)

    # ==================================================
    # FAILURE HANDLING
    # ==================================================

    def test_partial_failure_and_fail_fast(self):

        partial_result = self.make_extraction_result(
            count=100,
            pages=1,
            requests=2,
            reported_total=102,
        )

        self.fetch.side_effect = [
            self.make_extraction_result(),
            self.make_extraction_result(),
            MeasurementExtractionError(
                "Simulated page failure.",
                partial_result,
            ),
        ]

        result = self.execute()
        manifest = result["manifest"]

        self.assertEqual(
            result["status"],
            "simulation_failed",
        )

        self.assertIsNotNone(result["stop_reason"])

        self.assertEqual(manifest["total_sensors"], 10)
        self.assertEqual(manifest["successful_sensors"], 2)
        self.assertEqual(manifest["failed_sensors"], 1)
        self.assertEqual(manifest["unprocessed_sensors"], 7)

        self.assertEqual(manifest["successful_measurements"], 4)

        self.assertEqual(manifest["partial_measurements"], 100)

        self.assertEqual(manifest["total_measurements"], 104)

        self.assertEqual(manifest["total_pages_retrieved"], 3)

        records = manifest["extractions"]

        self.assertEqual(records[2]["status"], "failed")
        self.assertEqual(records[2]["measurement_count"], 100)

        for record in records[3:]:

            self.assertEqual(
                record["status"],
                "not_processed",
            )

            self.assertEqual(record["measurement_count"], 0)

            self.assertIsNone(record["started_at"])
            self.assertIsNone(record["completed_at"])

        self.assertEqual(self.fetch.call_count, 3)

    def test_unexpected_exception(self):

        self.fetch.side_effect = RuntimeError("Unexpected extraction error.")

        result = self.execute()
        manifest = result["manifest"]

        self.assertEqual(
            result["status"],
            "simulation_failed",
        )

        self.assertEqual(manifest["failed_sensors"], 1)
        self.assertEqual(manifest["unprocessed_sensors"], 9)

        self.assertEqual(
            manifest["extractions"][0]["error"],
            "RuntimeError",
        )

        self.assertEqual(self.fetch.call_count, 1)

    def test_keyboard_interrupt(self):

        self.fetch.side_effect = KeyboardInterrupt()

        result = self.execute()
        manifest = result["manifest"]

        self.assertEqual(
            result["status"],
            "simulation_failed",
        )

        self.assertEqual(manifest["interrupted_sensors"], 1)

        self.assertEqual(manifest["unprocessed_sensors"], 9)

        self.assertEqual(
            manifest["extractions"][0]["status"],
            "interrupted",
        )

        self.assertEqual(self.fetch.call_count, 1)

    def test_insufficient_execution_budget(self):

        context = LocalLambdaContext(
            remaining_time_ms=60000,
        )

        result = self.execute(context=context)
        manifest = result["manifest"]

        self.assertEqual(
            result["status"],
            "simulation_failed",
        )

        self.assertEqual(manifest["failed_sensors"], 1)
        self.assertEqual(manifest["unprocessed_sensors"], 9)
        self.assertEqual(manifest["total_measurements"], 0)

        self.assertEqual(
            manifest["extractions"][0]["error"],
            "LambdaExecutionBudgetError",
        )

        self.fetch.assert_not_called()

    # ==================================================
    # EXECUTION GUARD
    # ==================================================

    def test_guard_exact_minimum(self):

        context = LocalLambdaContext(
            remaining_time_ms=90000,
        )

        guard = make_execution_guard(
            context,
            self.config,
        )

        guard(90000)

    def test_guard_below_minimum(self):

        context = LocalLambdaContext(
            remaining_time_ms=89999,
        )

        guard = make_execution_guard(
            context,
            self.config,
        )

        with self.assertRaises(LambdaExecutionBudgetError):
            guard(90000)

    def test_guard_required_time_exceeds_remaining(self):

        context = LocalLambdaContext(
            remaining_time_ms=100000,
        )

        guard = make_execution_guard(
            context,
            self.config,
        )

        with self.assertRaises(LambdaExecutionBudgetError):
            guard(120000)

    def test_guard_invalid_required_time(self):

        guard = make_execution_guard(
            self.context,
            self.config,
        )

        for value in (-1, True, 1.5, "90000", None):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):
                    guard(value)

    def test_guard_remaining_time_exceeds_timeout(self):

        context = LocalLambdaContext(
            remaining_time_ms=300001,
        )

        guard = make_execution_guard(
            context,
            self.config,
        )

        with self.assertRaises(ValueError):
            guard(90000)

    # ==================================================
    # SAFETY VALIDATION
    # ==================================================

    def test_duplicate_sensor_rejected(self):

        plan = deepcopy(self.plan)

        plan[1]["sensor_id"] = plan[0]["sensor_id"]

        with self.assertRaisesRegex(
            ValueError,
            "Duplicate sensors",
        ):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    def test_production_sensor_rejected(self):

        plan = deepcopy(self.plan)

        plan[0]["sensor"]["production_enabled"] = True

        with self.assertRaises(ValueError):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    def test_production_location_rejected(self):

        plan = deepcopy(self.plan)

        plan[0]["location"]["production_enabled"] = True

        with self.assertRaises(ValueError):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    def test_disabled_sensor_rejected(self):

        plan = deepcopy(self.plan)

        plan[0]["sensor"]["pipeline_enabled"] = False

        with self.assertRaises(ValueError):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    def test_ineligible_sensor_rejected(self):

        plan = deepcopy(self.plan)

        plan[0]["sensor"]["development_ingestion_eligible"] = False

        with self.assertRaises(ValueError):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    def test_parameter_mismatch_rejected(self):

        plan = deepcopy(self.plan)

        plan[0]["parameter"] = "pm10"

        with self.assertRaises(ValueError):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    def test_invalid_registry_type(self):

        registries = deepcopy(self.registries)

        registries["registry_type"] = "original_config"

        with self.assertRaisesRegex(
            ValueError,
            "Development pilot registry required",
        ):
            self.execute(registries=registries)

        self.fetch.assert_not_called()

    def test_non_mock_session_factory_rejected(self):

        with self.assertRaises(ValueError):
            self.execute(session_factory=lambda: None)

        self.fetch.assert_not_called()

    def test_non_mock_storage_callback_rejected(self):

        with self.assertRaises(ValueError):
            self.execute(raw_storage_callback=lambda *args: "raw.json")

        self.fetch.assert_not_called()

    def test_empty_plan_rejected(self):

        with self.assertRaises(ValueError):
            self.execute(plan=[])

        self.fetch.assert_not_called()

    def test_excessive_sensor_count_rejected(self):

        plan = deepcopy(self.plan)

        plan.append(self.make_plan_item("delhi", 11))

        with self.assertRaises(ValueError):
            self.execute(plan=plan)

        self.fetch.assert_not_called()

    # ==================================================
    # MANIFEST AND EXECUTION METRICS
    # ==================================================

    def test_manifest_run_id_preserved(self):

        result = self.execute()

        self.assertEqual(
            result["manifest"]["run_id"],
            self.run_id,
        )

    def test_execution_metrics(self):

        result = self.execute()

        self.assertEqual(
            result["metrics"],
            {
                "sensors_processed": 10,
                "measurements_retrieved": 20,
                "pages_retrieved": 10,
                "simulated_openaq_request_attempts": 10,
            },
        )

    def test_production_safety_flags(self):

        result = self.execute()

        self.assertEqual(
            result["execution_mode"],
            "simulation",
        )

        self.assertIs(
            result["production_approved"],
            False,
        )

        self.assertIs(
            result["execution_coordination_performed"],
            False,
        )

    def test_extraction_dependencies_forwarded(self):

        self.execute()

        arguments = self.fetch.call_args_list[0].kwargs

        self.assertEqual(
            arguments["sensor_id"],
            self.plan[0]["sensor_id"],
        )

        self.assertEqual(
            arguments["datetime_from"],
            self.request.datetime_from,
        )

        self.assertEqual(
            arguments["datetime_to"],
            self.request.datetime_to,
        )

        self.assertEqual(arguments["limit"], 100)

        self.assertIs(
            arguments["session_factory"],
            self.session_factory,
        )

        self.assertIs(
            arguments["raw_storage_callback"],
            self.raw_storage_callback,
        )

        self.assertTrue(callable(arguments["execution_guard"]))


if __name__ == "__main__":
    unittest.main()
