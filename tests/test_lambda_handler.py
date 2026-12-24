import io
import json
import unittest

from contextlib import redirect_stdout
from copy import deepcopy
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
from unittest.mock import patch, Mock

from aws_integration.lambda_config import (
    LambdaConfigError,
    load_lambda_config,
)

from aws_integration.lambda_event import (
    LambdaEventError,
    validate_lambda_event,
)

from aws_integration.lambda_handler import (
    RUN_ID_PATTERN,
    LambdaSafetyError,
    LambdaContextError,
    LambdaExecutionBudgetError,
    LocalLambdaContext,
    validate_runtime_safety,
    validate_lambda_context,
    validate_execution_time,
    generate_run_id,
    execute_handler,
    lambda_handler,
    read_event_file,
    main,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

SCHEDULED_EVENT_PATH = PROJECT_ROOT / "events" / "scheduled_event.json"

MANUAL_EVENT_PATH = PROJECT_ROOT / "events" / "manual_event.json"


class TestLambdaHandler(unittest.TestCase):

    def setUp(self):

        self.reference_time = datetime(
            2026,
            12,
            24,
            12,
            0,
            tzinfo=timezone.utc,
        )

        self.config = load_lambda_config()

        self.scheduled_event = read_event_file(SCHEDULED_EVENT_PATH)

        self.manual_event = read_event_file(MANUAL_EVENT_PATH)

        self.request = validate_lambda_event(
            self.scheduled_event,
            reference_time=self.reference_time,
        )

        self.context = LocalLambdaContext(
            request_id="local-test",
            remaining_time_ms=300000,
        )

    def execute(
        self,
        event=None,
        context=None,
        **kwargs,
    ):

        return execute_handler(
            event=(self.scheduled_event if event is None else event),
            context=(self.context if context is None else context),
            reference_time=self.reference_time,
            **kwargs,
        )

    def assert_unsafe_config(
        self,
        section,
        field,
        value,
        message,
    ):

        config = deepcopy(self.config)

        config[section][field] = value

        with self.assertRaisesRegex(
            LambdaSafetyError,
            message,
        ):

            validate_runtime_safety(
                config,
                self.request,
            )

    # ==================================================
    # SUCCESSFUL HANDLER EXECUTION - 8 TESTS
    # ==================================================

    def test_valid_scheduled_execution(self):

        response = self.execute()

        self.assertEqual(
            response["status"],
            "simulation_success",
        )

        self.assertEqual(
            response["request"]["extraction_date"],
            "2026-12-23",
        )

        self.assertEqual(
            response["request"]["datetime_from"],
            "2026-12-23T00:00:00Z",
        )

        self.assertEqual(
            response["request"]["datetime_to"],
            "2026-12-24T00:00:00Z",
        )

    def test_valid_manual_execution(self):

        response = self.execute(event=self.manual_event)

        self.assertEqual(
            response["status"],
            "simulation_success",
        )

        self.assertEqual(
            response["request"]["trigger"],
            "manual",
        )

        self.assertEqual(
            response["request"]["extraction_date"],
            "2026-12-21",
        )

    def test_response_environment_and_function(self):

        response = self.execute()

        self.assertEqual(
            response["environment"],
            "development",
        )

        self.assertEqual(
            response["function_name"],
            "india-air-quality-ingestion",
        )

        self.assertEqual(
            response["execution_mode"],
            "simulation",
        )

    def test_ingestion_plan(self):

        plan = self.execute()["ingestion_plan"]

        expected = {
            "source": "openaq",
            "parameter": "pm25",
            "extraction_date": "2026-12-23",
            "datetime_from": "2026-12-23T00:00:00Z",
            "datetime_to": "2026-12-24T00:00:00Z",
            "page_limit": 100,
            "max_sensors": 10,
            "timezone": "UTC",
            "execution_mode": "simulation",
            "registry_loading": "not_implemented",
            "execution_coordination": "not_implemented",
            "openaq_extraction": "not_implemented",
            "s3_storage": "not_implemented",
        }

        self.assertEqual(plan, expected)

    def test_zero_execution_metrics(self):

        metrics = self.execute()["metrics"]

        expected = {
            "sensors_processed": 0,
            "measurements_retrieved": 0,
            "pages_retrieved": 0,
            "openaq_requests_made": 0,
            "aws_requests_made": 0,
            "s3_objects_created": 0,
            "aws_resources_created": 0,
        }

        self.assertEqual(metrics, expected)

    def test_response_safety_flags(self):

        safety = self.execute()["safety"]

        expected = {
            "production_enabled": False,
            "production_approved": False,
            "cloud_execution_enabled": False,
            "live_api_requests_enabled": False,
            "execution_coordination_required": True,
            "execution_coordination_performed": False,
        }

        self.assertEqual(safety, expected)

    def test_response_is_json_serializable(self):

        response = self.execute()

        serialized = json.dumps(
            response,
            allow_nan=False,
        )

        self.assertEqual(
            json.loads(serialized),
            response,
        )

    def test_aws_entry_point_delegates(self):

        expected = {"status": "simulation_success"}

        with patch(
            "aws_integration.lambda_handler.execute_handler",
            return_value=expected,
        ) as mocked_execute:

            result = lambda_handler(
                self.scheduled_event,
                self.context,
            )

        self.assertEqual(result, expected)

        mocked_execute.assert_called_once_with(
            self.scheduled_event,
            self.context,
        )

    # ==================================================
    # RUNTIME SAFETY - 8 TESTS
    # ==================================================

    def test_non_development_environment_rejected(self):

        config = deepcopy(self.config)

        config["environment"] = "production"

        with self.assertRaisesRegex(
            LambdaSafetyError,
            "Only development execution",
        ):

            validate_runtime_safety(
                config,
                self.request,
            )

    def test_production_execution_rejected(self):

        self.assert_unsafe_config(
            "safety",
            "production_enabled",
            True,
            "Production execution is prohibited",
        )

    def test_cloud_execution_rejected(self):

        self.assert_unsafe_config(
            "safety",
            "cloud_execution_enabled",
            True,
            "Cloud execution is prohibited",
        )

    def test_live_api_requests_rejected(self):

        self.assert_unsafe_config(
            "safety",
            "live_api_requests_enabled",
            True,
            "Live API requests are prohibited",
        )

    def test_disabled_coordination_rejected(self):

        self.assert_unsafe_config(
            "safety",
            "require_execution_coordination",
            False,
            "Execution coordination must remain required",
        )

    def test_live_schedule_rejected(self):

        self.assert_unsafe_config(
            "schedule",
            "enabled",
            True,
            "Live scheduling is prohibited",
        )

    def test_live_execution_mode_rejected(self):

        request = replace(
            self.request,
            execution_mode="live",
        )

        with self.assertRaisesRegex(
            LambdaSafetyError,
            "Only simulation execution",
        ):

            validate_runtime_safety(
                self.config,
                request,
            )

    def test_parameter_mismatch_rejected(self):

        request = replace(
            self.request,
            parameter="pm10",
        )

        with self.assertRaisesRegex(
            LambdaSafetyError,
            "Event parameter does not match",
        ):

            validate_runtime_safety(
                self.config,
                request,
            )

    # ==================================================
    # LAMBDA CONTEXT VALIDATION - 7 TESTS
    # ==================================================

    def test_valid_local_context(self):

        self.assertEqual(
            validate_lambda_context(self.context),
            "local-test",
        )

    def test_missing_context_rejected(self):

        with self.assertRaisesRegex(
            LambdaContextError,
            "Lambda context is required",
        ):

            execute_handler(
                self.scheduled_event,
                None,
                reference_time=self.reference_time,
            )

    def test_missing_request_id_rejected(self):

        context = SimpleNamespace(get_remaining_time_in_millis=lambda: 300000)

        with self.assertRaisesRegex(
            LambdaContextError,
            "Invalid Lambda request ID",
        ):

            self.execute(context=context)

    def test_invalid_request_ids_rejected(self):

        for value in (
            "",
            " ",
            "invalid id",
            "invalid/id",
            "invalid\nid",
            "a" * 129,
            123,
            True,
        ):

            with self.subTest(value=value):

                context = LocalLambdaContext(request_id=value)

                with self.assertRaisesRegex(
                    LambdaContextError,
                    "Invalid Lambda request ID",
                ):

                    self.execute(context=context)

    def test_missing_remaining_time_method(self):

        context = SimpleNamespace(aws_request_id="local-test")

        with self.assertRaisesRegex(
            LambdaContextError,
            "must provide",
        ):

            self.execute(context=context)

    def test_non_callable_remaining_time_method(self):

        context = SimpleNamespace(
            aws_request_id="local-test",
            get_remaining_time_in_millis=300000,
        )

        with self.assertRaisesRegex(
            LambdaContextError,
            "must provide",
        ):

            self.execute(context=context)

    def test_remaining_time_method_failure(self):

        context = SimpleNamespace(
            aws_request_id="local-test",
            get_remaining_time_in_millis=Mock(
                side_effect=RuntimeError("Context failure")
            ),
        )

        with self.assertRaisesRegex(
            LambdaContextError,
            "Unable to obtain remaining execution time",
        ):

            self.execute(context=context)

    # ==================================================
    # EXECUTION BUDGET VALIDATION - 8 TESTS
    # ==================================================

    def test_full_execution_budget(self):

        self.assertEqual(
            validate_execution_time(
                self.context,
                self.config,
            ),
            300000,
        )

    def test_exact_minimum_budget(self):

        context = LocalLambdaContext(remaining_time_ms=90000)

        response = self.execute(context=context)

        self.assertEqual(
            response["execution_budget"]["remaining_time_ms"],
            90000,
        )

        self.assertEqual(
            response["status"],
            "simulation_success",
        )

    def test_one_millisecond_below_minimum(self):

        context = LocalLambdaContext(remaining_time_ms=89999)

        with self.assertRaisesRegex(
            LambdaExecutionBudgetError,
            "Insufficient remaining execution time",
        ):

            self.execute(context=context)

    def test_zero_remaining_time(self):

        context = LocalLambdaContext(remaining_time_ms=0)

        with self.assertRaises(LambdaExecutionBudgetError):

            self.execute(context=context)

    def test_negative_remaining_time(self):

        context = LocalLambdaContext(remaining_time_ms=-1)

        with self.assertRaisesRegex(
            LambdaContextError,
            "non-negative integer",
        ):

            self.execute(context=context)

    def test_invalid_remaining_time_types(self):

        for value in (
            None,
            True,
            False,
            "90000",
            90000.0,
            [],
            {},
        ):

            with self.subTest(value=value):

                context = LocalLambdaContext(remaining_time_ms=value)

                with self.assertRaisesRegex(
                    LambdaContextError,
                    "non-negative integer",
                ):

                    self.execute(context=context)

    def test_remaining_time_exceeds_timeout(self):

        context = LocalLambdaContext(remaining_time_ms=300001)

        with self.assertRaisesRegex(
            LambdaContextError,
            "exceeds the configured Lambda timeout",
        ):

            self.execute(context=context)

    def test_execution_budget_response(self):

        budget = self.execute()["execution_budget"]

        self.assertEqual(
            budget,
            {
                "configured_timeout_ms": 300000,
                "remaining_time_ms": 300000,
                "minimum_required_time_ms": 90000,
                "validation_status": "passed",
            },
        )

    # ==================================================
    # EXECUTION IDENTITY - 6 TESTS
    # ==================================================

    def test_execution_key_format(self):

        identity = self.execute()["execution_identity"]

        self.assertEqual(
            identity["execution_key"],
            "openaq:development:pm25:2026-12-23",
        )

    def test_run_id_format(self):

        run_id = generate_run_id()

        self.assertRegex(
            run_id,
            RUN_ID_PATTERN,
        )

        timestamp = run_id.split("_")[0]

        datetime.strptime(
            timestamp,
            "%Y%m%dT%H%M%S%fZ",
        )

    def test_unique_run_ids(self):

        run_ids = {generate_run_id() for _ in range(100)}

        self.assertEqual(
            len(run_ids),
            100,
        )

    def test_request_id_preserved(self):

        identity = self.execute()["execution_identity"]

        self.assertEqual(
            identity["aws_request_id"],
            "local-test",
        )

    def test_retry_and_manual_identity_consistency(self):

        original = self.execute()

        retry = execute_handler(
            self.scheduled_event,
            LocalLambdaContext(request_id="local-retry"),
            reference_time=datetime(
                2026,
                12,
                25,
                3,
                0,
                tzinfo=timezone.utc,
            ),
        )

        manual_event = deepcopy(self.manual_event)

        manual_event["extraction_date"] = "2026-12-23"

        manual = self.execute(
            event=manual_event,
            context=LocalLambdaContext(request_id="local-manual"),
        )

        identities = [
            response["execution_identity"]
            for response in (
                original,
                retry,
                manual,
            )
        ]

        self.assertEqual(
            len({identity["execution_key"] for identity in identities}),
            1,
        )

        self.assertEqual(
            len({identity["run_id"] for identity in identities}),
            3,
        )

        self.assertEqual(
            len({identity["aws_request_id"] for identity in identities}),
            3,
        )

    def test_different_dates_have_different_keys(self):

        scheduled = self.execute()

        manual = self.execute(event=self.manual_event)

        self.assertNotEqual(
            scheduled["execution_identity"]["execution_key"],
            manual["execution_identity"]["execution_key"],
        )

    # ==================================================
    # CONFIGURATION AND EVENT FAILURES - 5 TESTS
    # ==================================================

    def test_missing_configuration_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "missing.json"

            with self.assertRaises(LambdaConfigError):

                self.execute(config_path=path)

    def test_invalid_configuration_json(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_text(
                '{"environment":',
                encoding="utf-8",
            )

            with self.assertRaises(LambdaConfigError):

                self.execute(config_path=path)

    def test_unsafe_configuration_file_rejected(self):

        config = deepcopy(self.config)

        config["safety"]["cloud_execution_enabled"] = True

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_text(
                json.dumps(config),
                encoding="utf-8",
            )

            with self.assertRaises(LambdaConfigError):

                self.execute(config_path=path)

    def test_invalid_event_rejected(self):

        event = deepcopy(self.scheduled_event)

        del event["scheduled_time"]

        with self.assertRaises(LambdaEventError):

            self.execute(event=event)

    def test_live_event_rejected_before_planning(self):

        event = deepcopy(self.scheduled_event)

        event["execution_mode"] = "live"

        with patch(
            "aws_integration.lambda_handler.build_ingestion_plan"
        ) as mocked_plan:

            with self.assertRaises(LambdaEventError):

                self.execute(event=event)

            mocked_plan.assert_not_called()

    # ==================================================
    # LOCAL EVENT FILE VALIDATION - 5 TESTS
    # ==================================================

    def test_valid_event_file(self):

        event = read_event_file(SCHEDULED_EVENT_PATH)

        self.assertEqual(
            event,
            self.scheduled_event,
        )

    def test_missing_event_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "missing.json"

            with self.assertRaisesRegex(
                LambdaEventError,
                "event file not found",
            ):

                read_event_file(path)

    def test_invalid_event_json(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "event.json"

            path.write_text(
                '{"trigger":',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaEventError,
                "Invalid Lambda event JSON",
            ):

                read_event_file(path)

    def test_duplicate_event_json_keys(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "event.json"

            path.write_text(
                '{"trigger":"manual",' '"trigger":"scheduled"}',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaEventError,
                "Duplicate JSON event key",
            ):

                read_event_file(path)

    def test_invalid_event_json_constants(self):

        for constant in (
            "NaN",
            "Infinity",
            "-Infinity",
        ):

            with self.subTest(constant=constant):

                with TemporaryDirectory() as directory:

                    path = Path(directory) / "event.json"

                    path.write_text(
                        '{"value":' + constant + "}",
                        encoding="utf-8",
                    )

                    with self.assertRaisesRegex(
                        LambdaEventError,
                        "Invalid JSON constant",
                    ):

                        read_event_file(path)

    # ==================================================
    # CLI EXECUTION - 3 TESTS
    # ==================================================

    def run_cli(self, arguments):

        output = io.StringIO()

        with patch(
            "sys.argv",
            ["lambda_handler"] + arguments,
        ):

            with patch(
                "aws_integration.lambda_handler.validate_lambda_event",
                side_effect=lambda event, **kwargs: (
                    validate_lambda_event(
                        event,
                        reference_time=self.reference_time,
                    )
                ),
            ):

                with redirect_stdout(output):

                    exit_code = main()

        return exit_code, output.getvalue()

    def test_cli_success(self):

        exit_code, output = self.run_cli(
            [
                "--event",
                str(SCHEDULED_EVENT_PATH),
            ]
        )

        self.assertEqual(exit_code, 0)

        self.assertIn(
            "LAMBDA HANDLER SIMULATION COMPLETED",
            output,
        )

        self.assertIn(
            "Status: simulation_success",
            output,
        )

    def test_cli_insufficient_execution_budget(self):

        exit_code, output = self.run_cli(
            [
                "--event",
                str(SCHEDULED_EVENT_PATH),
                "--remaining-time-ms",
                "60000",
            ]
        )

        self.assertEqual(exit_code, 1)

        self.assertIn(
            "Insufficient remaining execution time",
            output,
        )

    def test_cli_missing_event_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "missing.json"

            exit_code, output = self.run_cli(
                [
                    "--event",
                    str(path),
                ]
            )

            self.assertEqual(exit_code, 1)

            self.assertIn(
                "LAMBDA HANDLER ERROR",
                output,
            )

            self.assertIn(
                "event file not found",
                output,
            )


if __name__ == "__main__":

    unittest.main()
