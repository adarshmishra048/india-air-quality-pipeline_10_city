import json
import unittest

from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory

from aws_integration.lambda_config import (
    DEFAULT_CONFIG_PATH,
    LambdaConfigError,
    load_lambda_config,
    validate_lambda_config,
    validate_execution_budget,
)


class TestLambdaConfig(unittest.TestCase):

    def setUp(self):

        with DEFAULT_CONFIG_PATH.open(
            "r",
            encoding="utf-8",
        ) as file:

            self.config = json.load(file)

    def assert_invalid_field(
        self,
        section,
        field,
        value,
    ):

        config = deepcopy(self.config)

        config[section][field] = value

        with self.assertRaisesRegex(
            LambdaConfigError,
            rf"lambda\.{section}\.{field}\b",
        ):

            validate_lambda_config(config)

    # ==================================================
    # VALID CONFIGURATION
    # ==================================================

    def test_valid_configuration(self):

        result = validate_lambda_config(self.config)

        self.assertEqual(result, self.config)

    def test_default_configuration_loader(self):

        result = load_lambda_config()

        self.assertEqual(result, self.config)

    def test_custom_configuration_path(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_text(
                json.dumps(self.config),
                encoding="utf-8",
            )

            result = load_lambda_config(path)

            self.assertEqual(result, self.config)

    def test_validated_configuration_is_independent(self):

        result = validate_lambda_config(self.config)

        self.assertIsNot(result, self.config)

        self.assertIsNot(
            result["function"],
            self.config["function"],
        )

        result["function"]["memory_mb"] = 512

        self.assertEqual(
            self.config["function"]["memory_mb"],
            256,
        )

    # ==================================================
    # CONFIGURATION STRUCTURE
    # ==================================================

    def test_invalid_root_type(self):

        with self.assertRaisesRegex(
            LambdaConfigError,
            "must be a JSON object",
        ):

            validate_lambda_config([])

    def test_missing_root_field(self):

        del self.config["environment"]

        with self.assertRaisesRegex(
            LambdaConfigError,
            "missing required fields",
        ):

            validate_lambda_config(self.config)

    def test_unexpected_root_field(self):

        self.config["unexpected"] = True

        with self.assertRaisesRegex(
            LambdaConfigError,
            "unexpected fields",
        ):

            validate_lambda_config(self.config)

    def test_missing_nested_field(self):

        del self.config["function"]["runtime"]

        with self.assertRaisesRegex(
            LambdaConfigError,
            "missing required fields",
        ):

            validate_lambda_config(self.config)

    def test_unexpected_nested_field(self):

        self.config["function"]["unexpected"] = True

        with self.assertRaisesRegex(
            LambdaConfigError,
            "unexpected fields",
        ):

            validate_lambda_config(self.config)

    def test_invalid_nested_object_type(self):

        self.config["function"] = []

        with self.assertRaisesRegex(
            LambdaConfigError,
            "must be a JSON object",
        ):

            validate_lambda_config(self.config)

    # ==================================================
    # FUNCTION CONFIGURATION
    # ==================================================

    def test_invalid_function_name(self):

        self.assert_invalid_field(
            "function",
            "name",
            "incorrect-function",
        )

    def test_unsupported_runtime(self):

        self.assert_invalid_field(
            "function",
            "runtime",
            "nodejs",
        )

    def test_invalid_architecture(self):

        self.assert_invalid_field(
            "function",
            "architecture",
            "unsupported",
        )

    def test_invalid_region(self):

        self.assert_invalid_field(
            "function",
            "region",
            "us-east-1",
        )

    def test_invalid_memory(self):

        for value in (0, -256, 512, "256", True):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    "function",
                    "memory_mb",
                    value,
                )

    def test_invalid_timeout(self):

        for value in (0, -1, 900, "300", False):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    "function",
                    "timeout_seconds",
                    value,
                )

    def test_invalid_ephemeral_storage(self):

        self.assert_invalid_field(
            "function",
            "ephemeral_storage_mb",
            1024,
        )

    # ==================================================
    # SCHEDULE CONFIGURATION
    # ==================================================

    def test_schedule_enabled_rejected(self):

        self.assert_invalid_field(
            "schedule",
            "enabled",
            True,
        )

    def test_invalid_schedule_expression(self):

        self.assert_invalid_field(
            "schedule",
            "expression",
            "rate(1 minute)",
        )

    def test_invalid_schedule_timezone(self):

        self.assert_invalid_field(
            "schedule",
            "timezone",
            "Asia/Kolkata",
        )

    # ==================================================
    # EXTRACTION CONFIGURATION
    # ==================================================

    def test_invalid_extraction_source(self):

        self.assert_invalid_field(
            "extraction",
            "source",
            "unknown",
        )

    def test_invalid_parameter(self):

        self.assert_invalid_field(
            "extraction",
            "parameter",
            "pm10",
        )

    def test_invalid_page_limit(self):

        for value in (0, 101, "100", True):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    "extraction",
                    "page_limit",
                    value,
                )

    def test_invalid_maximum_sensors(self):

        for value in (0, 11, "10", False):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    "extraction",
                    "max_sensors",
                    value,
                )

    def test_invalid_date_policy(self):

        self.assert_invalid_field(
            "extraction",
            "date_policy",
            "current_utc_day",
        )

    def test_invalid_remaining_time(self):

        for value in (
            0,
            -1,
            300000,
            "90000",
            True,
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    "extraction",
                    "minimum_remaining_time_ms",
                    value,
                )

    # ==================================================
    # DEVELOPMENT SAFETY
    # ==================================================

    def test_production_enabled_rejected(self):

        self.assert_invalid_field(
            "safety",
            "production_enabled",
            True,
        )

    def test_cloud_execution_enabled_rejected(self):

        self.assert_invalid_field(
            "safety",
            "cloud_execution_enabled",
            True,
        )

    def test_live_api_requests_enabled_rejected(self):

        self.assert_invalid_field(
            "safety",
            "live_api_requests_enabled",
            True,
        )

    def test_execution_coordination_disabled_rejected(self):

        self.assert_invalid_field(
            "safety",
            "require_execution_coordination",
            False,
        )

    # ==================================================
    # FILE AND JSON VALIDATION
    # ==================================================

    def test_missing_configuration_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "missing.json"

            with self.assertRaisesRegex(
                LambdaConfigError,
                "file not found",
            ):

                load_lambda_config(path)

    def test_invalid_json(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_text(
                '{"environment":',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaConfigError,
                "Invalid Lambda configuration JSON",
            ):

                load_lambda_config(path)

    def test_duplicate_root_json_keys(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_text(
                '{"environment": "development",' '"environment": "production"}',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaConfigError,
                "Duplicate JSON configuration key",
            ):

                load_lambda_config(path)

    def test_duplicate_nested_json_keys(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_text(
                '{"safety": {'
                '"production_enabled": false,'
                '"production_enabled": true}}',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaConfigError,
                "Duplicate JSON configuration key",
            ):

                load_lambda_config(path)

    def test_invalid_json_constants(self):

        for constant in (
            "NaN",
            "Infinity",
            "-Infinity",
        ):

            with self.subTest(constant=constant):

                with TemporaryDirectory() as directory:

                    path = Path(directory) / "lambda.json"

                    path.write_text(
                        '{"value": ' + constant + "}",
                        encoding="utf-8",
                    )

                    with self.assertRaisesRegex(
                        LambdaConfigError,
                        "Invalid JSON constant",
                    ):

                        load_lambda_config(path)

    def test_invalid_utf8_encoding(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "lambda.json"

            path.write_bytes(b"\xff\xfe\xff")

            with self.assertRaisesRegex(
                LambdaConfigError,
                "UTF-8 encoding",
            ):

                load_lambda_config(path)

    def test_directory_instead_of_file(self):

        with TemporaryDirectory() as directory:

            with self.assertRaisesRegex(
                LambdaConfigError,
                "Unable to read Lambda configuration",
            ):

                load_lambda_config(Path(directory))

    # ==================================================
    # EXECUTION BUDGET VALIDATION
    # ==================================================

    def test_valid_execution_budget(self):

        validate_execution_budget(self.config)

    def test_non_positive_timeout(self):

        for value in (0, -1):

            with self.subTest(value=value):

                config = deepcopy(self.config)

                config["function"]["timeout_seconds"] = value

                with self.assertRaisesRegex(
                    LambdaConfigError,
                    "timeout must be positive",
                ):

                    validate_execution_budget(config)

    def test_non_positive_remaining_time(self):

        for value in (0, -1):

            with self.subTest(value=value):

                config = deepcopy(self.config)

                config["extraction"]["minimum_remaining_time_ms"] = value

                with self.assertRaisesRegex(
                    LambdaConfigError,
                    "Minimum remaining execution time",
                ):

                    validate_execution_budget(config)

    def test_remaining_time_exceeds_execution_budget(self):

        for value in (300000, 300001):

            with self.subTest(value=value):

                config = deepcopy(self.config)

                config["extraction"]["minimum_remaining_time_ms"] = value

                with self.assertRaisesRegex(
                    LambdaConfigError,
                    "Minimum remaining execution time",
                ):

                    validate_execution_budget(config)


if __name__ == "__main__":

    unittest.main()
