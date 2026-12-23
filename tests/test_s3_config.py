"""Unit tests for AWS configuration and safety validation."""

import json
import tempfile
import unittest
from copy import deepcopy
from pathlib import Path

from aws_integration.s3_config import (
    AWSConfigError,
    load_aws_config,
    validate_aws_config,
)


class S3ConfigTests(unittest.TestCase):

    def setUp(self):
        self.config = {
            "environment": "development",
            "region": "ap-south-1",
            "s3": {
                "bucket_name": None,
                "storage_class": "STANDARD",
                "server_side_encryption": "AES256",
                "raw_prefix": "raw/openaq",
                "metadata_prefix": "metadata",
                "allow_overwrite": False,
            },
            "pipeline": {
                "source": "openaq",
                "timezone": "UTC",
                "parameters": ["pm25"],
                "production_enabled": False,
            },
            "safety": {
                "cloud_execution_enabled": False,
            },
        }

    def test_valid_configuration(self):
        result = validate_aws_config(self.config)
        self.assertEqual(result, self.config)

    def test_unset_bucket_name_allowed(self):
        result = validate_aws_config(self.config)
        self.assertIsNone(result["s3"]["bucket_name"])

    def test_valid_bucket_name(self):
        self.config["s3"]["bucket_name"] = "india-air-quality-raw-dev123"

        result = validate_aws_config(self.config)

        self.assertEqual(
            result["s3"]["bucket_name"],
            "india-air-quality-raw-dev123",
        )

    def test_invalid_bucket_names(self):
        invalid_names = [
            "",
            "India-Air-Quality-Raw",
            "india_air_quality_raw",
            "india-air-quality-raw-",
            "india-air-quality-raw-test.s3",
            "india-air-quality-raw-test-s3alias",
            "india-air-quality-raw-" + "a" * 64,
            12345,
            True,
        ]

        for bucket_name in invalid_names:
            with self.subTest(bucket_name=bucket_name):
                config = deepcopy(self.config)
                config["s3"]["bucket_name"] = bucket_name

                with self.assertRaises(AWSConfigError):
                    validate_aws_config(config)

    def test_invalid_region(self):
        self.config["region"] = "us-east-1"

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_production_environment_rejected(self):
        self.config["environment"] = "production"

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_invalid_storage_class(self):
        self.config["s3"]["storage_class"] = "GLACIER"

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_invalid_encryption(self):
        self.config["s3"]["server_side_encryption"] = None

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_overwrite_enabled_rejected(self):
        self.config["s3"]["allow_overwrite"] = True

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_production_enabled_rejected(self):
        self.config["pipeline"]["production_enabled"] = True

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_cloud_execution_enabled_rejected(self):
        self.config["safety"]["cloud_execution_enabled"] = True

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_missing_top_level_fields(self):
        for key in self.config:
            with self.subTest(key=key):
                config = deepcopy(self.config)
                del config[key]

                with self.assertRaises(AWSConfigError):
                    validate_aws_config(config)

    def test_missing_nested_fields(self):
        for section in ("s3", "pipeline", "safety"):
            for key in self.config[section]:
                with self.subTest(section=section, key=key):
                    config = deepcopy(self.config)
                    del config[section][key]

                    with self.assertRaises(AWSConfigError):
                        validate_aws_config(config)

    def test_invalid_nested_objects(self):
        for section in ("s3", "pipeline", "safety"):
            for value in (None, [], "invalid", 123):
                with self.subTest(section=section, value=value):
                    config = deepcopy(self.config)
                    config[section] = value

                    with self.assertRaises(AWSConfigError):
                        validate_aws_config(config)

    def test_invalid_boolean_types(self):
        fields = [
            ("s3", "allow_overwrite"),
            ("pipeline", "production_enabled"),
            ("safety", "cloud_execution_enabled"),
        ]

        for section, key in fields:
            for value in (0, 1, "false", "true", None):
                with self.subTest(
                    section=section,
                    key=key,
                    value=value,
                ):
                    config = deepcopy(self.config)
                    config[section][key] = value

                    with self.assertRaises(AWSConfigError):
                        validate_aws_config(config)

    def test_invalid_timezone(self):
        self.config["pipeline"]["timezone"] = "Asia/Kolkata"

        with self.assertRaises(AWSConfigError):
            validate_aws_config(self.config)

    def test_invalid_parameters(self):
        invalid_parameters = [
            [],
            ["pm10"],
            ["pm25", "pm10"],
            "pm25",
            None,
        ]

        for parameters in invalid_parameters:
            with self.subTest(parameters=parameters):
                config = deepcopy(self.config)
                config["pipeline"]["parameters"] = parameters

                with self.assertRaises(AWSConfigError):
                    validate_aws_config(config)

    def test_invalid_prefixes(self):
        fields = [
            ("raw_prefix", "raw/other"),
            ("metadata_prefix", "../metadata"),
        ]

        for key, value in fields:
            with self.subTest(key=key):
                config = deepcopy(self.config)
                config["s3"][key] = value

                with self.assertRaises(AWSConfigError):
                    validate_aws_config(config)

    def test_invalid_root_object(self):
        for value in (None, [], "invalid", 123):
            with self.subTest(value=value):
                with self.assertRaises(AWSConfigError):
                    validate_aws_config(value)

    def test_load_valid_json_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "aws.json"

            path.write_text(
                json.dumps(self.config),
                encoding="utf-8",
            )

            result = load_aws_config(path)

            self.assertEqual(result, self.config)

    def test_missing_configuration_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "missing.json"

            with self.assertRaises(AWSConfigError):
                load_aws_config(path)

    def test_invalid_json_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "aws.json"

            path.write_text(
                '{"invalid": ',
                encoding="utf-8",
            )

            with self.assertRaises(AWSConfigError):
                load_aws_config(path)

    def test_unsafe_configuration_file(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "aws.json"

            self.config["safety"]["cloud_execution_enabled"] = True

            path.write_text(
                json.dumps(self.config),
                encoding="utf-8",
            )

            with self.assertRaises(AWSConfigError):
                load_aws_config(path)

    def test_default_project_configuration(self):
        result = load_aws_config()

        self.assertEqual(result["environment"], "development")
        self.assertFalse(result["s3"]["allow_overwrite"])
        self.assertFalse(result["pipeline"]["production_enabled"])
        self.assertFalse(result["safety"]["cloud_execution_enabled"])


if __name__ == "__main__":
    unittest.main()
