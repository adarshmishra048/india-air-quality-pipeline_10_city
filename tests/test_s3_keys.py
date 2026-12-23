"""Unit tests for deterministic and validated S3 object keys."""

import json
import tempfile
import unittest
from pathlib import Path

from aws_integration.s3_config import (
    AWSConfigError,
    load_aws_config,
)
from aws_integration.s3_keys import (
    S3KeyBuilder,
    S3KeyError,
    validate_date,
    validate_city,
    validate_parameter,
    validate_sensor_id,
    validate_page_number,
    validate_run_id,
    validate_object_key,
)


class S3KeyTests(unittest.TestCase):

    def setUp(self):
        self.builder = S3KeyBuilder()

        self.run_id = "20261222T073221908337Z_6a353d9f93f5"

        self.second_run_id = "20261222T083221908337Z_abcdef123456"

        self.measurement_args = {
            "parameter": "pm25",
            "measurement_date": "2026-12-21",
            "city": "delhi",
            "sensor_id": 12234778,
            "run_id": self.run_id,
            "page_number": 1,
        }

    def test_measurement_key(self):
        key = self.builder.measurement_key(**self.measurement_args)

        expected = (
            "raw/openaq/measurements/"
            "parameter=pm25/"
            "date=2026-12-21/"
            "city=delhi/"
            "sensor_id=12234778/"
            f"run_id={self.run_id}/"
            "page_0001.json"
        )

        self.assertEqual(key, expected)

    def test_sensor_metadata_key(self):
        key = self.builder.sensor_metadata_key(
            extraction_date="2026-12-22",
            city="delhi",
            sensor_id=12234778,
            run_id=self.run_id,
        )

        expected = (
            "raw/openaq/sensor_metadata/"
            "date=2026-12-22/"
            "city=delhi/"
            "sensor_id=12234778/"
            f"run_id={self.run_id}/"
            "metadata.json"
        )

        self.assertEqual(key, expected)

    def test_extraction_manifest_key(self):
        key = self.builder.extraction_manifest_key(
            measurement_date="2026-12-21",
            run_id=self.run_id,
        )

        expected = (
            "metadata/extraction_manifests/"
            "date=2026-12-21/"
            f"run_id={self.run_id}/"
            "manifest.json"
        )

        self.assertEqual(key, expected)

    def test_daily_run_key(self):
        key = self.builder.daily_run_key(
            measurement_date="2026-12-21",
            run_id=self.run_id,
        )

        expected = (
            "metadata/daily_pipeline_runs/"
            "date=2026-12-21/"
            f"run_id={self.run_id}/"
            "manifest.json"
        )

        self.assertEqual(key, expected)

    def test_registry_snapshot_keys(self):
        filenames = (
            "cities.json",
            "locations.json",
            "sensors.json",
        )

        for filename in filenames:
            with self.subTest(filename=filename):
                key = self.builder.registry_snapshot_key(
                    snapshot_date="2026-12-22",
                    run_id=self.run_id,
                    filename=filename,
                )

                expected = (
                    "metadata/registry_snapshots/"
                    "date=2026-12-22/"
                    f"run_id={self.run_id}/"
                    f"{filename}"
                )

                self.assertEqual(key, expected)

    def test_deterministic_measurement_key(self):
        first = self.builder.measurement_key(**self.measurement_args)

        second = self.builder.measurement_key(**self.measurement_args)

        self.assertEqual(first, second)

    def test_different_pages_generate_different_keys(self):
        first = self.builder.measurement_key(**self.measurement_args)

        args = {
            **self.measurement_args,
            "page_number": 2,
        }

        second = self.builder.measurement_key(**args)

        self.assertNotEqual(first, second)
        self.assertTrue(second.endswith("page_0002.json"))

    def test_page_number_padding(self):
        for page, expected in (
            (1, "page_0001.json"),
            (10, "page_0010.json"),
            (100, "page_0100.json"),
            (1000, "page_1000.json"),
            (10000, "page_10000.json"),
        ):
            with self.subTest(page=page):
                args = {
                    **self.measurement_args,
                    "page_number": page,
                }

                key = self.builder.measurement_key(**args)

                self.assertTrue(key.endswith(expected))

    def test_different_runs_generate_different_keys(self):
        first = self.builder.measurement_key(**self.measurement_args)

        args = {
            **self.measurement_args,
            "run_id": self.second_run_id,
        }

        second = self.builder.measurement_key(**args)

        self.assertNotEqual(first, second)

    def test_different_sensors_generate_different_keys(self):
        first = self.builder.measurement_key(**self.measurement_args)

        args = {
            **self.measurement_args,
            "sensor_id": 12234779,
        }

        second = self.builder.measurement_key(**args)

        self.assertNotEqual(first, second)

    def test_different_dates_generate_different_keys(self):
        first = self.builder.measurement_key(**self.measurement_args)

        args = {
            **self.measurement_args,
            "measurement_date": "2026-12-20",
        }

        second = self.builder.measurement_key(**args)

        self.assertNotEqual(first, second)

    def test_all_ten_cities(self):
        cities = (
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
        )

        keys = set()

        for city in cities:
            with self.subTest(city=city):
                args = {
                    **self.measurement_args,
                    "city": city,
                }

                key = self.builder.measurement_key(**args)

                self.assertIn(f"/city={city}/", key)
                keys.add(key)

        self.assertEqual(len(keys), 10)

    def test_invalid_cities(self):
        invalid_values = (
            "Delhi",
            "bangalore",
            "sultanpur",
            "",
            "../delhi",
            "delhi/mumbai",
            None,
            123,
            [],
        )

        for value in invalid_values:
            with self.subTest(value=value):
                with self.assertRaises(S3KeyError):
                    validate_city(value)

    def test_valid_parameter(self):
        self.assertEqual(
            validate_parameter("pm25"),
            "pm25",
        )

    def test_invalid_parameters(self):
        invalid_values = (
            "pm10",
            "PM25",
            "pm2.5",
            "",
            None,
            [],
            "../pm25",
        )

        for value in invalid_values:
            with self.subTest(value=value):
                with self.assertRaises(S3KeyError):
                    validate_parameter(value)

    def test_valid_dates(self):
        valid_dates = (
            "2026-12-21",
            "2024-02-29",
            "2026-01-01",
            "2026-12-31",
        )

        for value in valid_dates:
            with self.subTest(value=value):
                self.assertEqual(validate_date(value), value)

    def test_invalid_dates(self):
        invalid_dates = (
            "2026-02-29",
            "2026-02-30",
            "2026-13-01",
            "2026-00-01",
            "2026-12-32",
            "2026-1-1",
            "21-12-2026",
            "2026-12-21T00:00:00Z",
            "",
            None,
            20261221,
        )

        for value in invalid_dates:
            with self.subTest(value=value):
                with self.assertRaises(S3KeyError):
                    validate_date(value)

    def test_valid_sensor_id(self):
        self.assertEqual(
            validate_sensor_id(12234778),
            12234778,
        )

    def test_invalid_sensor_ids(self):
        invalid_values = (
            0,
            -1,
            True,
            False,
            123.5,
            "12234778",
            None,
            [],
        )

        for value in invalid_values:
            with self.subTest(value=value):
                with self.assertRaises(S3KeyError):
                    validate_sensor_id(value)

    def test_valid_page_number(self):
        self.assertEqual(validate_page_number(1), 1)
        self.assertEqual(validate_page_number(100), 100)

    def test_invalid_page_numbers(self):
        invalid_values = (
            0,
            -1,
            True,
            False,
            1.5,
            "1",
            None,
            [],
        )

        for value in invalid_values:
            with self.subTest(value=value):
                with self.assertRaises(S3KeyError):
                    validate_page_number(value)

    def test_valid_run_ids(self):
        for value in (self.run_id, self.second_run_id):
            with self.subTest(value=value):
                self.assertEqual(validate_run_id(value), value)

    def test_invalid_run_ids(self):
        invalid_values = (
            "",
            None,
            123,
            "run_123",
            "../run",
            "20261222T073221908337Z",
            "20261222T073221908337Z_123",
            "20261222T073221908337Z_ABCDEFGHIJKL",
            "20261222T073221908337Z_zzzzzzzzzzzz",
            "20261322T073221908337Z_abcdef123456",
            "20261222T253221908337Z_abcdef123456",
            "20260230T073221908337Z_abcdef123456",
        )

        for value in invalid_values:
            with self.subTest(value=value):
                with self.assertRaises(S3KeyError):
                    validate_run_id(value)

    def test_invalid_registry_filenames(self):
        invalid_values = (
            "../sensors.json",
            "config/sensors.json",
            "secrets.json",
            "registry.csv",
            "",
            None,
            [],
        )

        for filename in invalid_values:
            with self.subTest(filename=filename):
                with self.assertRaises(S3KeyError):
                    self.builder.registry_snapshot_key(
                        snapshot_date="2026-12-22",
                        run_id=self.run_id,
                        filename=filename,
                    )

    def test_invalid_object_keys(self):
        invalid_keys = (
            "",
            None,
            123,
            "/raw/file.json",
            "raw/file.json/",
            "raw//file.json",
            "raw/../file.json",
            "raw/./file.json",
            "raw/file name.json",
            "raw/file?.json",
            "raw/file#1.json",
            "raw\\file.json",
            "raw/file\n.json",
        )

        for key in invalid_keys:
            with self.subTest(key=key):
                with self.assertRaises(S3KeyError):
                    validate_object_key(key)

    def test_object_key_length_limit(self):
        valid_key = "a" * 1024
        invalid_key = "a" * 1025

        self.assertEqual(
            validate_object_key(valid_key),
            valid_key,
        )

        with self.assertRaises(S3KeyError):
            validate_object_key(invalid_key)

    def test_invalid_measurement_arguments(self):
        invalid_fields = {
            "parameter": "pm10",
            "measurement_date": "2026-02-30",
            "city": "../delhi",
            "sensor_id": -1,
            "run_id": "invalid",
            "page_number": 0,
        }

        for field, value in invalid_fields.items():
            with self.subTest(field=field):
                args = {
                    **self.measurement_args,
                    field: value,
                }

                with self.assertRaises(S3KeyError):
                    self.builder.measurement_key(**args)

    def test_manifest_namespaces_are_distinct(self):
        extraction = self.builder.extraction_manifest_key(
            measurement_date="2026-12-21",
            run_id=self.run_id,
        )

        daily = self.builder.daily_run_key(
            measurement_date="2026-12-21",
            run_id=self.run_id,
        )

        self.assertNotEqual(extraction, daily)

    def test_unsafe_configuration_rejected(self):
        config = load_aws_config()
        config["safety"]["cloud_execution_enabled"] = True

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "aws.json"

            path.write_text(
                json.dumps(config),
                encoding="utf-8",
            )

            with self.assertRaises(AWSConfigError):
                S3KeyBuilder(config_path=path)

    def test_missing_configuration_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "missing.json"

            with self.assertRaises(AWSConfigError):
                S3KeyBuilder(config_path=path)


if __name__ == "__main__":
    unittest.main()
