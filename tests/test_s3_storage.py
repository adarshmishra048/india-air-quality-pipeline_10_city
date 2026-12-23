"""Unit tests for the development-only S3 storage adapter."""

import base64
import hashlib
import json
import tempfile
import unittest

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

from aws_integration.s3_config import (
    AWSConfigError,
    load_aws_config,
)

from aws_integration.s3_keys import (
    S3KeyBuilder,
    S3KeyError,
)

from aws_integration.s3_storage import (
    S3StorageAdapter,
    S3StorageError,
    PreparedUpload,
    CloudExecutionDisabledError,
    S3ObjectAlreadyExistsError,
)


class SimulatedClientError(Exception):
    """Represent an AWS-style error without requiring boto3."""

    def __init__(self, code, status_code):
        self.response = {
            "Error": {
                "Code": code,
                "Message": f"Simulated error: {code}",
            },
            "ResponseMetadata": {
                "HTTPStatusCode": status_code,
            },
        }

        super().__init__(code)


class S3StorageTests(unittest.TestCase):

    def setUp(self):
        self.adapter = S3StorageAdapter()
        self.builder = S3KeyBuilder()

        self.bucket = "india-air-quality-raw-mock-test"

        self.key = self.builder.measurement_key(
            parameter="pm25",
            measurement_date="2026-12-21",
            city="delhi",
            sensor_id=12234778,
            run_id="20261222T073221908337Z_6a353d9f93f5",
            page_number=1,
        )

        self.body = b"{\n" b'    "results": [{"value": 95.0}]\n' b"}\n"

        self.prepared = self.adapter.prepare_bytes(
            key=self.key,
            body=self.body,
        )

        self.client = Mock()

        self.client.put_object.return_value = {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "ChecksumSHA256": (self.prepared.sha256_base64),
        }

    def simulate(self):
        return self.adapter.simulate_upload(
            self.prepared,
            mock_client=self.client,
            bucket_name=self.bucket,
        )

    def test_original_bytes_preserved(self):
        self.assertIsInstance(
            self.prepared,
            PreparedUpload,
        )

        self.assertEqual(
            self.prepared.body,
            self.body,
        )

    def test_payload_size(self):
        self.assertEqual(
            self.prepared.size_bytes,
            len(self.body),
        )

    def test_sha256_hex(self):
        expected = hashlib.sha256(self.body).hexdigest()

        self.assertEqual(
            self.prepared.sha256_hex,
            expected,
        )

    def test_sha256_base64(self):
        expected = base64.b64encode(hashlib.sha256(self.body).digest()).decode("ascii")

        self.assertEqual(
            self.prepared.sha256_base64,
            expected,
        )

    def test_changed_payload_changes_checksum(self):
        changed = self.adapter.prepare_bytes(
            key=self.key,
            body=b'{"results": [{"value": 96.0}]}',
        )

        self.assertNotEqual(
            self.prepared.sha256_hex,
            changed.sha256_hex,
        )

    def test_invalid_json_rejected(self):
        invalid_bodies = (
            b"",
            b"not json",
            b'{"value":}',
            b'{"value": 95,}',
            b'{"value": NaN}',
            b'{"value": Infinity}',
            b'{"value": -Infinity}',
            b"\xff\xfe",
        )

        for body in invalid_bodies:
            with self.subTest(body=body):
                with self.assertRaises(S3StorageError):
                    self.adapter.prepare_bytes(
                        key=self.key,
                        body=body,
                    )

    def test_invalid_body_types_rejected(self):
        invalid_bodies = (
            None,
            123,
            {},
            [],
            '{"value": 95}',
            bytearray(b'{"value": 95}'),
        )

        for body in invalid_bodies:
            with self.subTest(body=body):
                with self.assertRaises(S3StorageError):
                    self.adapter.prepare_bytes(
                        key=self.key,
                        body=body,
                    )

    def test_prepare_file_preserves_source(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "raw.json"
            path.write_bytes(self.body)

            prepared = self.adapter.prepare_file(
                key=self.key,
                file_path=path,
            )

            self.assertEqual(
                prepared.body,
                self.body,
            )

            self.assertEqual(
                path.read_bytes(),
                self.body,
            )

    def test_missing_source_file_rejected(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "missing.json"

            with self.assertRaises(S3StorageError):
                self.adapter.prepare_file(
                    key=self.key,
                    file_path=path,
                )

    def test_deterministic_json_serialization(self):
        first = self.adapter.prepare_json(
            key=self.key,
            payload={"b": 2, "a": 1},
        )

        second = self.adapter.prepare_json(
            key=self.key,
            payload={"a": 1, "b": 2},
        )

        self.assertEqual(first.body, second.body)

        self.assertEqual(
            first.sha256_hex,
            second.sha256_hex,
        )

    def test_unicode_json_preserved(self):
        payload = {
            "unit": "µg/m³",
            "value": 95.0,
        }

        prepared = self.adapter.prepare_json(
            key=self.key,
            payload=payload,
        )

        self.assertEqual(
            json.loads(prepared.body.decode("utf-8")),
            payload,
        )

        self.assertIn(
            "µg/m³".encode("utf-8"),
            prepared.body,
        )

    def test_invalid_json_payloads_rejected(self):
        invalid_payloads = (
            {"value": float("nan")},
            {"value": float("inf")},
            {"value": float("-inf")},
            {"value": object()},
            {"value": {1, 2, 3}},
        )

        for payload in invalid_payloads:
            with self.subTest(payload=payload):
                with self.assertRaises(S3StorageError):
                    self.adapter.prepare_json(
                        key=self.key,
                        payload=payload,
                    )

    def test_unapproved_prefix_rejected(self):
        keys = (
            "private/file.json",
            "raw/other/file.json",
            "raw/openaq_backup/file.json",
            "metadata_backup/file.json",
        )

        for key in keys:
            with self.subTest(key=key):
                with self.assertRaises(S3StorageError):
                    self.adapter.prepare_bytes(
                        key=key,
                        body=self.body,
                    )

    def test_non_json_extension_rejected(self):
        with self.assertRaises(S3StorageError):
            self.adapter.prepare_bytes(
                key="raw/openaq/file.csv",
                body=self.body,
            )

    def test_unsafe_key_rejected(self):
        keys = (
            "raw/openaq/../file.json",
            "raw/openaq//file.json",
            "/raw/openaq/file.json",
        )

        for key in keys:
            with self.subTest(key=key):
                with self.assertRaises(S3KeyError):
                    self.adapter.prepare_bytes(
                        key=key,
                        body=self.body,
                    )

    def test_metadata_prefix_allowed(self):
        key = self.builder.extraction_manifest_key(
            measurement_date="2026-12-21",
            run_id=("20261222T073221908337Z_6a353d9f93f5"),
        )

        prepared = self.adapter.prepare_json(
            key=key,
            payload={"status": "success"},
        )

        self.assertTrue(prepared.key.startswith("metadata/"))

    def test_dry_run(self):
        result = self.adapter.dry_run(self.prepared)

        self.assertEqual(result["status"], "dry_run")
        self.assertEqual(result["aws_api_requests"], 0)
        self.assertEqual(result["cloud_resources_created"], 0)
        self.assertFalse(result["overwrite_allowed"])

        self.assertEqual(
            result["encryption"],
            "AES256",
        )

        self.assertEqual(
            result["storage_class"],
            "STANDARD",
        )

        self.client.put_object.assert_not_called()

    def test_summary_excludes_payload(self):
        summary = self.prepared.summary()

        self.assertNotIn("body", summary)

        self.assertEqual(
            summary["sha256"],
            self.prepared.sha256_hex,
        )

    def test_tampered_prepared_upload_rejected(self):
        tampered_uploads = (
            replace(
                self.prepared,
                body=b'{"value": 999}',
            ),
            replace(
                self.prepared,
                size_bytes=999,
            ),
            replace(
                self.prepared,
                sha256_hex="incorrect",
            ),
            replace(
                self.prepared,
                sha256_base64="incorrect",
            ),
            replace(
                self.prepared,
                bucket="unexpected-bucket",
            ),
        )

        for prepared in tampered_uploads:
            with self.subTest(prepared=prepared):
                with self.assertRaises(S3StorageError):
                    self.adapter.dry_run(prepared)

    def test_invalid_prepared_type_rejected(self):
        with self.assertRaises(S3StorageError):
            self.adapter.dry_run({})

    def test_put_object_request_parameters(self):
        request = self.adapter.build_put_object_request(
            self.prepared,
            bucket_name=self.bucket,
        )

        expected = {
            "Bucket": self.bucket,
            "Key": self.key,
            "Body": self.body,
            "ContentType": "application/json",
            "ContentLength": len(self.body),
            "StorageClass": "STANDARD",
            "ServerSideEncryption": "AES256",
            "IfNoneMatch": "*",
            "ChecksumAlgorithm": "SHA256",
            "ChecksumSHA256": (self.prepared.sha256_base64),
            "Metadata": {
                "sha256": self.prepared.sha256_hex,
            },
        }

        self.assertEqual(request, expected)

    def test_missing_bucket_rejected(self):
        with self.assertRaises(S3StorageError):
            self.adapter.build_put_object_request(
                self.prepared,
                bucket_name=None,
            )

    def test_invalid_bucket_rejected(self):
        with self.assertRaises(AWSConfigError):
            self.adapter.build_put_object_request(
                self.prepared,
                bucket_name="INVALID_BUCKET",
            )

    def test_configured_bucket_mismatch_rejected(self):
        config = load_aws_config()

        config["s3"]["bucket_name"] = self.bucket

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "aws.json"

            path.write_text(
                json.dumps(config),
                encoding="utf-8",
            )

            adapter = S3StorageAdapter(config_path=path)

            prepared = adapter.prepare_bytes(
                key=self.key,
                body=self.body,
            )

            with self.assertRaises(S3StorageError):
                adapter.build_put_object_request(
                    prepared,
                    bucket_name=("india-air-quality-raw-different-test"),
                )

    def test_successful_simulated_upload(self):
        result = self.simulate()

        self.assertEqual(
            result["status"],
            "simulated_upload",
        )

        self.assertTrue(result["checksum_verified"])
        self.assertFalse(result["overwrite_allowed"])
        self.assertEqual(result["simulated_requests"], 1)
        self.assertEqual(result["aws_api_requests"], 0)

        self.client.put_object.assert_called_once()

        request = self.client.put_object.call_args.kwargs

        self.assertEqual(request["Body"], self.body)
        self.assertEqual(request["IfNoneMatch"], "*")

    def test_duplicate_upload_rejected(self):
        self.client.put_object.side_effect = SimulatedClientError(
            "PreconditionFailed",
            412,
        )

        with self.assertRaises(S3ObjectAlreadyExistsError):
            self.simulate()

        self.client.put_object.assert_called_once()

    def test_concurrent_conflict_rejected(self):
        self.client.put_object.side_effect = SimulatedClientError(
            "ConditionalRequestConflict",
            409,
        )

        with self.assertRaises(S3StorageError):
            self.simulate()

        self.client.put_object.assert_called_once()

    def test_access_denied_rejected(self):
        self.client.put_object.side_effect = SimulatedClientError(
            "AccessDenied",
            403,
        )

        with self.assertRaises(S3StorageError):
            self.simulate()

    def test_network_failures_rejected(self):
        errors = (
            TimeoutError("Simulated timeout"),
            ConnectionError("Simulated connection failure"),
        )

        for error in errors:
            with self.subTest(error=error):
                self.client.reset_mock()
                self.client.put_object.side_effect = error

                with self.assertRaises(S3StorageError):
                    self.simulate()

                self.client.put_object.assert_called_once()

    def test_invalid_response_status_rejected(self):
        for status in (201, 400, 403, 500, None):
            with self.subTest(status=status):
                self.client.put_object.return_value = {
                    "ResponseMetadata": {
                        "HTTPStatusCode": status,
                    },
                    "ChecksumSHA256": (self.prepared.sha256_base64),
                }

                with self.assertRaises(S3StorageError):
                    self.simulate()

    def test_invalid_response_type_rejected(self):
        for response in (None, [], "invalid", 123):
            with self.subTest(response=response):
                self.client.put_object.return_value = response

                with self.assertRaises(S3StorageError):
                    self.simulate()

    def test_missing_checksum_rejected(self):
        self.client.put_object.return_value = {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        }

        with self.assertRaises(S3StorageError):
            self.simulate()

    def test_corrupted_checksum_rejected(self):
        self.client.put_object.return_value = {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "ChecksumSHA256": "incorrect-checksum",
        }

        with self.assertRaises(S3StorageError):
            self.simulate()

    def test_invalid_client_blocked(self):

        class NonMockClient:

            def put_object(self, **kwargs):
                raise AssertionError("Client must never be called.")

        with self.assertRaises(CloudExecutionDisabledError):
            self.adapter.simulate_upload(
                self.prepared,
                mock_client=NonMockClient(),
                bucket_name=self.bucket,
            )

    def test_real_upload_blocked(self):
        with self.assertRaises(CloudExecutionDisabledError):
            self.adapter.upload(self.prepared)

    def test_unsafe_cloud_configuration_rejected(self):
        config = load_aws_config()

        config["safety"]["cloud_execution_enabled"] = True

        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "aws.json"

            path.write_text(
                json.dumps(config),
                encoding="utf-8",
            )

            with self.assertRaises(AWSConfigError):
                S3StorageAdapter(config_path=path)


if __name__ == "__main__":
    unittest.main()
