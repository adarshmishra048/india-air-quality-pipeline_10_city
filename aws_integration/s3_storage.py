"""Prepare safe, immutable S3 JSON uploads in development."""

import base64
import hashlib
import json

from dataclasses import dataclass
from pathlib import Path
from unittest.mock import Mock

from aws_integration.s3_config import (
    load_aws_config,
    validate_bucket_name,
)
from aws_integration.s3_keys import validate_object_key


class S3StorageError(RuntimeError):
    """Raised when storage preparation or upload fails."""


class CloudExecutionDisabledError(S3StorageError):
    """Raised when real cloud execution is attempted."""


class S3ObjectAlreadyExistsError(S3StorageError):
    """Raised when a conditional upload cannot create an object."""


def reject_invalid_json_constant(value):
    """Reject non-standard JSON values such as NaN."""

    raise ValueError(f"Invalid JSON constant: {value}")


@dataclass(frozen=True)
class PreparedUpload:
    """Immutable representation of a prepared JSON upload."""

    bucket: str | None
    key: str
    body: bytes
    size_bytes: int
    sha256_hex: str
    sha256_base64: str

    def summary(self):
        """Return upload metadata without exposing the payload."""

        return {
            "bucket": self.bucket,
            "key": self.key,
            "size_bytes": self.size_bytes,
            "sha256": self.sha256_hex,
        }


class S3StorageAdapter:
    """Prepare and simulate safe S3 JSON uploads."""

    def __init__(self, config_path=None):

        if config_path is None:
            self.config = load_aws_config()
        else:
            self.config = load_aws_config(config_path)

        self.bucket_name = self.config["s3"]["bucket_name"]

        self.storage_class = self.config["s3"]["storage_class"]

        self.encryption = self.config["s3"]["server_side_encryption"]

        self.allowed_prefixes = (
            self.config["s3"]["raw_prefix"] + "/",
            self.config["s3"]["metadata_prefix"] + "/",
        )

    def validate_storage_key(self, key):
        """Restrict uploads to approved project prefixes."""

        key = validate_object_key(key)

        if not key.startswith(self.allowed_prefixes):
            raise S3StorageError("Object key is outside approved storage prefixes.")

        if not key.endswith(".json"):
            raise S3StorageError("Only JSON objects are supported.")

        return key

    def prepare_bytes(self, *, key, body):
        """Validate JSON and preserve the original bytes."""

        key = self.validate_storage_key(key)

        if not isinstance(body, bytes):
            raise S3StorageError("Upload body must be bytes.")

        if not body:
            raise S3StorageError("Upload body cannot be empty.")

        try:
            json.loads(
                body.decode("utf-8"),
                parse_constant=reject_invalid_json_constant,
            )

        except (UnicodeError, ValueError) as error:
            raise S3StorageError(
                "Upload body must contain valid UTF-8 JSON."
            ) from error

        digest = hashlib.sha256(body)

        return PreparedUpload(
            bucket=self.bucket_name,
            key=key,
            body=body,
            size_bytes=len(body),
            sha256_hex=digest.hexdigest(),
            sha256_base64=base64.b64encode(digest.digest()).decode("ascii"),
        )

    def prepare_file(self, *, key, file_path):
        """Read an existing JSON file without modifying it."""

        file_path = Path(file_path)

        try:
            body = file_path.read_bytes()

        except OSError as error:
            raise S3StorageError(f"Unable to read source file: {file_path}") from error

        return self.prepare_bytes(
            key=key,
            body=body,
        )

    def prepare_json(self, *, key, payload):
        """Serialize a Python payload into deterministic JSON."""

        try:
            body = json.dumps(
                payload,
                ensure_ascii=False,
                sort_keys=True,
                separators=(",", ":"),
                allow_nan=False,
            ).encode("utf-8")

        except (TypeError, ValueError, UnicodeError) as error:
            raise S3StorageError(
                "Payload cannot be serialized as valid JSON."
            ) from error

        return self.prepare_bytes(
            key=key,
            body=body,
        )

    def validate_prepared_upload(self, prepared):
        """Revalidate payload integrity before using it."""

        if not isinstance(prepared, PreparedUpload):
            raise S3StorageError("Expected a PreparedUpload instance.")

        expected = self.prepare_bytes(
            key=prepared.key,
            body=prepared.body,
        )

        if prepared != expected:
            raise S3StorageError("Prepared upload integrity validation failed.")

        return prepared

    def dry_run(self, prepared):
        """Return an upload plan without calling AWS."""

        prepared = self.validate_prepared_upload(prepared)

        return {
            **prepared.summary(),
            "status": "dry_run",
            "storage_class": self.storage_class,
            "encryption": self.encryption,
            "content_type": "application/json",
            "overwrite_allowed": False,
            "aws_api_requests": 0,
            "cloud_resources_created": 0,
        }

    def build_put_object_request(
        self,
        prepared,
        *,
        bucket_name,
    ):
        """Construct conditional S3 PutObject parameters."""

        prepared = self.validate_prepared_upload(prepared)

        validate_bucket_name(bucket_name)

        if bucket_name is None:
            raise S3StorageError("A bucket name is required.")

        if self.bucket_name is not None and bucket_name != self.bucket_name:
            raise S3StorageError("Bucket does not match the configuration.")

        return {
            "Bucket": bucket_name,
            "Key": prepared.key,
            "Body": prepared.body,
            "ContentType": "application/json",
            "ContentLength": prepared.size_bytes,
            "StorageClass": self.storage_class,
            "ServerSideEncryption": self.encryption,
            "IfNoneMatch": "*",
            "ChecksumAlgorithm": "SHA256",
            "ChecksumSHA256": prepared.sha256_base64,
            "Metadata": {
                "sha256": prepared.sha256_hex,
            },
        }

    def upload(self, prepared):
        """Block real cloud uploads during development."""

        raise CloudExecutionDisabledError(
            "Real AWS uploads are disabled. " "AWS deployment approval is required."
        )

    def simulate_upload(
        self,
        prepared,
        *,
        mock_client,
        bucket_name,
    ):
        """Exercise S3 request handling using a local mock."""

        if not isinstance(mock_client, Mock):
            raise CloudExecutionDisabledError(
                "Only unittest.mock clients are permitted."
            )

        request = self.build_put_object_request(
            prepared,
            bucket_name=bucket_name,
        )

        try:
            response = mock_client.put_object(**request)

        except Exception as error:

            error_response = getattr(
                error,
                "response",
                {},
            )

            if not isinstance(error_response, dict):
                error_response = {}

            error_code = str(
                error_response.get("Error", {}).get(
                    "Code",
                    "",
                )
            )

            status_code = error_response.get(
                "ResponseMetadata",
                {},
            ).get("HTTPStatusCode")

            if (
                error_code
                in (
                    "PreconditionFailed",
                    "412",
                )
                or status_code == 412
            ):
                raise S3ObjectAlreadyExistsError(
                    f"Object already exists: {prepared.key}"
                ) from error

            raise S3StorageError(f"Simulated upload failed: {prepared.key}") from error

        if not isinstance(response, dict):
            raise S3StorageError("Invalid simulated S3 response.")

        status_code = response.get(
            "ResponseMetadata",
            {},
        ).get("HTTPStatusCode")

        if status_code != 200:
            raise S3StorageError("Simulated upload did not return HTTP 200.")

        returned_checksum = response.get("ChecksumSHA256")

        if returned_checksum != prepared.sha256_base64:
            raise S3StorageError("Simulated S3 checksum verification failed.")

        return {
            **prepared.summary(),
            "bucket": bucket_name,
            "status": "simulated_upload",
            "checksum_verified": True,
            "overwrite_allowed": False,
            "simulated_requests": 1,
            "aws_api_requests": 0,
        }


def main():
    """Demonstrate storage preparation and mock upload."""

    from aws_integration.s3_keys import S3KeyBuilder

    adapter = S3StorageAdapter()
    builder = S3KeyBuilder()

    key = builder.measurement_key(
        parameter="pm25",
        measurement_date="2026-12-21",
        city="delhi",
        sensor_id=12234778,
        run_id="20261222T073221908337Z_6a353d9f93f5",
        page_number=1,
    )

    # Synthetic test data, not a real API response.
    payload = {
        "meta": {
            "found": 1,
            "page": 1,
        },
        "results": [
            {
                "value": 95.0,
                "parameter": {
                    "name": "pm25",
                    "units": "µg/m³",
                },
            }
        ],
    }

    prepared = adapter.prepare_json(
        key=key,
        payload=payload,
    )

    print("=" * 75)
    print("S3 STORAGE ADAPTER - DEVELOPMENT")
    print("=" * 75)

    print("\nDRY RUN")
    print("-" * 75)

    print(
        json.dumps(
            adapter.dry_run(prepared),
            indent=4,
        )
    )

    mock_client = Mock()

    mock_client.put_object.return_value = {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "ChecksumSHA256": prepared.sha256_base64,
    }

    result = adapter.simulate_upload(
        prepared,
        mock_client=mock_client,
        bucket_name="india-air-quality-raw-mock-test",
    )

    print("\nSIMULATED UPLOAD")
    print("-" * 75)
    print(json.dumps(result, indent=4))

    print("\nCONDITIONAL UPLOAD VERIFICATION")
    print("-" * 75)

    request = mock_client.put_object.call_args.kwargs

    assert request["IfNoneMatch"] == "*"
    assert request["ServerSideEncryption"] == "AES256"
    assert request["Body"] == prepared.body
    assert mock_client.put_object.call_count == 1

    print("Conditional write parameters: PASSED")
    print("Encryption parameters: PASSED")
    print("Payload preservation: PASSED")
    print("Simulated checksum verification: PASSED")

    print("\nCLOUD EXECUTION SAFETY")
    print("-" * 75)

    try:
        adapter.upload(prepared)

    except CloudExecutionDisabledError:
        print("Real cloud upload blocked: PASSED")

    else:
        raise AssertionError("Cloud execution safety failed.")

    print("\n" + "=" * 75)
    print("STORAGE ADAPTER DEMONSTRATION COMPLETED")
    print("Simulated S3 requests: 1")
    print("Real AWS API requests: 0")
    print("Cloud resources created: 0")
    print("=" * 75)


if __name__ == "__main__":
    main()
