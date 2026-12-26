"""Controlled Supabase S3 compatibility testing.

This script is independent of production ingestion.
Only synthetic compatibility test objects are permitted.
"""

from datetime import datetime, timezone
from uuid import uuid4

from supabase_integration.s3_config import (
    SupabaseS3Config,
    load_supabase_config,
)

from supabase_integration.s3_keys import (
    SupabaseKeyError,
    validate_object_key,
    validate_run_id,
)

from dataclasses import dataclass, field

import argparse
import os

import boto3

from botocore.config import Config

import base64
import binascii
import hashlib
import hmac

from botocore.exceptions import BotoCoreError, ClientError

# ---------------------------------------------------------
# Integration testing safety limits
# ---------------------------------------------------------

TEST_PREFIX = "metadata/compatibility_tests"

# Object safety limits
MAX_TEST_OBJECT_SIZE_BYTES = 10_000
MAX_TEST_OBJECTS = 5

# Cloud request safety limits
MAX_UPLOAD_ATTEMPTS = 10
MAX_READ_ATTEMPTS = 20
MAX_CLOUD_REQUESTS = 30

# Data transfer safety limits
MAX_TOTAL_UPLOAD_BYTES = 100_000
MAX_TOTAL_DOWNLOAD_BYTES = 200_000

# Destructive operation restrictions
MAX_DELETE_REQUESTS = 0
MAX_AUTOMATIC_RETRIES = 0

# Explicit cloud execution authorization
CLOUD_EXECUTION_FLAG = "--execute-cloud-tests"

CLOUD_EXECUTION_ENV_VAR = "SUPABASE_COMPATIBILITY_TESTS_ENABLED"

CLOUD_EXECUTION_REQUIRED_VALUE = "true"

EXPECTED_REGION = "ap-northeast-1"
EXPECTED_BUCKET = "air-quality-raw"

EXPECTED_ENDPOINT = "https://rardtflenoaiknactbkr.storage.supabase.co" "/storage/v1/s3"


class CompatibilityTestError(RuntimeError):
    """Raised when a compatibility test cannot safely proceed."""


class CompatibilityProviderError(CompatibilityTestError):
    """Sanitized provider operation failure."""

    def __init__(
        self,
        *,
        operation: str,
        category: str,
        http_status: int | None = None,
    ):
        self.operation = operation
        self.category = category
        self.http_status = http_status

        super().__init__(
            f"{operation} failed: {category} " f"(HTTP status: {http_status})."
        )


# ---------------------------------------------------------
# Cloud operation budget enforcement
# ---------------------------------------------------------


@dataclass(slots=True)
class CloudOperationBudget:
    """Track and enforce per-run compatibility test limits."""

    run_id: str

    _object_keys: set[str] = field(
        default_factory=set,
        init=False,
        repr=False,
    )

    _upload_attempts: int = field(default=0, init=False)
    _read_attempts: int = field(default=0, init=False)
    _upload_bytes: int = field(default=0, init=False)
    _reserved_download_bytes: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        try:
            validate_run_id(self.run_id)
        except SupabaseKeyError:
            raise CompatibilityTestError("Invalid operation budget run ID.") from None

    @property
    def total_requests(self) -> int:
        return self._upload_attempts + self._read_attempts

    @property
    def unique_objects(self) -> int:
        return len(self._object_keys)

    def _validate_key(self, key: str) -> None:
        if not isinstance(key, str):
            raise CompatibilityTestError("Invalid budget object key.")

        filename = key.rsplit("/", 1)[-1]

        expected_key = build_test_key(
            run_id=self.run_id,
            filename=filename,
        )

        if key != expected_key:
            raise CompatibilityTestError("Object key is outside the current test run.")

    def _check_request_limit(self) -> None:
        if self.total_requests >= MAX_CLOUD_REQUESTS:
            raise CompatibilityTestError("Total cloud request budget exhausted.")

    def reserve_upload(
        self,
        *,
        key: str,
        body: bytes,
    ) -> None:
        """Reserve budget before attempting an upload."""

        self._validate_key(key)
        validate_test_payload(body)
        self._check_request_limit()

        if self._upload_attempts >= MAX_UPLOAD_ATTEMPTS:
            raise CompatibilityTestError("Upload attempt budget exhausted.")

        if key not in self._object_keys and self.unique_objects >= MAX_TEST_OBJECTS:
            raise CompatibilityTestError("Unique test object budget exhausted.")

        proposed_bytes = self._upload_bytes + len(body)

        if proposed_bytes > MAX_TOTAL_UPLOAD_BYTES:
            raise CompatibilityTestError("Cumulative upload byte budget exceeded.")

        # Update counters only after every check passes.
        self._object_keys.add(key)
        self._upload_attempts += 1
        self._upload_bytes = proposed_bytes

    def reserve_read(
        self,
        *,
        key: str,
        maximum_download_bytes: int,
    ) -> None:
        """Reserve budget before attempting HEAD or GET."""

        self._validate_key(key)
        self._check_request_limit()

        if key not in self._object_keys:
            raise CompatibilityTestError("Read target has no reserved upload attempt.")

        if self._read_attempts >= MAX_READ_ATTEMPTS:
            raise CompatibilityTestError("Read attempt budget exhausted.")

        if (
            type(maximum_download_bytes) is not int
            or maximum_download_bytes < 0
            or maximum_download_bytes > MAX_TEST_OBJECT_SIZE_BYTES + 1
        ):
            raise CompatibilityTestError("Invalid download byte reservation.")

        proposed_bytes = self._reserved_download_bytes + maximum_download_bytes

        if proposed_bytes > MAX_TOTAL_DOWNLOAD_BYTES:
            raise CompatibilityTestError("Cumulative download byte budget exceeded.")

        self._read_attempts += 1
        self._reserved_download_bytes = proposed_bytes

    def reserve_delete(self, *, key: str) -> None:
        """Reject every deletion attempt."""

        raise CompatibilityTestError(
            "Deletion is prohibited during compatibility testing."
        )

    def summary(self) -> dict:
        """Return resource counters without sensitive values."""

        return {
            "run_id": self.run_id,
            "unique_objects": self.unique_objects,
            "maximum_objects": MAX_TEST_OBJECTS,
            "upload_attempts": self._upload_attempts,
            "maximum_upload_attempts": MAX_UPLOAD_ATTEMPTS,
            "read_attempts": self._read_attempts,
            "maximum_read_attempts": MAX_READ_ATTEMPTS,
            "total_requests": self.total_requests,
            "maximum_requests": MAX_CLOUD_REQUESTS,
            "upload_bytes_reserved": self._upload_bytes,
            "maximum_upload_bytes": MAX_TOTAL_UPLOAD_BYTES,
            "download_bytes_reserved": (self._reserved_download_bytes),
            "maximum_download_bytes": MAX_TOTAL_DOWNLOAD_BYTES,
            "deletion_allowed": False,
        }


# ---------------------------------------------------------
# Configuration safety validation
# ---------------------------------------------------------


def validate_test_config(config: SupabaseS3Config) -> None:
    if not isinstance(config, SupabaseS3Config):
        raise CompatibilityTestError("Invalid Supabase configuration.")

    if config.endpoint != EXPECTED_ENDPOINT:
        raise CompatibilityTestError("Unexpected Supabase project endpoint.")

    if config.region != EXPECTED_REGION:
        raise CompatibilityTestError("Unexpected Supabase region.")

    if config.bucket != EXPECTED_BUCKET:
        raise CompatibilityTestError("Unexpected destination bucket.")

    safety_flags = {
        "allow_overwrite": config.allow_overwrite,
        "production_enabled": config.production_enabled,
        "cloud_read_enabled": config.cloud_read_enabled,
        "cloud_write_enabled": config.cloud_write_enabled,
    }

    for name, value in safety_flags.items():
        if value is not False:
            raise CompatibilityTestError(f"Unsafe configuration flag: {name}")

    if MAX_TEST_OBJECT_SIZE_BYTES > config.max_object_size_bytes:
        raise CompatibilityTestError(
            "Test object limit exceeds the configured storage limit."
        )


# ---------------------------------------------------------
# Isolated test object keys
# ---------------------------------------------------------


def generate_test_run_id() -> str:
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    return f"{timestamp}_{uuid4().hex[:12]}"


def build_test_key(
    *,
    run_id: str,
    filename: str,
) -> str:

    allowed_filenames = {
        "metadata_test.json",
        "checksum_test.json",
        "conditional_write_test.json",
        "compression_test.json.gz",
        "combined_test.json.gz",
    }

    if not isinstance(filename, str) or filename not in allowed_filenames:
        raise CompatibilityTestError("Unexpected compatibility test filename.")

    try:
        validate_run_id(run_id)
    except SupabaseKeyError:
        raise CompatibilityTestError("Invalid compatibility test run ID.") from None

    key = f"{TEST_PREFIX}/run_id={run_id}/{filename}"

    validate_object_key(key)

    return key


# ---------------------------------------------------------
# Test payload size validation
# ---------------------------------------------------------


def validate_test_payload(body: bytes) -> None:
    if not isinstance(body, bytes):
        raise CompatibilityTestError("Test payload must contain bytes.")

    if not body:
        raise CompatibilityTestError("Test payload cannot be empty.")

    if len(body) > MAX_TEST_OBJECT_SIZE_BYTES:
        raise CompatibilityTestError("Test payload exceeds the permitted size.")


# ---------------------------------------------------------
# Explicit cloud execution authorization
# ---------------------------------------------------------


def parse_arguments(
    argv: list[str] | None = None,
) -> argparse.Namespace:
    """Parse compatibility testing command-line arguments."""

    parser = argparse.ArgumentParser(
        description="Controlled Supabase S3 compatibility testing.",
        allow_abbrev=False,
    )

    parser.add_argument(
        CLOUD_EXECUTION_FLAG,
        action="store_true",
        default=False,
        help=(
            "Request live compatibility testing. "
            "Requires explicit environment authorization."
        ),
    )

    return parser.parse_args(argv)


def validate_cloud_authorization(
    *,
    execute_cloud_tests: bool,
    environment_value: str | None,
) -> bool:
    """Require both authorization controls for live execution."""

    if type(execute_cloud_tests) is not bool:
        raise CompatibilityTestError("Invalid cloud execution authorization flag.")

    if not execute_cloud_tests:
        return False

    if environment_value != CLOUD_EXECUTION_REQUIRED_VALUE:
        raise CompatibilityTestError(
            "Cloud execution requires explicit " "environment authorization."
        )

    return True


def resolve_cloud_authorization(
    arguments: argparse.Namespace,
) -> bool:
    """Resolve authorization from CLI and environment."""

    if not isinstance(arguments, argparse.Namespace):
        raise CompatibilityTestError("Invalid command-line arguments.")

    return validate_cloud_authorization(
        execute_cloud_tests=getattr(
            arguments,
            "execute_cloud_tests",
            None,
        ),
        environment_value=os.environ.get(CLOUD_EXECUTION_ENV_VAR),
    )


# ---------------------------------------------------------
# Controlled Supabase S3 client construction
# ---------------------------------------------------------


def build_controlled_s3_client(
    *,
    config: SupabaseS3Config,
    arguments: argparse.Namespace,
):
    """Construct an explicitly authorized Supabase S3 client."""

    validate_test_config(config)

    if resolve_cloud_authorization(arguments) is not True:
        raise CompatibilityTestError("Explicit cloud authorization is required.")

    try:
        return boto3.client(
            "s3",
            endpoint_url=config.endpoint,
            region_name=config.region,
            aws_access_key_id=config.access_key_id,
            aws_secret_access_key=config.secret_access_key,
            verify=True,
            config=Config(
                signature_version="s3v4",
                connect_timeout=10,
                read_timeout=20,
                retries={
                    "total_max_attempts": 1,
                    "mode": "standard",
                },
                s3={
                    "addressing_style": "path",
                },
                request_checksum_calculation="when_required",
                response_checksum_validation="when_required",
            ),
        )

    except Exception:
        raise CompatibilityTestError(
            "Unable to construct the controlled S3 client."
        ) from None


# ---------------------------------------------------------
# Budget-protected S3 operations
# ---------------------------------------------------------


class ControlledS3Operations:
    """Restrict compatibility tests to budgeted S3 operations."""

    def __init__(
        self,
        *,
        client,
        config: SupabaseS3Config,
        budget: CloudOperationBudget,
        arguments: argparse.Namespace,
    ):
        validate_test_config(config)

        if not isinstance(budget, CloudOperationBudget):
            raise CompatibilityTestError("Invalid cloud operation budget.")

        if resolve_cloud_authorization(arguments) is not True:
            raise CompatibilityTestError("Explicit cloud authorization is required.")

        self._client = client
        self._config = config
        self._budget = budget
        self._arguments = arguments

    def _require_authorization(self) -> None:
        """Recheck authorization before each operation."""

        validate_test_config(self._config)

        if resolve_cloud_authorization(self._arguments) is not True:
            raise CompatibilityTestError("Cloud operation is not authorized.")

    @staticmethod
    def _validate_checksum(
        *,
        body: bytes,
        checksum_sha256: str,
    ) -> None:
        """Validate a Base64-encoded SHA-256 checksum."""

        validate_test_payload(body)

        if not isinstance(checksum_sha256, str):
            raise CompatibilityTestError("Invalid SHA-256 checksum type.")

        try:
            decoded = base64.b64decode(
                checksum_sha256,
                validate=True,
            )

        except (ValueError, binascii.Error):
            raise CompatibilityTestError("Invalid Base64 SHA-256 checksum.") from None

        if len(decoded) != 32:
            raise CompatibilityTestError("Invalid SHA-256 checksum length.")

        expected = hashlib.sha256(body).digest()

        if not hmac.compare_digest(decoded, expected):
            raise CompatibilityTestError("SHA-256 checksum does not match the payload.")

    @staticmethod
    def _execute_provider_operation(
        *,
        operation: str,
        method,
        request: dict,
    ):
        """Execute one operation with sanitized error handling."""

        try:
            return method(**request)

        except ClientError as error:
            response = error.response

            if not isinstance(response, dict):
                response = {}

            metadata = response.get("ResponseMetadata")

            if not isinstance(metadata, dict):
                metadata = {}

            status = metadata.get("HTTPStatusCode")

            if type(status) is not int or not 100 <= status <= 599:
                status = None

            error_details = response.get("Error")

            if not isinstance(error_details, dict):
                error_details = {}

            code = error_details.get("Code")

            if status == 412:
                category = "precondition_failed"

            elif status == 409:
                category = "conflict"

            elif status in {401, 403}:
                category = "authorization_failed"

            elif status == 404:
                category = "not_found"

            elif code in (
                "BadDigest",
                "InvalidDigest",
                "ChecksumMismatch",
            ):
                category = "checksum_rejected"

            elif status in {400, 405, 501}:
                category = "request_rejected"

            elif status == 429:
                category = "rate_limited"

            elif status is not None and status >= 500:
                category = "provider_failure"

            else:
                category = "provider_error"

            raise CompatibilityProviderError(
                operation=operation,
                category=category,
                http_status=status,
            ) from None

        except (BotoCoreError, OSError):
            raise CompatibilityProviderError(
                operation=operation,
                category="transport_or_sdk_failure",
            ) from None

        except Exception:
            raise CompatibilityProviderError(
                operation=operation,
                category="unexpected_failure",
            ) from None

    def put_object(
        self,
        *,
        key: str,
        body: bytes,
        content_type: str,
        metadata: dict[str, str] | None = None,
        conditional: bool = False,
        checksum_sha256: str | None = None,
    ):
        """Perform a budget-protected synthetic upload."""

        self._require_authorization()

        if not isinstance(content_type, str) or content_type not in {
            "application/json",
            "application/gzip",
        }:
            raise CompatibilityTestError("Unsupported test content type.")

        if type(conditional) is not bool:
            raise CompatibilityTestError("Invalid conditional write setting.")

        if metadata is not None:
            if not isinstance(metadata, dict):
                raise CompatibilityTestError("Invalid object metadata.")

            if any(
                not isinstance(name, str) or not isinstance(value, str)
                for name, value in metadata.items()
            ):
                raise CompatibilityTestError(
                    "Metadata keys and values must be strings."
                )

        if checksum_sha256 is not None:
            self._validate_checksum(
                body=body,
                checksum_sha256=checksum_sha256,
            )

        self._budget.reserve_upload(
            key=key,
            body=body,
        )

        request = {
            "Bucket": self._config.bucket,
            "Key": key,
            "Body": body,
            "ContentType": content_type,
            "ContentLength": len(body),
        }

        if metadata is not None:
            request["Metadata"] = metadata.copy()

        if conditional:
            request["IfNoneMatch"] = "*"

        if checksum_sha256 is not None:
            request["ChecksumAlgorithm"] = "SHA256"
            request["ChecksumSHA256"] = checksum_sha256

        return self._execute_provider_operation(
            operation="PUT",
            method=self._client.put_object,
            request=request,
        )

    def head_object(self, *, key: str):
        """Retrieve object metadata without downloading its body."""

        self._require_authorization()

        self._budget.reserve_read(
            key=key,
            maximum_download_bytes=0,
        )

        return self._execute_provider_operation(
            operation="HEAD",
            method=self._client.head_object,
            request={
                "Bucket": self._config.bucket,
                "Key": key,
            },
        )

    def get_object(self, *, key: str):
        """Retrieve and validate a bounded synthetic test object."""

        self._require_authorization()

        self._budget.reserve_read(
            key=key,
            maximum_download_bytes=(MAX_TEST_OBJECT_SIZE_BYTES + 1),
        )

        response = self._execute_provider_operation(
            operation="GET",
            method=self._client.get_object,
            request={
                "Bucket": self._config.bucket,
                "Key": key,
            },
        )

        if not isinstance(response, dict):
            raise CompatibilityTestError("Invalid download response.")

        stream = response.get("Body")

        if stream is None:
            raise CompatibilityTestError("Download response has no body.")

        if not callable(getattr(stream, "close", None)):
            raise CompatibilityTestError("Invalid download stream cleanup interface.")

        primary_error = None

        try:
            if not callable(getattr(stream, "read", None)):
                raise CompatibilityTestError("Invalid download stream read interface.")

            response_metadata = response.get("ResponseMetadata")

            if not isinstance(response_metadata, dict):
                raise CompatibilityTestError("Invalid download response metadata.")

            status = response_metadata.get("HTTPStatusCode")

            if type(status) is not int or status != 200:
                raise CompatibilityTestError("Unexpected download HTTP status.")

            content_length = response.get("ContentLength")

            if (
                type(content_length) is not int
                or not 0 < content_length <= MAX_TEST_OBJECT_SIZE_BYTES
            ):
                raise CompatibilityTestError("Invalid download content length.")

            chunks = []
            remaining = content_length + 1

            while remaining > 0:
                try:
                    chunk = stream.read(min(4096, remaining))

                except Exception:
                    raise CompatibilityProviderError(
                        operation="GET",
                        category="stream_read_failure",
                    ) from None

                if not isinstance(chunk, bytes):
                    raise CompatibilityTestError("Invalid download body type.")

                if not chunk:
                    break

                if len(chunk) > min(4096, remaining):
                    raise CompatibilityTestError("Download exceeded its read limit.")

                chunks.append(chunk)
                remaining -= len(chunk)

            body = b"".join(chunks)

            validate_test_payload(body)

            if len(body) != content_length:
                raise CompatibilityTestError("Download content length mismatch.")

            result = response.copy()
            result["Body"] = body

        except BaseException as error:
            primary_error = error
            raise

        finally:
            try:
                stream.close()

            except Exception:
                if primary_error is None:
                    raise CompatibilityTestError(
                        "Download stream cleanup failed."
                    ) from None

                primary_error.add_note("Download stream cleanup also failed.")

        return result

    def delete_object(self, *, key: str):
        """Deletion is prohibited."""

        raise CompatibilityTestError(
            "Deletion is prohibited during compatibility testing."
        )

    def summary(self) -> dict:
        """Return current operation budget usage."""

        return self._budget.summary()


# ---------------------------------------------------------
# Local safety verification
# ---------------------------------------------------------


def main() -> None:
    arguments = parse_arguments()

    cloud_authorized = resolve_cloud_authorization(arguments)

    config = load_supabase_config()

    validate_test_config(config)

    if cloud_authorized:
        from scripts.integration.compatibility_runner import (
            run_compatibility_tests,
        )

        from scripts.integration.compatibility_reports import (
            save_compatibility_report,
            CompatibilityReportError,
        )

        report = run_compatibility_tests(
            config=config,
            arguments=arguments,
        )

        print("=" * 65)
        print("SUPABASE COMPATIBILITY EXECUTION REPORT")
        print("=" * 65)

        print(f"Run ID: {report['run_id']}")
        print(f"Provider: {report['provider']}")
        print(f"Execution status: {report['execution_status']}")
        print(f"Failure category: {report['failure_category']}")

        print("-" * 65)
        print("SCENARIO RESULTS")
        print("-" * 65)

        for name, result in report["scenarios"].items():
            print(f"{name}: " f"{result['status'].upper()}")

            if result["error_category"] is not None:
                print(f"  Error category: " f"{result['error_category']}")

            if result["http_status"] is not None:
                print(f"  HTTP status: " f"{result['http_status']}")

        print("-" * 65)
        print("OPERATION BUDGET")
        print("-" * 65)

        for name, value in report["operation_budget"].items():
            print(f"{name}: {value}")

        print("-" * 65)
        print("TELEGRAM NOTIFICATIONS")
        print("-" * 65)

        print(
            "Started notification sent: " f"{report['notifications']['started_sent']}"
        )

        print("Final notification sent: " f"{report['notifications']['final_sent']}")

        try:
            report_path = save_compatibility_report(report)

        except CompatibilityReportError:
            print("Report persistence: FAILED")
            print("Do not automatically rerun cloud testing.")
            raise SystemExit(1) from None

        print("-" * 65)
        print(f"Report saved: {report_path}")
        print("Report persistence: SUCCESS")
        print("=" * 65)

        if report["execution_status"] != "success":
            raise SystemExit(1)

        return

    run_id = generate_test_run_id()

    test_key = build_test_key(
        run_id=run_id,
        filename="metadata_test.json",
    )

    synthetic_payload = b'{"synthetic":true,"test":"compatibility"}'

    validate_test_payload(synthetic_payload)

    print("=" * 65)
    print("SUPABASE COMPATIBILITY TEST SAFETY VALIDATION")
    print("=" * 65)
    print(f"Provider: supabase")
    print(f"Region: {config.region}")
    print(f"Bucket: {config.bucket}")
    print(f"Test prefix: {TEST_PREFIX}")
    print(f"Test run ID: {run_id}")
    print(f"Example object key: {test_key}")
    print(f"Maximum object size: {MAX_TEST_OBJECT_SIZE_BYTES} bytes")
    print(f"Planned maximum test objects: {MAX_TEST_OBJECTS}")
    print(f"Synthetic payload size: {len(synthetic_payload)} bytes")
    print("-" * 65)
    print("Configuration validation: PASSED")
    print("Development safety: PASSED")
    print("Test key validation: PASSED")
    print("Payload validation: PASSED")
    print("Production enabled: False")
    print(f"Cloud execution requested: {arguments.execute_cloud_tests}")
    print(f"Cloud execution authorized: {cloud_authorized}")
    print("Cloud execution implemented: True")
    print("Supabase API requests made: 0")
    print("AWS API requests made: 0")
    print("Objects uploaded: 0")
    print("Objects deleted: 0")
    print("Credential values displayed: 0")
    print("=" * 65)


if __name__ == "__main__":
    main()
