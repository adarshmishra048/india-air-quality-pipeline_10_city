"""Budget-protected transport for the approved ten-city batch."""

import base64
import gzip
import hashlib
import io
import os
from urllib.parse import quote, urlsplit

import boto3
from botocore.config import Config

from supabase_integration.batch_ingestion import (
    EXPECTED_PLAN_SHA256,
    BatchIngestionError,
    require,
    prepare_batch,
)

from supabase_integration.batch_ingestion_ledger import (
    BatchIngestionLedger,
    ENDPOINT,
    REGION,
    BUCKET,
)

from supabase_integration.s3_config import (
    load_supabase_config,
)

from supabase_integration.batch_reporting import (
    REPORT_PATH,
    build_execution_report,
    write_execution_report,
    utc_now,
)

from notifications.pipeline_control import require_pipeline_unpaused

AUTHORIZATION_ENV = "SUPABASE_BATCH_INGESTION_ENABLED"

CONNECT_TIMEOUT = 10
READ_TIMEOUT = 20
READ_CHUNK_SIZE = 4096


class BatchTransportError(BatchIngestionError):
    """Controlled transport operation failed."""


def validate_authorization(authorized):
    require(
        authorized is True,
        "Explicit batch execution approval required.",
    )

    require(
        os.environ.get(AUTHORIZATION_ENV) == "true",
        "Batch execution environment authorization missing.",
    )


def validate_config(config):
    require(
        config.endpoint == ENDPOINT,
        "Unexpected Supabase endpoint.",
    )

    require(config.region == REGION, "Unexpected region.")
    require(config.bucket == BUCKET, "Unexpected bucket.")

    for field in (
        "allow_overwrite",
        "production_enabled",
        "cloud_read_enabled",
        "cloud_write_enabled",
    ):
        require(
            getattr(config, field) is False,
            f"Unexpected configuration: {field}",
        )


class SingleRequestGuard:
    """Permit one SDK HTTP send for an armed operation."""

    def __init__(self, endpoint, bucket):
        self.endpoint = endpoint
        self.bucket = bucket
        self.expected = None
        self.sent = 0

    def arm(self, method, key):
        require(
            self.expected is None,
            "Previous HTTP allowance remains armed.",
        )

        require(
            method in {"PUT", "GET"},
            "Unsupported HTTP method.",
        )

        encoded_key = quote(key, safe="/")

        self.expected = (
            method,
            f"{self.endpoint}/{self.bucket}/{encoded_key}",
        )

        self.sent = 0

    def check(self, request, **kwargs):
        require(
            self.expected is not None,
            "Unreserved HTTP request blocked.",
        )

        require(
            self.sent == 0,
            "Repeated HTTP request blocked.",
        )

        method, expected_url = self.expected

        require(
            request.method == method,
            "Unexpected HTTP method.",
        )

        actual = urlsplit(request.url)
        expected = urlsplit(expected_url)

        require(
            actual == expected,
            "Unexpected HTTP destination.",
        )

        self.sent += 1

    def disarm(self):
        self.expected = None

    def require_single_send(self):
        require(
            self.sent == 1,
            "Expected exactly one SDK HTTP send.",
        )


def build_client(config, *, authorized=False):
    validate_authorization(authorized)
    validate_config(config)

    client = boto3.client(
        "s3",
        endpoint_url=config.endpoint,
        region_name=config.region,
        aws_access_key_id=config.access_key_id,
        aws_secret_access_key=config.secret_access_key,
        verify=True,
        config=Config(
            signature_version="s3v4",
            connect_timeout=CONNECT_TIMEOUT,
            read_timeout=READ_TIMEOUT,
            retries={
                "total_max_attempts": 1,
                "mode": "standard",
            },
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
            proxies={},
        ),
    )

    guard = SingleRequestGuard(
        config.endpoint,
        config.bucket,
    )

    client.meta.events.register_first(
        "before-send.s3",
        guard.check,
    )

    return client, guard


def object_metadata(prepared):
    return {
        "sha256": prepared.sha256_hex,
        "original-sha256": prepared.original_sha256_hex,
        "original-size-bytes": str(prepared.original_size_bytes),
        "stored-size-bytes": str(prepared.size_bytes),
        "compression": prepared.compression,
    }


def checksum_base64(prepared):
    return base64.b64encode(bytes.fromhex(prepared.sha256_hex)).decode("ascii")


def require_http_success(response):
    require(
        isinstance(response, dict),
        "Invalid provider response.",
    )

    status = response.get("ResponseMetadata", {}).get("HTTPStatusCode")

    require(
        type(status) is int and status == 200,
        "Unexpected provider HTTP status.",
    )


def upload_object(client, guard, ledger, prepared):
    """Reserve and perform one conditional upload."""

    ledger.reserve_upload(
        prepared.key,
        compressed_sha256=prepared.sha256_hex,
        compressed_size_bytes=prepared.size_bytes,
    )

    guard.arm("PUT", prepared.key)

    try:
        response = client.put_object(
            Bucket=BUCKET,
            Key=prepared.key,
            Body=prepared.body,
            ContentType=prepared.content_type,
            ContentLength=prepared.size_bytes,
            IfNoneMatch="*",
            ChecksumAlgorithm="SHA256",
            ChecksumSHA256=checksum_base64(prepared),
            Metadata=object_metadata(prepared),
        )

        guard.require_single_send()
        require_http_success(response)

    finally:
        guard.disarm()

    ledger.confirm_upload(prepared.key)


def read_bounded_body(stream, expected_size):
    """Read no more than the expected size plus one byte."""

    remaining = expected_size + 1
    chunks = []

    while remaining > 0:
        requested = min(
            READ_CHUNK_SIZE,
            remaining,
        )

        chunk = stream.read(requested)

        require(
            isinstance(chunk, bytes),
            "Invalid response body chunk.",
        )

        require(
            len(chunk) <= requested,
            "Response exceeded requested read size.",
        )

        if not chunk:
            break

        chunks.append(chunk)
        remaining -= len(chunk)

    body = b"".join(chunks)

    require(
        len(body) == expected_size,
        "Downloaded size mismatch.",
    )

    return body


def verify_body(prepared, body):
    """Verify compressed and original payload integrity."""

    require(
        len(body) == prepared.size_bytes,
        "Compressed size mismatch.",
    )

    require(
        hashlib.sha256(body).hexdigest() == prepared.sha256_hex,
        "Compressed checksum mismatch.",
    )

    require(
        body == prepared.body,
        "Downloaded compressed bytes differ.",
    )

    with gzip.GzipFile(
        fileobj=io.BytesIO(body),
        mode="rb",
    ) as stream:
        original = stream.read(prepared.original_size_bytes + 1)

    require(
        len(original) == prepared.original_size_bytes,
        "Original size mismatch.",
    )

    require(
        hashlib.sha256(original).hexdigest() == prepared.original_sha256_hex,
        "Original checksum mismatch.",
    )


def download_and_verify(client, guard, ledger, prepared):
    """Reserve one GET and verify its response."""

    ledger.reserve_download(prepared.key)

    guard.arm("GET", prepared.key)

    stream = None

    try:
        response = client.get_object(
            Bucket=BUCKET,
            Key=prepared.key,
        )

        if isinstance(response, dict):
            stream = response.get("Body")

        guard.require_single_send()
        require_http_success(response)

        require(
            stream is not None
            and callable(getattr(stream, "read", None))
            and callable(getattr(stream, "close", None)),
            "Invalid response stream.",
        )

        size = response.get("ContentLength")

        require(
            type(size) is int and size == prepared.size_bytes,
            "Content length mismatch.",
        )

        require(
            response.get("ContentType") == prepared.content_type,
            "Content type mismatch.",
        )

        metadata = response.get("Metadata")

        require(
            isinstance(metadata, dict),
            "Missing object metadata.",
        )

        for key, value in object_metadata(prepared).items():
            require(
                metadata.get(key) == value,
                f"Object metadata mismatch: {key}",
            )

        provider_checksum = response.get("ChecksumSHA256")

        if provider_checksum is not None:
            require(
                provider_checksum == checksum_base64(prepared),
                "Provider checksum mismatch.",
            )

        body = read_bounded_body(
            stream,
            prepared.size_bytes,
        )

        verify_body(prepared, body)

    finally:
        try:
            if stream is not None:
                close = getattr(stream, "close", None)

                if callable(close):
                    close()
        finally:
            guard.disarm()

    ledger.confirm_download(
        prepared.key,
        compressed_sha256=prepared.sha256_hex,
        compressed_size_bytes=prepared.size_bytes,
        original_sha256=prepared.original_sha256_hex,
        original_size_bytes=prepared.original_size_bytes,
    )


def execute_batch(*, authorized=False):
    """Execute the approved batch once and persist its outcome."""

    validate_authorization(authorized)

    # Persistent pipeline pause protection.
    require_pipeline_unpaused()

    plan, prepared_objects = prepare_batch()

    config = load_supabase_config()
    validate_config(config)

    require(
        not REPORT_PATH.exists() and not REPORT_PATH.is_symlink(),
        "Execution report already exists.",
    )

    ledger = BatchIngestionLedger()
    started_at_utc = utc_now()

    ledger.claim(
        expected_plan_sha256=EXPECTED_PLAN_SHA256,
        authorized=True,
    )

    client = None
    snapshot = None
    status = "uncertain"
    failure_code = None
    cleanup_failed = False
    interrupted = False

    stage = "CLIENT_INITIALIZATION_FAILED"

    try:
        client, guard = build_client(
            config,
            authorized=authorized,
        )

        for prepared in prepared_objects:
            stage = "AUTHORIZATION_FAILED"
            validate_authorization(authorized)

            stage = "UPLOAD_FAILED"

            upload_object(
                client,
                guard,
                ledger,
                prepared,
            )

            stage = "AUTHORIZATION_FAILED"
            validate_authorization(authorized)

            stage = "DOWNLOAD_VERIFICATION_FAILED"

            download_and_verify(
                client,
                guard,
                ledger,
                prepared,
            )

        stage = "LEDGER_FINALIZATION_FAILED"

        snapshot = ledger.complete()

        status = "success"

    except BaseException as error:
        interrupted = not isinstance(error, Exception)

        failure_code = "EXECUTION_INTERRUPTED" if interrupted else stage

        try:
            snapshot = ledger.fail()
            status = "failed"

        except Exception:
            status = "uncertain"
            failure_code = "LEDGER_FINALIZATION_FAILED"

            try:
                snapshot = ledger.snapshot()
            except Exception:
                snapshot = None

    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                cleanup_failed = True

    try:
        report = build_execution_report(
            plan=plan,
            snapshot=snapshot,
            started_at_utc=started_at_utc,
            completed_at_utc=utc_now(),
            status=status,
            failure_code=failure_code,
            cleanup_failed=cleanup_failed,
        )

        report_path = write_execution_report(report)

    except Exception:
        raise BatchTransportError(
            "Execution report could not be persisted. "
            "Inspect the persistent ledger before proceeding. "
            "Automatic retry is prohibited."
        ) from None

    if status != "success":
        raise BatchTransportError(
            f"Batch execution stopped: {failure_code}. "
            "Reservations remain consumed. "
            "Execution report persisted. "
            "Automatic retry is prohibited."
        ) from None

    if cleanup_failed:
        raise BatchTransportError(
            "Batch verification completed, but client cleanup failed. "
            "Execution report persisted. "
            "Downstream ingestion is blocked. "
            "Automatic retry is prohibited."
        ) from None

    return {
        "status": "success",
        "execution_mode": "controlled_cloud_batch",
        "plan_sha256": EXPECTED_PLAN_SHA256,
        "extraction_run_id": plan["extraction_run_id"],
        "measurements": plan["total_measurements"],
        "objects_verified": snapshot["verified_objects"],
        "ledger": snapshot,
        "report_path": str(report_path),
        "databricks_ingestion_eligible": True,
        "production_enabled": False,
    }
