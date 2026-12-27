"""Controlled historical OpenAQ ingestion into Supabase Storage."""

from __future__ import annotations

import os

from collections.abc import Mapping
from pathlib import Path

from supabase_integration.s3_config import SupabaseS3Config

# ============================================================
# PILOT DESTINATION
# ============================================================

EXPECTED_ENDPOINT = "https://rardtflenoaiknactbkr.storage.supabase.co" "/storage/v1/s3"

EXPECTED_REGION = "ap-northeast-1"
EXPECTED_BUCKET = "air-quality-raw"


# ============================================================
# PILOT DATASET
# ============================================================

PILOT_CITY = "delhi"
PILOT_SENSOR_ID = 12234778
PILOT_PARAMETER = "pm25"
PILOT_MEASUREMENT_DATE = "2026-12-15"
PILOT_PAGE_NUMBER = 1
PILOT_MEASUREMENT_COUNT = 88

PILOT_SOURCE_PATH = Path(
    "data/bronze/openaq/measurements/"
    "sensor_id=12234778/"
    "20261220T065832033730Z.json"
)

PILOT_SOURCE_SHA256 = (
    "537c7a782c57511b159516dd5a185acbb" "941b606e16348bdc4f868d80c1cb1ad"
)

PILOT_ORIGINAL_SIZE_BYTES = 59_908


# ============================================================
# EXECUTION LIMITS
# ============================================================

MAX_UPLOAD_OBJECTS = 1
MAX_UPLOAD_ATTEMPTS = 1
MAX_DOWNLOAD_ATTEMPTS = 1
MAX_CLOUD_REQUESTS = 2

MAX_COMPRESSED_SIZE_BYTES = 100_000
MAX_TOTAL_UPLOAD_BYTES = 100_000
MAX_TOTAL_DOWNLOAD_BYTES = 100_001

MAX_DELETE_REQUESTS = 0
MAX_AUTOMATIC_RETRIES = 0

CONNECT_TIMEOUT_SECONDS = 10
READ_TIMEOUT_SECONDS = 20
DOWNLOAD_CHUNK_SIZE_BYTES = 4096


# ============================================================
# EXPLICIT CLOUD AUTHORIZATION
# ============================================================

CLOUD_EXECUTION_FLAG = "--execute-cloud-ingestion"

CLOUD_EXECUTION_ENV_VAR = "SUPABASE_CONTROLLED_INGESTION_ENABLED"

CLOUD_EXECUTION_REQUIRED_VALUE = "true"


# ============================================================
# EXCEPTIONS
# ============================================================


class ControlledIngestionError(RuntimeError):
    """Base exception for controlled ingestion failures."""


class IngestionAuthorizationError(ControlledIngestionError):
    """Raised when cloud execution is not authorized."""


class IngestionSafetyError(ControlledIngestionError):
    """Raised when an ingestion safety restriction is violated."""


class IngestionIntegrityError(ControlledIngestionError):
    """Raised when payload integrity verification fails."""


class IngestionBudgetError(ControlledIngestionError):
    """Raised when an execution budget would be exceeded."""


class IngestionProviderError(ControlledIngestionError):
    """Raised when a cloud provider operation fails."""


# ============================================================
# CONFIGURATION VALIDATION
# ============================================================


def validate_ingestion_config(
    config: SupabaseS3Config,
) -> None:
    """Require the approved pilot destination and safety settings."""

    if not isinstance(config, SupabaseS3Config):
        raise IngestionSafetyError("Invalid Supabase configuration.")

    if config.endpoint != EXPECTED_ENDPOINT:
        raise IngestionSafetyError("Unapproved Supabase endpoint.")

    if config.region != EXPECTED_REGION:
        raise IngestionSafetyError("Unapproved Supabase region.")

    if config.bucket != EXPECTED_BUCKET:
        raise IngestionSafetyError("Unapproved Supabase bucket.")

    safety_flags = {
        "allow_overwrite": config.allow_overwrite,
        "production_enabled": config.production_enabled,
        "cloud_read_enabled": config.cloud_read_enabled,
        "cloud_write_enabled": config.cloud_write_enabled,
    }

    for name, value in safety_flags.items():
        if value is not False:
            raise IngestionSafetyError(f"Unsafe ingestion configuration: {name}.")

    if (
        type(config.max_object_size_bytes) is not int
        or config.max_object_size_bytes < MAX_COMPRESSED_SIZE_BYTES
    ):
        raise IngestionSafetyError(
            "Configured object size limit is incompatible " "with the pilot limit."
        )


# ============================================================
# AUTHORIZATION VALIDATION
# ============================================================


def validate_cloud_authorization(
    *,
    execute_cloud_ingestion: bool,
    environ: Mapping[str, str] | None = None,
) -> bool:
    """Require both CLI and environment authorization."""

    if type(execute_cloud_ingestion) is not bool:
        raise IngestionAuthorizationError("Invalid cloud execution flag.")

    if not execute_cloud_ingestion:
        return False

    if environ is None:
        environ = os.environ

    if not isinstance(environ, Mapping):
        raise IngestionAuthorizationError("Invalid authorization environment.")

    if environ.get(CLOUD_EXECUTION_ENV_VAR) != CLOUD_EXECUTION_REQUIRED_VALUE:
        raise IngestionAuthorizationError(
            "Explicit environment authorization is required."
        )

    return True


# ============================================================
# PILOT PAYLOAD PREPARATION
# ============================================================


def prepare_pilot_upload(
    *,
    config: SupabaseS3Config,
    run_id: str,
):
    """Prepare and validate the approved historical payload."""

    from hmac import compare_digest

    from supabase_integration.s3_keys import (
        build_measurement_key,
    )

    from supabase_integration.s3_storage import (
        SupabaseS3StorageAdapter,
    )

    validate_ingestion_config(config)

    adapter = SupabaseS3StorageAdapter(config=config)

    key = build_measurement_key(
        parameter=PILOT_PARAMETER,
        measurement_date=PILOT_MEASUREMENT_DATE,
        city=PILOT_CITY,
        sensor_id=PILOT_SENSOR_ID,
        run_id=run_id,
        page_number=PILOT_PAGE_NUMBER,
    )

    prepared = adapter.prepare_json_file(
        key=key,
        file_path=PILOT_SOURCE_PATH,
    )

    adapter.validate_prepared_upload(prepared)

    if prepared.bucket != EXPECTED_BUCKET:
        raise IngestionSafetyError("Unexpected destination bucket.")

    if prepared.key != key:
        raise IngestionSafetyError("Unexpected destination key.")

    if prepared.original_size_bytes != PILOT_ORIGINAL_SIZE_BYTES:
        raise IngestionIntegrityError("Historical source size mismatch.")

    if not compare_digest(
        prepared.original_sha256_hex,
        PILOT_SOURCE_SHA256,
    ):
        raise IngestionIntegrityError("Historical source checksum mismatch.")

    if prepared.content_type != "application/gzip":
        raise IngestionIntegrityError("Unexpected payload content type.")

    if prepared.compression != "gzip":
        raise IngestionIntegrityError("GZIP compression is required.")

    if not 0 < prepared.size_bytes <= MAX_COMPRESSED_SIZE_BYTES:
        raise IngestionBudgetError("Compressed payload exceeds the pilot size limit.")

    return prepared


# ============================================================
# CLOUD OPERATION BUDGET
# ============================================================

from dataclasses import dataclass, field


@dataclass(slots=True)
class IngestionOperationBudget:
    """Enforce strict per-run cloud operation limits."""

    expected_key: str

    _upload_attempts: int = field(default=0, init=False)
    _download_attempts: int = field(default=0, init=False)
    _cloud_requests: int = field(default=0, init=False)
    _upload_bytes_reserved: int = field(default=0, init=False)
    _download_bytes_reserved: int = field(default=0, init=False)

    def __post_init__(self) -> None:
        from supabase_integration.s3_keys import validate_object_key

        validate_object_key(self.expected_key)

        expected_prefix = (
            "raw/openaq/measurements/"
            f"parameter={PILOT_PARAMETER}/"
            f"date={PILOT_MEASUREMENT_DATE}/"
            f"city={PILOT_CITY}/"
            f"sensor_id={PILOT_SENSOR_ID}/"
            "run_id="
        )

        if not self.expected_key.startswith(expected_prefix):
            raise IngestionSafetyError("Unexpected pilot object namespace.")

        if not self.expected_key.endswith("/page_0001.json.gz"):
            raise IngestionSafetyError("Unexpected pilot object filename.")

    def _validate_key(self, key: str) -> None:
        """Restrict operations to the approved object."""

        if key != self.expected_key:
            raise IngestionSafetyError("Operation attempted on an unapproved object.")

    def _check_request_budget(self) -> None:
        """Prevent excessive cloud requests."""

        if self._cloud_requests >= MAX_CLOUD_REQUESTS:
            raise IngestionBudgetError("Cloud request budget exhausted.")

    def reserve_upload(
        self,
        *,
        key: str,
        body: bytes,
    ) -> None:
        """Reserve upload capacity before contacting Supabase."""

        self._validate_key(key)

        if type(body) is not bytes:
            raise IngestionSafetyError("Upload body must be bytes.")

        size = len(body)

        if not 0 < size <= MAX_COMPRESSED_SIZE_BYTES:
            raise IngestionBudgetError("Invalid upload payload size.")

        if self._upload_attempts >= MAX_UPLOAD_ATTEMPTS:
            raise IngestionBudgetError("Upload attempt budget exhausted.")

        if self._upload_attempts >= MAX_UPLOAD_OBJECTS:
            raise IngestionBudgetError("Upload object budget exhausted.")

        self._check_request_budget()

        if self._upload_bytes_reserved + size > MAX_TOTAL_UPLOAD_BYTES:
            raise IngestionBudgetError("Upload byte budget exhausted.")

        self._upload_attempts += 1
        self._cloud_requests += 1
        self._upload_bytes_reserved += size

    def reserve_download(
        self,
        *,
        key: str,
        maximum_download_bytes: int,
    ) -> None:
        """Reserve bounded download capacity."""

        self._validate_key(key)

        if self._upload_attempts != 1:
            raise IngestionSafetyError("Download requires a prior upload attempt.")

        if (
            type(maximum_download_bytes) is not int
            or not 0 < maximum_download_bytes <= MAX_COMPRESSED_SIZE_BYTES + 1
        ):
            raise IngestionBudgetError("Invalid download reservation size.")

        if self._download_attempts >= MAX_DOWNLOAD_ATTEMPTS:
            raise IngestionBudgetError("Download attempt budget exhausted.")

        self._check_request_budget()

        if (
            self._download_bytes_reserved + maximum_download_bytes
            > MAX_TOTAL_DOWNLOAD_BYTES
        ):
            raise IngestionBudgetError("Download byte budget exhausted.")

        self._download_attempts += 1
        self._cloud_requests += 1
        self._download_bytes_reserved += maximum_download_bytes

    def reserve_delete(self, *, key: str) -> None:
        """Prohibit all object deletion requests."""

        raise IngestionSafetyError("Object deletion is prohibited.")

    def summary(self) -> dict:
        """Return current operation budget usage."""

        return {
            "upload_attempts": self._upload_attempts,
            "download_attempts": self._download_attempts,
            "cloud_requests_reserved": self._cloud_requests,
            "upload_bytes_reserved": self._upload_bytes_reserved,
            "download_bytes_reserved": self._download_bytes_reserved,
            "delete_requests": 0,
            "maximum_upload_attempts": MAX_UPLOAD_ATTEMPTS,
            "maximum_download_attempts": MAX_DOWNLOAD_ATTEMPTS,
            "maximum_cloud_requests": MAX_CLOUD_REQUESTS,
            "maximum_upload_bytes": MAX_TOTAL_UPLOAD_BYTES,
            "maximum_download_bytes": MAX_TOTAL_DOWNLOAD_BYTES,
            "maximum_automatic_retries": MAX_AUTOMATIC_RETRIES,
        }


# ============================================================
# CONTROLLED S3 CLIENT
# ============================================================


def build_controlled_s3_client(
    *,
    config: SupabaseS3Config,
    execute_cloud_ingestion: bool,
):
    """Construct an explicitly authorized Supabase S3 client."""

    validate_ingestion_config(config)

    if (
        validate_cloud_authorization(
            execute_cloud_ingestion=execute_cloud_ingestion,
        )
        is not True
    ):
        raise IngestionAuthorizationError(
            "Explicit cloud ingestion authorization is required."
        )

    try:
        import boto3

        from botocore.config import Config

        return boto3.client(
            "s3",
            endpoint_url=config.endpoint,
            region_name=config.region,
            aws_access_key_id=config.access_key_id,
            aws_secret_access_key=config.secret_access_key,
            verify=True,
            config=Config(
                signature_version="s3v4",
                connect_timeout=CONNECT_TIMEOUT_SECONDS,
                read_timeout=READ_TIMEOUT_SECONDS,
                retries={
                    "total_max_attempts": (MAX_AUTOMATIC_RETRIES + 1),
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
        raise IngestionProviderError(
            "Unable to construct the controlled S3 client."
        ) from None


# ============================================================
# CONTROLLED CONDITIONAL UPLOAD
# ============================================================


def upload_pilot_object(
    *,
    config: SupabaseS3Config,
    client,
    prepared,
    budget: IngestionOperationBudget,
    execute_cloud_ingestion: bool,
) -> dict:
    """Upload one approved historical object without overwriting."""

    import base64

    from hmac import compare_digest

    from botocore.exceptions import ClientError

    from supabase_integration.s3_storage import (
        SupabaseS3StorageAdapter,
    )

    # --------------------------------------------------------
    # Validate configuration and authorization
    # --------------------------------------------------------

    validate_ingestion_config(config)

    if (
        validate_cloud_authorization(
            execute_cloud_ingestion=execute_cloud_ingestion,
        )
        is not True
    ):
        raise IngestionAuthorizationError("Cloud upload is not authorized.")

    if not isinstance(budget, IngestionOperationBudget):
        raise IngestionSafetyError("Invalid ingestion operation budget.")

    # --------------------------------------------------------
    # Revalidate the prepared payload
    # --------------------------------------------------------

    adapter = SupabaseS3StorageAdapter(config=config)

    adapter.validate_prepared_upload(prepared)

    if prepared.bucket != EXPECTED_BUCKET:
        raise IngestionSafetyError("Unexpected upload bucket.")

    if prepared.key != budget.expected_key:
        raise IngestionSafetyError("Unexpected upload key.")

    if prepared.original_size_bytes != PILOT_ORIGINAL_SIZE_BYTES:
        raise IngestionIntegrityError("Original payload size mismatch.")

    if not compare_digest(
        prepared.original_sha256_hex,
        PILOT_SOURCE_SHA256,
    ):
        raise IngestionIntegrityError("Original payload checksum mismatch.")

    if prepared.content_type != "application/gzip" or prepared.compression != "gzip":
        raise IngestionIntegrityError("GZIP payload is required.")

    # --------------------------------------------------------
    # Prepare checksum and metadata
    # --------------------------------------------------------

    checksum_base64 = base64.b64encode(bytes.fromhex(prepared.sha256_hex)).decode(
        "ascii"
    )

    metadata = {
        "sha256": prepared.sha256_hex,
        "original-sha256": prepared.original_sha256_hex,
        "original-size-bytes": str(prepared.original_size_bytes),
        "stored-size-bytes": str(prepared.size_bytes),
        "compression": prepared.compression,
    }

    request = {
        "Bucket": EXPECTED_BUCKET,
        "Key": prepared.key,
        "Body": prepared.body,
        "ContentType": prepared.content_type,
        "ContentLength": prepared.size_bytes,
        "IfNoneMatch": "*",
        "ChecksumAlgorithm": "SHA256",
        "ChecksumSHA256": checksum_base64,
        "Metadata": metadata,
    }

    # --------------------------------------------------------
    # Reserve budget before cloud execution
    # --------------------------------------------------------

    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    # --------------------------------------------------------
    # Execute one conditional upload
    # --------------------------------------------------------

    try:
        response = client.put_object(**request)

    except ClientError as error:
        provider_response = error.response

        if not isinstance(provider_response, dict):
            provider_response = {}

        response_metadata = provider_response.get("ResponseMetadata")

        if not isinstance(response_metadata, dict):
            response_metadata = {}

        status = response_metadata.get("HTTPStatusCode")

        if type(status) is int and status == 412:
            raise IngestionProviderError(
                "Conditional upload rejected: " "object already exists."
            ) from None

        if type(status) is int and status == 409:
            raise IngestionProviderError(
                "Conditional upload conflict. " "Upload outcome requires review."
            ) from None

        if type(status) is int and status in (401, 403):
            raise IngestionProviderError(
                "Cloud upload authentication or " "authorization failed."
            ) from None

        raise IngestionProviderError(
            "Cloud upload failed. " "Upload outcome may be unknown."
        ) from None

    except Exception:
        raise IngestionProviderError(
            "Cloud upload failed. " "Upload outcome may be unknown."
        ) from None

    # --------------------------------------------------------
    # Validate provider response
    # --------------------------------------------------------

    if not isinstance(response, dict):
        raise IngestionProviderError(
            "Invalid upload response. " "Upload outcome may be unknown."
        )

    response_metadata = response.get("ResponseMetadata")

    if not isinstance(response_metadata, dict):
        raise IngestionProviderError(
            "Missing upload response metadata. " "Upload outcome may be unknown."
        )

    status = response_metadata.get("HTTPStatusCode")

    if type(status) is not int or status != 200:
        raise IngestionProviderError(
            "Unexpected upload HTTP status. " "Upload outcome may be unknown."
        )

    # --------------------------------------------------------
    # Return sanitized upload summary
    # --------------------------------------------------------

    return {
        "status": "uploaded_unverified",
        "bucket": EXPECTED_BUCKET,
        "key": prepared.key,
        "http_status": status,
        "size_bytes": prepared.size_bytes,
        "original_size_bytes": prepared.original_size_bytes,
        "sha256_hex": prepared.sha256_hex,
        "original_sha256_hex": prepared.original_sha256_hex,
        "conditional_write": True,
        "checksum_algorithm": "SHA256",
        "integrity_verified": False,
        "budget": budget.summary(),
    }


# ============================================================
# CONTROLLED BOUNDED DOWNLOAD
# ============================================================


def download_pilot_object(
    *,
    config: SupabaseS3Config,
    client,
    prepared,
    budget: IngestionOperationBudget,
    execute_cloud_ingestion: bool,
) -> dict:
    """Download one approved object within strict byte limits."""

    from supabase_integration.s3_storage import (
        SupabaseS3StorageAdapter,
    )

    # --------------------------------------------------------
    # Validate configuration and authorization
    # --------------------------------------------------------

    validate_ingestion_config(config)

    if (
        validate_cloud_authorization(
            execute_cloud_ingestion=execute_cloud_ingestion,
        )
        is not True
    ):
        raise IngestionAuthorizationError("Cloud download is not authorized.")

    if not isinstance(budget, IngestionOperationBudget):
        raise IngestionSafetyError("Invalid ingestion operation budget.")

    adapter = SupabaseS3StorageAdapter(config=config)
    adapter.validate_prepared_upload(prepared)

    if prepared.bucket != EXPECTED_BUCKET:
        raise IngestionSafetyError("Unexpected download bucket.")

    if prepared.key != budget.expected_key:
        raise IngestionSafetyError("Unexpected download key.")

    expected_size = prepared.size_bytes

    if not 0 < expected_size <= MAX_COMPRESSED_SIZE_BYTES:
        raise IngestionBudgetError("Invalid expected download size.")

    # --------------------------------------------------------
    # Reserve download budget
    # --------------------------------------------------------

    budget.reserve_download(
        key=prepared.key,
        maximum_download_bytes=expected_size + 1,
    )

    # --------------------------------------------------------
    # Execute one download request
    # --------------------------------------------------------

    try:
        response = client.get_object(
            Bucket=EXPECTED_BUCKET,
            Key=prepared.key,
        )

    except Exception:
        raise IngestionProviderError(
            "Cloud download failed. " "Uploaded object remains unverified."
        ) from None

    if not isinstance(response, dict):
        raise IngestionProviderError("Invalid download response.")

    stream = response.get("Body")

    if stream is None:
        raise IngestionProviderError("Download response has no body.")

    if not callable(getattr(stream, "close", None)):
        raise IngestionProviderError("Invalid download stream cleanup interface.")

    primary_error = None

    try:
        # ----------------------------------------------------
        # Validate response metadata
        # ----------------------------------------------------

        if not callable(getattr(stream, "read", None)):
            raise IngestionProviderError("Invalid download stream read interface.")

        response_metadata = response.get("ResponseMetadata")

        if not isinstance(response_metadata, dict):
            raise IngestionProviderError("Invalid download response metadata.")

        status = response_metadata.get("HTTPStatusCode")

        if type(status) is not int or status != 200:
            raise IngestionProviderError("Unexpected download HTTP status.")

        content_length = response.get("ContentLength")

        if type(content_length) is not int or content_length != expected_size:
            raise IngestionIntegrityError("Downloaded content length mismatch.")

        if response.get("ContentType") != "application/gzip":
            raise IngestionIntegrityError("Unexpected downloaded content type.")

        # ----------------------------------------------------
        # Read the object within a strict byte limit
        # ----------------------------------------------------

        chunks = []
        remaining = expected_size + 1

        while remaining > 0:
            read_size = min(
                DOWNLOAD_CHUNK_SIZE_BYTES,
                remaining,
            )

            try:
                chunk = stream.read(read_size)

            except Exception:
                raise IngestionProviderError("Download stream read failed.") from None

            if type(chunk) is not bytes:
                raise IngestionIntegrityError("Invalid downloaded body type.")

            if len(chunk) > read_size:
                raise IngestionBudgetError("Download exceeded its read limit.")

            if not chunk:
                break

            chunks.append(chunk)
            remaining -= len(chunk)

        body = b"".join(chunks)

        # ----------------------------------------------------
        # Validate downloaded byte count
        # ----------------------------------------------------

        if len(body) != expected_size:
            raise IngestionIntegrityError("Downloaded payload size mismatch.")

        metadata = response.get("Metadata")

        if not isinstance(metadata, dict):
            raise IngestionIntegrityError("Missing downloaded object metadata.")

        result = {
            "status": "downloaded_unverified",
            "bucket": EXPECTED_BUCKET,
            "key": prepared.key,
            "http_status": status,
            "content_type": "application/gzip",
            "size_bytes": len(body),
            "body": body,
            "metadata": metadata.copy(),
            "integrity_verified": False,
            "budget": budget.summary(),
        }

    except BaseException as error:
        primary_error = error
        raise

    finally:
        # ----------------------------------------------------
        # Always close the download stream
        # ----------------------------------------------------

        try:
            stream.close()

        except Exception:
            if primary_error is None:
                raise IngestionProviderError(
                    "Download stream cleanup failed."
                ) from None

            primary_error.add_note("Download stream cleanup also failed.")

    return result


# ============================================================
# END-TO-END INTEGRITY VERIFICATION
# ============================================================


def verify_pilot_download(
    *,
    prepared,
    downloaded: dict,
) -> dict:
    """Verify the downloaded object against the approved source."""

    import gzip
    import hashlib
    import io
    import json

    from hmac import compare_digest

    # --------------------------------------------------------
    # Validate download result
    # --------------------------------------------------------

    if not isinstance(downloaded, dict):
        raise IngestionIntegrityError("Invalid download result.")

    if downloaded.get("status") != "downloaded_unverified":
        raise IngestionIntegrityError("Unexpected download status.")

    if downloaded.get("bucket") != EXPECTED_BUCKET:
        raise IngestionIntegrityError("Downloaded bucket mismatch.")

    if downloaded.get("key") != prepared.key:
        raise IngestionIntegrityError("Downloaded object key mismatch.")

    if downloaded.get("content_type") != "application/gzip":
        raise IngestionIntegrityError("Downloaded content type mismatch.")

    body = downloaded.get("body")

    if type(body) is not bytes:
        raise IngestionIntegrityError("Downloaded body must be bytes.")

    if len(body) == 0:
        raise IngestionIntegrityError("Downloaded body is empty.")

    if len(body) > MAX_COMPRESSED_SIZE_BYTES:
        raise IngestionBudgetError("Downloaded body exceeds the pilot size limit.")

    if len(body) != prepared.size_bytes or downloaded.get("size_bytes") != len(body):
        raise IngestionIntegrityError("Downloaded compressed size mismatch.")

    # --------------------------------------------------------
    # Verify compressed SHA-256
    # --------------------------------------------------------

    compressed_sha256 = hashlib.sha256(body).hexdigest()

    if not compare_digest(
        compressed_sha256,
        prepared.sha256_hex,
    ):
        raise IngestionIntegrityError("Compressed SHA-256 checksum mismatch.")

    if not compare_digest(body, prepared.body):
        raise IngestionIntegrityError(
            "Downloaded compressed bytes differ " "from the prepared payload."
        )

    # --------------------------------------------------------
    # Verify object metadata
    # --------------------------------------------------------

    metadata = downloaded.get("metadata")

    if not isinstance(metadata, dict):
        raise IngestionIntegrityError("Invalid downloaded object metadata.")

    expected_metadata = {
        "sha256": prepared.sha256_hex,
        "original-sha256": PILOT_SOURCE_SHA256,
        "original-size-bytes": str(PILOT_ORIGINAL_SIZE_BYTES),
        "stored-size-bytes": str(prepared.size_bytes),
        "compression": "gzip",
    }

    for name, expected_value in expected_metadata.items():
        actual_value = metadata.get(name)

        if type(actual_value) is not str or actual_value != expected_value:
            raise IngestionIntegrityError(f"Object metadata mismatch: {name}.")

    # --------------------------------------------------------
    # Perform bounded GZIP decompression
    # --------------------------------------------------------

    try:
        with gzip.GzipFile(
            fileobj=io.BytesIO(body),
            mode="rb",
        ) as stream:
            original_body = stream.read(PILOT_ORIGINAL_SIZE_BYTES + 1)

    except Exception:
        raise IngestionIntegrityError("Downloaded GZIP decompression failed.") from None

    if len(original_body) != PILOT_ORIGINAL_SIZE_BYTES:
        raise IngestionIntegrityError("Decompressed source size mismatch.")

    # --------------------------------------------------------
    # Verify original source SHA-256
    # --------------------------------------------------------

    original_sha256 = hashlib.sha256(original_body).hexdigest()

    if not compare_digest(
        original_sha256,
        PILOT_SOURCE_SHA256,
    ):
        raise IngestionIntegrityError("Original source SHA-256 checksum mismatch.")

    if not compare_digest(
        original_sha256,
        prepared.original_sha256_hex,
    ):
        raise IngestionIntegrityError("Prepared original checksum mismatch.")

    # --------------------------------------------------------
    # Verify restored JSON structure
    # --------------------------------------------------------

    try:
        payload = json.loads(original_body)

    except (ValueError, UnicodeError):
        raise IngestionIntegrityError("Restored payload is not valid JSON.") from None

    if not isinstance(payload, dict):
        raise IngestionIntegrityError("Unexpected restored JSON structure.")

    meta = payload.get("meta")
    records = payload.get("results")

    if not isinstance(meta, dict):
        raise IngestionIntegrityError("Missing restored pagination metadata.")

    if not isinstance(records, list):
        raise IngestionIntegrityError("Missing restored measurement records.")

    if len(records) != PILOT_MEASUREMENT_COUNT:
        raise IngestionIntegrityError("Restored measurement count mismatch.")

    if (
        meta.get("page") != PILOT_PAGE_NUMBER
        or meta.get("limit") != 100
        or meta.get("found") != PILOT_MEASUREMENT_COUNT
    ):
        raise IngestionIntegrityError("Restored pagination metadata mismatch.")

    # --------------------------------------------------------
    # Return verified ingestion summary
    # --------------------------------------------------------

    return {
        "status": "verified",
        "bucket": EXPECTED_BUCKET,
        "key": prepared.key,
        "city": PILOT_CITY,
        "sensor_id": PILOT_SENSOR_ID,
        "parameter": PILOT_PARAMETER,
        "measurement_date": PILOT_MEASUREMENT_DATE,
        "measurement_count": len(records),
        "compressed_size_bytes": len(body),
        "original_size_bytes": len(original_body),
        "compressed_sha256_hex": compressed_sha256,
        "original_sha256_hex": original_sha256,
        "compressed_checksum_verified": True,
        "compressed_bytes_verified": True,
        "original_checksum_verified": True,
        "metadata_verified": True,
        "decompression_verified": True,
        "json_verified": True,
        "measurement_count_verified": True,
        "pagination_verified": True,
        "integrity_verified": True,
    }


# ============================================================
# PERSISTENT BUDGET CONSISTENCY
# ============================================================


def validate_persistent_budget_consistency() -> None:
    """Ensure persistent and in-memory safety limits agree."""

    from supabase_integration import ingestion_ledger

    expected_budget = {
        "pilot_executions": 1,
        "upload_attempts": MAX_UPLOAD_ATTEMPTS,
        "download_attempts": MAX_DOWNLOAD_ATTEMPTS,
        "cloud_requests": MAX_CLOUD_REQUESTS,
        "upload_bytes": MAX_TOTAL_UPLOAD_BYTES,
        "download_bytes": MAX_TOTAL_DOWNLOAD_BYTES,
        "delete_requests": MAX_DELETE_REQUESTS,
        "automatic_retries": MAX_AUTOMATIC_RETRIES,
    }

    reserved_budget = ingestion_ledger.build_reserved_budget()

    if reserved_budget != expected_budget:
        raise IngestionSafetyError(
            "Persistent and in-memory ingestion budgets disagree."
        )

    if MAX_UPLOAD_OBJECTS != 1:
        raise IngestionSafetyError("The pilot must permit exactly one upload object.")

    if MAX_COMPRESSED_SIZE_BYTES > MAX_TOTAL_UPLOAD_BYTES:
        raise IngestionSafetyError(
            "Compressed payload limit exceeds the upload budget."
        )

    if MAX_COMPRESSED_SIZE_BYTES + 1 > MAX_TOTAL_DOWNLOAD_BYTES:
        raise IngestionSafetyError(
            "Bounded download limit exceeds the download budget."
        )

    if ingestion_ledger.EXPECTED_BUCKET != EXPECTED_BUCKET:
        raise IngestionSafetyError(
            "Persistent and in-memory destination buckets disagree."
        )

    expected_pilot_id = (
        f"historical-{PILOT_CITY}-{PILOT_PARAMETER}-"
        f"{PILOT_MEASUREMENT_DATE}-{PILOT_SENSOR_ID}"
    )

    if ingestion_ledger.PILOT_ID != expected_pilot_id:
        raise IngestionSafetyError(
            "Persistent and in-memory pilot identities disagree."
        )


# ============================================================
# CONTROLLED INGESTION RUNNER
# ============================================================


def run_controlled_ingestion(
    *,
    execute_cloud_ingestion: bool = False,
) -> dict:
    """Run the approved historical OpenAQ ingestion pilot."""

    from supabase_integration import ingestion_ledger

    from supabase_integration.s3_config import (
        load_supabase_config,
    )

    from supabase_integration.s3_keys import (
        generate_run_id,
    )

    from supabase_integration.s3_storage import (
        SupabaseS3StorageAdapter,
    )

    # --------------------------------------------------------
    # Validate authorization and configuration
    # --------------------------------------------------------

    cloud_authorized = validate_cloud_authorization(
        execute_cloud_ingestion=execute_cloud_ingestion,
    )

    config = load_supabase_config()

    validate_ingestion_config(config)

    # --------------------------------------------------------
    # Prepare the approved historical payload
    # --------------------------------------------------------

    run_id = generate_run_id()

    prepared = prepare_pilot_upload(
        config=config,
        run_id=run_id,
    )

    budget = IngestionOperationBudget(
        expected_key=prepared.key,
    )

    report = {
        "run_id": run_id,
        "provider": "supabase",
        "bucket": EXPECTED_BUCKET,
        "key": prepared.key,
        "city": PILOT_CITY,
        "sensor_id": PILOT_SENSOR_ID,
        "parameter": PILOT_PARAMETER,
        "measurement_date": PILOT_MEASUREMENT_DATE,
        "measurement_count": PILOT_MEASUREMENT_COUNT,
        "source_file": str(PILOT_SOURCE_PATH),
        "original_size_bytes": prepared.original_size_bytes,
        "compressed_size_bytes": prepared.size_bytes,
        "original_sha256_hex": prepared.original_sha256_hex,
        "compressed_sha256_hex": prepared.sha256_hex,
        "compression": prepared.compression,
        "compression_savings_percent": round(
            (1 - prepared.size_bytes / prepared.original_size_bytes) * 100,
            2,
        ),
        "cloud_authorized": cloud_authorized,
        "production_enabled": False,
        "allow_overwrite": False,
        "persistent_quota_protection": False,
    }

    # --------------------------------------------------------
    # Default dry-run execution
    # --------------------------------------------------------

    if not cloud_authorized:
        adapter = SupabaseS3StorageAdapter(
            config=config,
        )

        dry_run_result = adapter.dry_run(prepared)

        report.update(
            {
                "status": "dry_run",
                "mode": "local",
                "validation_status": "passed",
                "local_integrity_verified": True,
                "cloud_integrity_verified": False,
                "cloud_requests": 0,
                "bytes_uploaded": 0,
                "objects_created": 0,
                "dry_run_result": dry_run_result,
                "budget": budget.summary(),
            }
        )

        return report

    # --------------------------------------------------------
    # Persistent quota protection
    # --------------------------------------------------------

    validate_persistent_budget_consistency()

    try:
        reservation = ingestion_ledger.reserve_pilot_execution(
            run_id=run_id,
        )

    except ingestion_ledger.PilotAlreadyReservedError:
        raise IngestionBudgetError(
            "The one-time historical ingestion pilot " "has already been reserved."
        ) from None

    except ingestion_ledger.IngestionLedgerError:
        raise IngestionSafetyError(
            "Persistent pilot reservation could not be confirmed."
        ) from None

    report.update(
        {
            "persistent_quota_protection": True,
            "persistent_reservation": reservation,
            "reservation_path": str(ingestion_ledger.get_reservation_path()),
            "automatic_reservation_release": False,
            "automatic_retry_performed": False,
        }
    )

    # --------------------------------------------------------
    # Controlled cloud execution
    # --------------------------------------------------------

    client = None
    stage = "client_initialization"
    primary_error = None

    try:
        client = build_controlled_s3_client(
            config=config,
            execute_cloud_ingestion=True,
        )

        stage = "conditional_upload"

        upload_result = upload_pilot_object(
            config=config,
            client=client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

        if upload_result.get("status") != "uploaded_unverified":
            raise IngestionProviderError("Upload was not confirmed.")

        stage = "bounded_download"

        download_result = download_pilot_object(
            config=config,
            client=client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

        stage = "integrity_verification"

        verification_result = verify_pilot_download(
            prepared=prepared,
            downloaded=download_result,
        )

        if verification_result.get("integrity_verified") is not True:
            raise IngestionIntegrityError("Cloud integrity verification failed.")

        report.update(
            {
                "status": "success",
                "mode": "controlled_cloud",
                "validation_status": "passed",
                "local_integrity_verified": True,
                "cloud_integrity_verified": True,
                "bytes_uploaded": prepared.size_bytes,
                "bytes_downloaded": download_result["size_bytes"],
                "objects_created": 1,
                "upload_result": upload_result,
                "verification_result": verification_result,
                "budget": budget.summary(),
            }
        )

    except Exception as error:
        primary_error = error

        budget_summary = budget.summary()

        report.update(
            {
                "status": "failed",
                "mode": "controlled_cloud",
                "failed_stage": stage,
                "error_type": type(error).__name__,
                "cloud_integrity_verified": False,
                "upload_outcome": (
                    "unknown_or_unverified"
                    if budget_summary["upload_attempts"] > 0
                    else "not_attempted"
                ),
                "automatic_retry_performed": False,
                "budget": budget_summary,
            }
        )

    finally:
        if client is not None:
            try:
                client.close()

            except Exception:
                report["client_cleanup_failed"] = True

                if primary_error is None:
                    report["status"] = "failed"
                    report["failed_stage"] = "client_cleanup"

    # --------------------------------------------------------
    # Persist final cloud execution report
    # --------------------------------------------------------

    try:
        report_path = ingestion_ledger.save_ingestion_report(
            report,
        )

    except ingestion_ledger.IngestionLedgerError:
        report["execution_status_before_persistence"] = report["status"]

        if "failed_stage" in report:
            report["original_failed_stage"] = report["failed_stage"]

        if "error_type" in report:
            report["original_error_type"] = report["error_type"]

        report.update(
            {
                "status": "failed",
                "failed_stage": "report_persistence",
                "error_type": "IngestionReportError",
                "report_persisted": False,
                "automatic_retry_performed": False,
                "automatic_reservation_release": False,
            }
        )

    else:
        report.update(
            {
                "report_persisted": True,
                "report_path": str(report_path),
            }
        )

    return report


# ============================================================
# COMMAND-LINE INTERFACE
# ============================================================


def parse_arguments(argv=None):
    """Parse controlled ingestion command-line arguments."""

    import argparse

    parser = argparse.ArgumentParser(
        description=("Controlled historical OpenAQ ingestion pilot."),
        allow_abbrev=False,
    )

    parser.add_argument(
        CLOUD_EXECUTION_FLAG,
        action="store_true",
        help=(
            "Explicitly request controlled cloud ingestion. "
            "Environment authorization is also required."
        ),
    )

    return parser.parse_args(argv)


def main(argv=None) -> int:
    """Execute the ingestion pilot and print a safe report."""

    import json

    arguments = parse_arguments(argv)

    print("=" * 65)
    print("CONTROLLED OPENAQ INGESTION PILOT")
    print("=" * 65)

    try:
        report = run_controlled_ingestion(
            execute_cloud_ingestion=(arguments.execute_cloud_ingestion),
        )

    except ControlledIngestionError as error:
        print(
            json.dumps(
                {
                    "status": "blocked",
                    "error_type": type(error).__name__,
                    "automatic_retry_performed": False,
                },
                indent=4,
            )
        )

        return 1

    except Exception as error:
        print(
            json.dumps(
                {
                    "status": "failed",
                    "error_type": type(error).__name__,
                    "automatic_retry_performed": False,
                },
                indent=4,
            )
        )

        return 1

    print(
        json.dumps(
            report,
            indent=4,
            ensure_ascii=False,
        )
    )

    print("=" * 65)

    status = report.get("status")

    if status == "dry_run":
        print("CONTROLLED INGESTION DRY RUN: PASSED")
        print("Cloud requests made: 0")
        print("Cloud objects created: 0")
        return 0

    if status == "success":
        print("CONTROLLED CLOUD INGESTION: PASSED")
        print("End-to-end integrity verified: True")
        return 0

    print("CONTROLLED INGESTION: FAILED")
    print("Automatic retry performed: False")
    print("Review the report before attempting another run.")

    return 1


if __name__ == "__main__":
    raise SystemExit(main())
