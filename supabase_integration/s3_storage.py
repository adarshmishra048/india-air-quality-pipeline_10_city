"""Development-only Supabase S3 storage adapter."""

from dataclasses import dataclass, field
from unittest.mock import Mock

import boto3

from botocore.config import Config

from supabase_integration.s3_config import (
    SupabaseS3Config,
    load_supabase_config,
)

from supabase_integration.s3_keys import (
    SupabaseKeyError,
    validate_object_key,
)


from pathlib import Path

from supabase_integration.compression import (
    CompressionError,
    MAX_UNCOMPRESSED_SIZE_BYTES,
    calculate_sha256,
    validate_json_bytes,
    serialize_json,
    compress_json_bytes,
    verify_compressed_payload,
)

import hmac
import re

from supabase_integration.compression import decompress_json_bytes

import base64

from botocore.exceptions import (
    BotoCoreError,
    ClientError,
)

# ============================================================
# STORAGE CONSTANTS
# ============================================================


JSON_CONTENT_TYPE = "application/json"
GZIP_CONTENT_TYPE = "application/gzip"

CONNECT_TIMEOUT_SECONDS = 10
READ_TIMEOUT_SECONDS = 20


# ============================================================
# CUSTOM EXCEPTIONS
# ============================================================


class SupabaseStorageError(RuntimeError):
    """Base exception for Supabase storage operations."""


class StorageSafetyError(SupabaseStorageError):
    """Raised when a storage safety rule is violated."""


class DuplicateObjectError(SupabaseStorageError):
    """Raised when an object already exists."""


class StorageIntegrityError(SupabaseStorageError):
    """Raised when object integrity verification fails."""


class ConcurrentWriteError(SupabaseStorageError):
    """Raised when a concurrent storage write conflicts."""


class UploadOutcomeUnknownError(SupabaseStorageError):
    """Raised when an upload outcome cannot be confirmed."""


class DownloadVerificationError(SupabaseStorageError):
    """Raised when a downloaded object cannot be verified."""


class PostUploadVerificationError(SupabaseStorageError):
    """Raised when an acknowledged upload cannot be verified."""


# ============================================================
# PREPARED UPLOAD DATA MODEL
# ============================================================


@dataclass(frozen=True, slots=True)
class PreparedUpload:
    """Represent an immutable, locally prepared upload."""

    bucket: str
    key: str

    body: bytes = field(repr=False)

    content_type: str

    size_bytes: int
    original_size_bytes: int

    sha256_hex: str
    original_sha256_hex: str

    compression: str

    def summary(self):
        """Return upload metadata without exposing the body."""

        return {
            "provider": "supabase",
            "bucket": self.bucket,
            "key": self.key,
            "content_type": self.content_type,
            "size_bytes": self.size_bytes,
            "original_size_bytes": self.original_size_bytes,
            "sha256_hex": self.sha256_hex,
            "original_sha256_hex": self.original_sha256_hex,
            "compression": self.compression,
        }


# ============================================================
# STORAGE ADAPTER
# ============================================================


class SupabaseS3StorageAdapter:
    """Prepare and validate Supabase S3 storage operations."""

    def __init__(self, config=None, *, client=None):

        if config is None:
            config = load_supabase_config()

        if not isinstance(config, SupabaseS3Config):
            raise StorageSafetyError("Invalid Supabase storage configuration.")

        self._config = config
        self._validate_safety_configuration()

        if client is not None and not isinstance(client, Mock):
            raise StorageSafetyError(
                "Only mocked clients may be injected " "during development."
            )

        self._client = client

    @property
    def config(self):
        """Return the immutable storage configuration."""

        return self._config

    # ========================================================
    # CONFIGURATION SAFETY
    # ========================================================

    def _validate_safety_configuration(self):
        """Require development-only storage configuration."""

        config = self._config

        safety_flags = {
            "allow_overwrite": config.allow_overwrite,
            "production_enabled": config.production_enabled,
            "cloud_read_enabled": config.cloud_read_enabled,
            "cloud_write_enabled": config.cloud_write_enabled,
        }

        for name, value in safety_flags.items():

            if value is not False:
                raise StorageSafetyError(f"Unsafe storage configuration: {name}.")

    # ========================================================
    # S3 CLIENT INITIALIZATION
    # ========================================================

    def _build_s3_client(self):
        """Construct an explicitly configured Supabase S3 client."""

        self._validate_safety_configuration()

        config = self._config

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
                    connect_timeout=CONNECT_TIMEOUT_SECONDS,
                    read_timeout=READ_TIMEOUT_SECONDS,
                    retries={
                        "total_max_attempts": 1,
                        "mode": "standard",
                    },
                    s3={
                        "addressing_style": "path",
                    },
                ),
            )

        except Exception:
            raise SupabaseStorageError(
                "Unable to initialize Supabase S3 client."
            ) from None

    # ========================================================
    # MOCKED CLIENT ACCESS
    # ========================================================

    def _require_mock_client(self):
        """Permit only mocked storage operations."""

        self._validate_safety_configuration()

        if not isinstance(self._client, Mock):
            raise StorageSafetyError("A mocked S3 client is required.")

        return self._client

    # ========================================================
    # STORAGE NAMESPACE VALIDATION
    # ========================================================

    def _validate_storage_key(self, key):
        """Restrict keys to approved storage namespaces."""

        try:
            key = validate_object_key(key)

        except SupabaseKeyError:
            raise StorageSafetyError("Invalid storage object key.") from None

        raw_prefix = self._config.raw_prefix
        metadata_prefix = self._config.metadata_prefix

        measurement_prefix = f"{raw_prefix}/measurements/"

        json_prefixes = (
            f"{raw_prefix}/sensor_metadata/",
            f"{metadata_prefix}/extraction_manifests/",
            f"{metadata_prefix}/daily_pipeline_runs/",
            f"{metadata_prefix}/registry_snapshots/",
        )

        if key.startswith(measurement_prefix):

            if not key.endswith(".json.gz"):
                raise StorageSafetyError(
                    "Measurement objects must use " "the .json.gz extension."
                )

            return key

        if key.startswith(json_prefixes):

            if not key.endswith(".json"):
                raise StorageSafetyError(
                    "Metadata objects must use " "the .json extension."
                )

            return key

        raise StorageSafetyError("Object key is outside approved storage namespaces.")

    # ========================================================
    # REAL CLOUD EXECUTION GUARDS
    # ========================================================

    def upload(self, prepared_upload):
        """Block real cloud uploads during development."""

        raise StorageSafetyError("Real Supabase uploads are disabled.")

    def download(self, key):
        """Block real cloud downloads during development."""

        raise StorageSafetyError("Real Supabase downloads are disabled.")

    # ========================================================
    # PAYLOAD SIZE VALIDATION
    # ========================================================

    def _validate_payload_size(self, body):
        """Enforce the configured storage object size limit."""

        if not isinstance(body, bytes):
            raise StorageSafetyError("Upload body must be bytes.")

        if not body:
            raise StorageSafetyError("Upload body cannot be empty.")

        if len(body) > self._config.max_object_size_bytes:
            raise StorageSafetyError("Upload body exceeds the storage object limit.")

        return len(body)

    # ========================================================
    # PREPARE JSON BYTES
    # ========================================================

    def prepare_json_bytes(self, *, key, data):
        """Prepare JSON or GZIP bytes without cloud operations."""

        self._validate_safety_configuration()

        key = self._validate_storage_key(key)

        try:
            original = validate_json_bytes(data)

            original_size = len(original)
            original_sha256 = calculate_sha256(original)

            if key.endswith(".json.gz"):

                compressed = compress_json_bytes(original)

                verified_original = verify_compressed_payload(compressed)

                if verified_original != original:
                    raise StorageIntegrityError(
                        "Compression round-trip verification failed."
                    )

                body = compressed.body

                content_type = GZIP_CONTENT_TYPE
                compression = "gzip"

            else:

                body = original

                content_type = JSON_CONTENT_TYPE
                compression = "none"

            size_bytes = self._validate_payload_size(body)

            return PreparedUpload(
                bucket=self._config.bucket,
                key=key,
                body=body,
                content_type=content_type,
                size_bytes=size_bytes,
                original_size_bytes=original_size,
                sha256_hex=calculate_sha256(body),
                original_sha256_hex=original_sha256,
                compression=compression,
            )

        except CompressionError:
            raise SupabaseStorageError(
                "Unable to prepare a valid JSON upload payload."
            ) from None

    # ========================================================
    # PREPARE PYTHON OBJECT
    # ========================================================

    def prepare_json(self, *, key, payload):
        """Serialize and prepare a Python object for storage."""

        self._validate_safety_configuration()

        key = self._validate_storage_key(key)

        try:
            data = serialize_json(payload)

        except CompressionError:
            raise SupabaseStorageError(
                "Unable to serialize the upload payload."
            ) from None

        return self.prepare_json_bytes(
            key=key,
            data=data,
        )

    # ========================================================
    # PREPARE LOCAL JSON FILE
    # ========================================================

    def prepare_json_file(self, *, key, file_path):
        """Read and prepare a local JSON file safely."""

        self._validate_safety_configuration()

        key = self._validate_storage_key(key)

        if not isinstance(file_path, (str, Path)):
            raise StorageSafetyError("Invalid local file path.")

        if isinstance(file_path, str) and not file_path.strip():
            raise StorageSafetyError("Local file path cannot be empty.")

        path = Path(file_path)

        try:
            if path.suffix != ".json":
                raise StorageSafetyError("Source file must use the .json extension.")

            if path.is_symlink():
                raise StorageSafetyError("Symbolic links are not permitted.")

            if not path.is_file():
                raise StorageSafetyError(
                    "Source JSON file does not exist " "or is not a regular file."
                )

            if path.stat().st_size > MAX_UNCOMPRESSED_SIZE_BYTES:
                raise StorageSafetyError(
                    "Source file exceeds the uncompressed size limit."
                )

            with path.open("rb") as source:

                data = source.read(MAX_UNCOMPRESSED_SIZE_BYTES + 1)

            if len(data) > MAX_UNCOMPRESSED_SIZE_BYTES:
                raise StorageSafetyError(
                    "Source file exceeds the uncompressed size limit."
                )

        except (OSError, ValueError):
            raise SupabaseStorageError("Unable to read the local JSON file.") from None

        return self.prepare_json_bytes(
            key=key,
            data=data,
        )

    # ========================================================
    # SHA-256 METADATA VALIDATION
    # ========================================================

    @staticmethod
    def _validate_sha256_digest(value):
        """Require a lowercase hexadecimal SHA-256 digest."""

        if not isinstance(value, str) or re.fullmatch(r"[a-f0-9]{64}", value) is None:
            raise StorageIntegrityError("Invalid SHA-256 digest.")

        return value

    # ========================================================
    # PREPARED UPLOAD REVALIDATION
    # ========================================================

    def validate_prepared_upload(self, prepared_upload):
        """Independently verify a prepared upload."""

        self._validate_safety_configuration()

        if not isinstance(prepared_upload, PreparedUpload):
            raise StorageSafetyError("Invalid prepared upload object.")

        if prepared_upload.bucket != self._config.bucket:
            raise StorageSafetyError("Prepared upload bucket mismatch.")

        key = self._validate_storage_key(prepared_upload.key)

        body = prepared_upload.body

        actual_size = self._validate_payload_size(body)

        # Validate size metadata.

        if (
            type(prepared_upload.size_bytes) is not int
            or prepared_upload.size_bytes <= 0
        ):
            raise StorageIntegrityError("Invalid upload size metadata.")

        if (
            type(prepared_upload.original_size_bytes) is not int
            or prepared_upload.original_size_bytes <= 0
            or prepared_upload.original_size_bytes > MAX_UNCOMPRESSED_SIZE_BYTES
        ):
            raise StorageIntegrityError("Invalid original size metadata.")

        if actual_size != prepared_upload.size_bytes:
            raise StorageIntegrityError("Prepared upload size mismatch.")

        # Validate checksum metadata.

        self._validate_sha256_digest(prepared_upload.sha256_hex)

        self._validate_sha256_digest(prepared_upload.original_sha256_hex)

        actual_sha256 = calculate_sha256(body)

        if not hmac.compare_digest(
            actual_sha256,
            prepared_upload.sha256_hex,
        ):
            raise StorageIntegrityError("Prepared upload SHA-256 mismatch.")

        # Validate compression and content type.

        try:

            if key.endswith(".json.gz"):

                if prepared_upload.compression != "gzip":
                    raise StorageIntegrityError(
                        "Invalid measurement compression metadata."
                    )

                if prepared_upload.content_type != GZIP_CONTENT_TYPE:
                    raise StorageIntegrityError("Invalid GZIP content type.")

                original = decompress_json_bytes(body)

            else:

                if prepared_upload.compression != "none":
                    raise StorageIntegrityError(
                        "Metadata objects must be uncompressed."
                    )

                if prepared_upload.content_type != JSON_CONTENT_TYPE:
                    raise StorageIntegrityError("Invalid JSON content type.")

                original = validate_json_bytes(body)

        except CompressionError:
            raise StorageIntegrityError(
                "Prepared upload contains invalid JSON or GZIP data."
            ) from None

        # Verify original payload integrity.

        if len(original) != prepared_upload.original_size_bytes:
            raise StorageIntegrityError("Original payload size mismatch.")

        actual_original_sha256 = calculate_sha256(original)

        if not hmac.compare_digest(
            actual_original_sha256,
            prepared_upload.original_sha256_hex,
        ):
            raise StorageIntegrityError("Original payload SHA-256 mismatch.")

        return prepared_upload

    # ========================================================
    # DRY-RUN UPLOAD
    # ========================================================

    def dry_run(self, prepared_upload):
        """Validate and preview an upload without cloud requests."""

        validated = self.validate_prepared_upload(prepared_upload)

        return {
            **validated.summary(),
            "status": "dry_run",
            "validation_status": "passed",
            "integrity_verified": True,
            "allow_overwrite": False,
            "cloud_execution_enabled": False,
            "cloud_requests": 0,
            "bytes_uploaded": 0,
        }

    # ========================================================
    # CONDITIONAL UPLOAD REQUEST PREPARATION
    # ========================================================

    def _build_put_object_request(self, prepared_upload):
        """Build a validated conditional S3 upload request."""

        validated = self.validate_prepared_upload(prepared_upload)

        if self._config.allow_overwrite is not False:
            raise StorageSafetyError("Object overwriting is not permitted.")

        # S3 checksum parameters require Base64-encoded
        # binary SHA-256 rather than hexadecimal SHA-256.

        checksum_base64 = base64.b64encode(bytes.fromhex(validated.sha256_hex)).decode(
            "ascii"
        )

        return {
            "Bucket": validated.bucket,
            "Key": validated.key,
            "Body": validated.body,
            "ContentType": validated.content_type,
            "ContentLength": validated.size_bytes,
            # Request atomic create-only behavior.
            "IfNoneMatch": "*",
            # Request server-side checksum validation.
            "ChecksumAlgorithm": "SHA256",
            "ChecksumSHA256": checksum_base64,
            # Preserve integrity and compression metadata.
            "Metadata": {
                "sha256": validated.sha256_hex,
                "original-sha256": (validated.original_sha256_hex),
                "original-size-bytes": str(validated.original_size_bytes),
                "stored-size-bytes": str(validated.size_bytes),
                "compression": validated.compression,
            },
        }

    # ========================================================
    # UPLOAD ERROR HANDLING
    # ========================================================

    @staticmethod
    def _raise_upload_client_error(error):
        """Translate S3 errors into safe storage exceptions."""

        response = error.response

        if not isinstance(response, dict):
            raise UploadOutcomeUnknownError(
                "Unable to determine upload failure details."
            ) from None

        error_details = response.get("Error", {})
        response_metadata = response.get("ResponseMetadata", {})

        if not isinstance(error_details, dict) or not isinstance(
            response_metadata, dict
        ):
            raise UploadOutcomeUnknownError("Invalid storage error response.") from None

        error_code = error_details.get("Code")
        status_code = response_metadata.get("HTTPStatusCode")

        # Existing object: conditional write rejected.

        if status_code == 412 or error_code in (
            "PreconditionFailed",
            "412",
        ):
            raise DuplicateObjectError(
                "Object already exists. " "Overwrite is not permitted."
            ) from None

        # Concurrent conditional write conflict.

        if status_code == 409 or error_code in (
            "ConditionalRequestConflict",
            "409",
        ):
            raise ConcurrentWriteError(
                "Concurrent storage write conflict. " "Automatic retry is disabled."
            ) from None

        # Authentication and authorization failures.

        if status_code in (401, 403) or error_code in (
            "AccessDenied",
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
            "ExpiredToken",
        ):
            raise SupabaseStorageError(
                "Storage authentication or authorization failed."
            ) from None

        # Destination bucket unavailable.

        if error_code == "NoSuchBucket":
            raise SupabaseStorageError(
                "Destination storage bucket is unavailable."
            ) from None

        # Server-side checksum rejection.

        if error_code in (
            "BadDigest",
            "InvalidDigest",
            "ChecksumMismatch",
        ):
            raise StorageIntegrityError(
                "Storage rejected the upload checksum."
            ) from None

        # Server failures may have an uncertain outcome.

        if type(status_code) is int and 500 <= status_code <= 599:
            raise UploadOutcomeUnknownError(
                "Storage server failure. " "Upload outcome could not be confirmed."
            ) from None

        # Other explicit client-side rejections.

        if (
            type(status_code) is int
            and 400 <= status_code <= 499
            and status_code != 408
        ):
            raise SupabaseStorageError("Storage rejected the upload request.") from None

        raise UploadOutcomeUnknownError(
            "Upload outcome could not be confirmed."
        ) from None

    # ========================================================
    # MOCKED CONDITIONAL UPLOAD
    # ========================================================

    def simulate_upload(self, prepared_upload):
        """Execute a conditional upload using a mock client."""

        client = self._require_mock_client()

        request = self._build_put_object_request(prepared_upload)

        try:

            response = client.put_object(**request)

        except ClientError as error:

            self._raise_upload_client_error(error)

        except (BotoCoreError, OSError):

            raise UploadOutcomeUnknownError(
                "Storage communication failed. "
                "Upload outcome could not be confirmed."
            ) from None

        except Exception:

            raise UploadOutcomeUnknownError(
                "Unexpected storage operation failure. "
                "Upload outcome could not be confirmed."
            ) from None

        # Validate the simulated response structure.

        if not isinstance(response, dict):
            raise UploadOutcomeUnknownError("Invalid upload response.")

        response_metadata = response.get("ResponseMetadata")

        if not isinstance(response_metadata, dict):
            raise UploadOutcomeUnknownError(
                "Upload response metadata is missing or invalid."
            )

        status_code = response_metadata.get("HTTPStatusCode")

        if type(status_code) is not int or status_code != 200:
            raise UploadOutcomeUnknownError(
                "Successful upload response was not confirmed."
            )

        # HTTP success alone does not establish
        # remote payload integrity.

        return {
            **prepared_upload.summary(),
            "status": "simulated_upload",
            "http_status_code": status_code,
            "conditional_write_requested": True,
            "overwrite_allowed": False,
            "remote_integrity_verified": False,
            "simulated_bytes_uploaded": (prepared_upload.size_bytes),
            "bytes_uploaded": 0,
            "mocked_s3_requests": 1,
            "cloud_requests": 0,
            "cloud_execution_enabled": False,
        }

    # ========================================================
    # DOWNLOAD REQUEST PREPARATION
    # ========================================================

    def _build_get_object_request(self, prepared_upload):
        """Build a validated S3 object verification request."""

        validated = self.validate_prepared_upload(prepared_upload)

        return {
            "Bucket": validated.bucket,
            "Key": validated.key,
        }

    # ========================================================
    # BOUNDED DOWNLOAD RESPONSE READING
    # ========================================================

    def _read_download_body(self, response, prepared_upload):
        """Safely read a bounded S3 download response."""

        if not isinstance(response, dict):
            raise DownloadVerificationError("Invalid download response.")

        stream = response.get("Body")

        if stream is None:
            raise DownloadVerificationError("Download response body is missing.")

        close_stream = getattr(stream, "close", None)

        if not callable(close_stream):
            raise DownloadVerificationError("Invalid download response stream.")

        try:

            primary_error = None

            read_stream = getattr(stream, "read", None)

            if not callable(read_stream):
                raise DownloadVerificationError("Download stream is not readable.")

            # Validate the expected upload independently.

            validated = self.validate_prepared_upload(prepared_upload)

            # Validate HTTP response metadata.

            response_metadata = response.get("ResponseMetadata")

            if not isinstance(response_metadata, dict):
                raise DownloadVerificationError("Invalid download response metadata.")

            status_code = response_metadata.get("HTTPStatusCode")

            if type(status_code) is not int or status_code != 200:
                raise DownloadVerificationError(
                    "Successful download response was not confirmed."
                )

            # Validate the declared content length.

            content_length = response.get("ContentLength")

            if type(content_length) is not int or content_length <= 0:
                raise StorageIntegrityError("Invalid download content length.")

            if content_length > self._config.max_object_size_bytes:
                raise StorageSafetyError("Download exceeds the storage object limit.")

            if content_length != validated.size_bytes:
                raise StorageIntegrityError("Download content length mismatch.")

            # Validate the declared content type.

            if response.get("ContentType") != validated.content_type:
                raise StorageIntegrityError("Download content type mismatch.")

            # Read at most one byte beyond the expected size.
            # The additional byte helps detect oversized bodies.

            maximum_read_size = validated.size_bytes + 1

            chunks = []
            total_bytes = 0

            while total_bytes < maximum_read_size:

                remaining = maximum_read_size - total_bytes

                read_size = min(65_536, remaining)

                try:
                    chunk = read_stream(read_size)

                except Exception:
                    raise DownloadVerificationError(
                        "Unable to read the download stream."
                    ) from None

                if not isinstance(chunk, bytes):
                    raise DownloadVerificationError(
                        "Download stream returned invalid data."
                    )

                if len(chunk) > read_size:
                    raise StorageIntegrityError(
                        "Download stream exceeded the requested size."
                    )

                if not chunk:
                    break

                chunks.append(chunk)
                total_bytes += len(chunk)

                if total_bytes > validated.size_bytes:
                    raise StorageIntegrityError(
                        "Downloaded body exceeds the expected size."
                    )

            body = b"".join(chunks)

            if len(body) != validated.size_bytes:
                raise StorageIntegrityError("Downloaded body size mismatch.")

        except BaseException as error:
            primary_error = error
            raise

        finally:

            try:
                close_stream()

            except Exception:
                if primary_error is None:
                    raise DownloadVerificationError(
                        "Unable to close the download stream."
                    ) from None

                primary_error.add_note("Download stream cleanup also failed.")

        return body

    # ========================================================
    # DOWNLOADED OBJECT INTEGRITY VERIFICATION
    # ========================================================

    def _verify_downloaded_object(
        self,
        *,
        prepared_upload,
        response,
        body,
    ):
        """Verify downloaded bytes and object metadata."""

        validated = self.validate_prepared_upload(prepared_upload)

        # ----------------------------------------------------
        # 1. Validate downloaded body
        # ----------------------------------------------------

        if not isinstance(body, bytes):
            raise StorageIntegrityError("Downloaded body must be bytes.")

        if len(body) != validated.size_bytes:
            raise StorageIntegrityError("Downloaded object size mismatch.")

        # ----------------------------------------------------
        # 2. Verify stored SHA-256 checksum
        # ----------------------------------------------------

        downloaded_sha256 = calculate_sha256(body)

        if not hmac.compare_digest(
            downloaded_sha256,
            validated.sha256_hex,
        ):
            raise StorageIntegrityError("Downloaded object SHA-256 mismatch.")

        # ----------------------------------------------------
        # 3. Validate custom object metadata
        # ----------------------------------------------------

        if not isinstance(response, dict):
            raise DownloadVerificationError("Invalid download response.")

        metadata = response.get("Metadata")

        if not isinstance(metadata, dict):
            raise StorageIntegrityError("Object metadata is missing or invalid.")

        expected_metadata = {
            "sha256": validated.sha256_hex,
            "original-sha256": (validated.original_sha256_hex),
            "original-size-bytes": str(validated.original_size_bytes),
            "stored-size-bytes": str(validated.size_bytes),
            "compression": validated.compression,
        }

        for name, expected_value in expected_metadata.items():

            actual_value = metadata.get(name)

            if not isinstance(actual_value, str):
                raise StorageIntegrityError(
                    f"Missing or invalid object metadata: {name}."
                )

            if actual_value != expected_value:
                raise StorageIntegrityError(f"Object metadata mismatch: {name}.")

        # ----------------------------------------------------
        # 4. Verify provider checksum when available
        # ----------------------------------------------------

        provider_checksum = response.get("ChecksumSHA256")

        provider_checksum_verified = False

        if provider_checksum is not None:

            expected_checksum = base64.b64encode(
                bytes.fromhex(downloaded_sha256)
            ).decode("ascii")

            if (
                not isinstance(provider_checksum, str)
                or not provider_checksum.isascii()
            ):
                raise StorageIntegrityError("Invalid provider SHA-256 checksum.")

            if not hmac.compare_digest(
                provider_checksum,
                expected_checksum,
            ):
                raise StorageIntegrityError("Provider SHA-256 checksum mismatch.")

            provider_checksum_verified = True

        # ----------------------------------------------------
        # 5. Recover original JSON payload
        # ----------------------------------------------------

        try:

            if validated.compression == "gzip":

                original = decompress_json_bytes(body)

            elif validated.compression == "none":

                original = validate_json_bytes(body)

            else:

                raise StorageIntegrityError("Unsupported object compression.")

        except CompressionError:

            raise StorageIntegrityError(
                "Downloaded object contains invalid " "JSON or GZIP data."
            ) from None

        # ----------------------------------------------------
        # 6. Verify original payload size
        # ----------------------------------------------------

        if len(original) != validated.original_size_bytes:
            raise StorageIntegrityError("Downloaded original payload size mismatch.")

        # ----------------------------------------------------
        # 7. Verify original SHA-256 checksum
        # ----------------------------------------------------

        original_sha256 = calculate_sha256(original)

        if not hmac.compare_digest(
            original_sha256,
            validated.original_sha256_hex,
        ):
            raise StorageIntegrityError("Downloaded original SHA-256 mismatch.")

        # ----------------------------------------------------
        # 8. Return integrity verification summary
        # ----------------------------------------------------

        return {
            "bucket": validated.bucket,
            "key": validated.key,
            "stored_size_bytes": len(body),
            "original_size_bytes": len(original),
            "stored_sha256": downloaded_sha256,
            "original_sha256": original_sha256,
            "compression": validated.compression,
            "stored_size_verified": True,
            "stored_checksum_verified": True,
            "metadata_verified": True,
            "original_size_verified": True,
            "original_checksum_verified": True,
            "provider_checksum_available": (provider_checksum is not None),
            "provider_checksum_verified": (provider_checksum_verified),
            "integrity_verified": True,
        }

    # ========================================================
    # DOWNLOAD ERROR HANDLING
    # ========================================================

    @staticmethod
    def _raise_download_client_error(error):
        """Translate S3 download errors into safe exceptions."""

        response = error.response

        if not isinstance(response, dict):
            raise DownloadVerificationError("Invalid storage error response.") from None

        error_details = response.get("Error", {})
        response_metadata = response.get("ResponseMetadata", {})

        if not isinstance(error_details, dict) or not isinstance(
            response_metadata, dict
        ):
            raise DownloadVerificationError("Invalid storage error details.") from None

        error_code = error_details.get("Code")

        status_code = response_metadata.get("HTTPStatusCode")

        # Authentication and authorization failures.

        if status_code in (401, 403) or error_code in (
            "AccessDenied",
            "InvalidAccessKeyId",
            "SignatureDoesNotMatch",
            "ExpiredToken",
        ):
            raise DownloadVerificationError(
                "Storage download authorization failed."
            ) from None

        # Destination bucket unavailable.

        if error_code == "NoSuchBucket":
            raise DownloadVerificationError(
                "Destination storage bucket is unavailable."
            ) from None

        # Expected object could not be found.

        if status_code == 404 or error_code in (
            "NoSuchKey",
            "NotFound",
            "404",
        ):
            raise DownloadVerificationError(
                "Expected storage object was not found."
            ) from None

        # Provider-side checksum rejection.

        if error_code in (
            "BadDigest",
            "InvalidDigest",
            "ChecksumMismatch",
        ):
            raise StorageIntegrityError(
                "Storage reported a checksum failure."
            ) from None

        # Server-side failures.

        if type(status_code) is int and 500 <= status_code <= 599:
            raise DownloadVerificationError(
                "Storage server failed during download."
            ) from None

        # Timeout response.

        if status_code == 408 or error_code == "RequestTimeout":
            raise DownloadVerificationError(
                "Storage download request timed out."
            ) from None

        raise DownloadVerificationError("Storage download request failed.") from None

    # ========================================================
    # MOCKED DOWNLOAD AND INTEGRITY VERIFICATION
    # ========================================================

    def simulate_download(self, prepared_upload):
        """Download and verify an object using a mock client."""

        # Require development-only mocked execution.

        client = self._require_mock_client()

        # Independently validate the expected payload
        # before making any mocked storage request.

        request = self._build_get_object_request(prepared_upload)

        # ----------------------------------------------------
        # 1. Execute mocked GET request
        # ----------------------------------------------------

        try:

            response = client.get_object(**request)

        except ClientError as error:

            self._raise_download_client_error(error)

        except (BotoCoreError, OSError):

            raise DownloadVerificationError(
                "Storage communication failed during download."
            ) from None

        except Exception:

            raise DownloadVerificationError(
                "Unexpected storage download failure."
            ) from None

        # ----------------------------------------------------
        # 2. Read bounded response body
        # ----------------------------------------------------

        body = self._read_download_body(
            response,
            prepared_upload,
        )

        # ----------------------------------------------------
        # 3. Verify downloaded object integrity
        # ----------------------------------------------------

        verification = self._verify_downloaded_object(
            prepared_upload=prepared_upload,
            response=response,
            body=body,
        )

        # ----------------------------------------------------
        # 4. Return simulated verification summary
        # ----------------------------------------------------

        return {
            **verification,
            "provider": "supabase",
            "status": "simulated_download",
            "http_status_code": 200,
            "simulated_integrity_verified": True,
            "remote_integrity_verified": False,
            "simulated_bytes_downloaded": len(body),
            "bytes_downloaded": 0,
            "mocked_s3_requests": 1,
            "cloud_requests": 0,
            "cloud_execution_enabled": False,
        }

    # ========================================================
    # COMBINED MOCKED UPLOAD AND VERIFICATION
    # ========================================================

    def simulate_upload_and_verify(self, prepared_upload):
        """Simulate a conditional upload and verify its contents."""

        # ----------------------------------------------------
        # 1. Validate execution safety and expected payload
        # ----------------------------------------------------

        self._require_mock_client()

        validated = self.validate_prepared_upload(prepared_upload)

        # ----------------------------------------------------
        # 2. Execute conditional upload
        # ----------------------------------------------------

        upload_result = self.simulate_upload(validated)

        # If upload fails, execution stops here.
        # No download or automatic retry is attempted.

        # ----------------------------------------------------
        # 3. Download and verify the uploaded object
        # ----------------------------------------------------

        try:

            download_result = self.simulate_download(validated)

        except SupabaseStorageError as error:

            raise PostUploadVerificationError(
                "Simulated upload was acknowledged, "
                "but subsequent object verification failed. "
                "Automatic retry and deletion are disabled."
            ) from error

        # ----------------------------------------------------
        # 4. Confirm simulated integrity verification
        # ----------------------------------------------------

        if download_result.get("simulated_integrity_verified") is not True:
            raise PostUploadVerificationError(
                "Simulated upload was acknowledged, "
                "but integrity verification was not confirmed."
            )

        # ----------------------------------------------------
        # 5. Return combined execution summary
        # ----------------------------------------------------

        return {
            **validated.summary(),
            "status": "simulated_upload_verified",
            "upload_acknowledged": True,
            "upload_http_status_code": (upload_result["http_status_code"]),
            "download_http_status_code": (download_result["http_status_code"]),
            "conditional_write_requested": True,
            "overwrite_allowed": False,
            "stored_size_verified": (download_result["stored_size_verified"]),
            "stored_checksum_verified": (download_result["stored_checksum_verified"]),
            "metadata_verified": (download_result["metadata_verified"]),
            "original_size_verified": (download_result["original_size_verified"]),
            "original_checksum_verified": (
                download_result["original_checksum_verified"]
            ),
            "provider_checksum_available": (
                download_result["provider_checksum_available"]
            ),
            "provider_checksum_verified": (
                download_result["provider_checksum_verified"]
            ),
            "simulated_integrity_verified": True,
            "remote_integrity_verified": False,
            "simulated_bytes_uploaded": (upload_result["simulated_bytes_uploaded"]),
            "simulated_bytes_downloaded": (
                download_result["simulated_bytes_downloaded"]
            ),
            "bytes_uploaded": 0,
            "bytes_downloaded": 0,
            "mocked_s3_requests": (
                upload_result["mocked_s3_requests"]
                + download_result["mocked_s3_requests"]
            ),
            "cloud_requests": 0,
            "cloud_execution_enabled": False,
            "automatic_retry_enabled": False,
            "automatic_deletion_enabled": False,
        }
