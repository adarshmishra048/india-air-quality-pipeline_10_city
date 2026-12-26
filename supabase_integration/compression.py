"""Deterministic GZIP compression and integrity verification."""

import gzip
import hashlib
import hmac
import io
import json
import zlib

from dataclasses import dataclass, field

from supabase_integration.s3_config import MAX_OBJECT_SIZE_BYTES

COMPRESSION_LEVEL = 9
MAX_UNCOMPRESSED_SIZE_BYTES = 50_000_000


class CompressionError(ValueError):
    """Raised when compression or integrity validation fails."""


@dataclass(frozen=True, slots=True)
class CompressedPayload:
    """Compressed payload and associated integrity metadata."""

    body: bytes = field(repr=False)

    original_size_bytes: int
    compressed_size_bytes: int

    original_sha256: str
    compressed_sha256: str

    @property
    def compression_ratio(self):
        """Return compressed size divided by original size."""

        return self.compressed_size_bytes / self.original_size_bytes

    @property
    def savings_percentage(self):
        """Return percentage of storage saved."""

        return round(
            (1 - self.compression_ratio) * 100,
            2,
        )

    def summary(self):
        """Return metadata without including the payload."""

        return {
            "compression": "gzip",
            "compression_level": COMPRESSION_LEVEL,
            "original_size_bytes": self.original_size_bytes,
            "compressed_size_bytes": self.compressed_size_bytes,
            "original_sha256": self.original_sha256,
            "compressed_sha256": self.compressed_sha256,
            "compression_ratio": round(
                self.compression_ratio,
                6,
            ),
            "savings_percentage": self.savings_percentage,
        }


def calculate_sha256(data):
    """Calculate the SHA-256 hexadecimal digest."""

    if not isinstance(data, bytes):
        raise CompressionError("SHA-256 input must be bytes.")

    return hashlib.sha256(data).hexdigest()


def reject_nonstandard_constant(value):
    """Reject non-standard JSON constants."""

    raise CompressionError("Non-standard JSON numeric constant.")


def validate_json_bytes(data):
    """Validate UTF-8 JSON without modifying its original bytes."""

    if not isinstance(data, bytes):
        raise CompressionError("JSON payload must be bytes.")

    if not data:
        raise CompressionError("JSON payload cannot be empty.")

    if len(data) > MAX_UNCOMPRESSED_SIZE_BYTES:
        raise CompressionError("JSON payload exceeds the uncompressed size limit.")

    try:
        json.loads(
            data.decode("utf-8"),
            parse_constant=reject_nonstandard_constant,
        )

    except (
        UnicodeDecodeError,
        json.JSONDecodeError,
        RecursionError,
        ValueError,
    ) as error:
        raise CompressionError("Payload must contain valid UTF-8 JSON.") from error

    return data


def serialize_json(payload):
    """Serialize a Python value into deterministic JSON bytes."""

    try:
        data = json.dumps(
            payload,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        ).encode("utf-8")

    except (
        TypeError,
        ValueError,
        UnicodeEncodeError,
        RecursionError,
        OverflowError,
    ) as error:
        raise CompressionError("Unable to serialize payload as JSON.") from error

    return validate_json_bytes(data)


def compress_json_bytes(data):
    """Compress JSON bytes while preserving the original content."""

    data = validate_json_bytes(data)

    try:
        compressed = gzip.compress(
            data,
            compresslevel=COMPRESSION_LEVEL,
            mtime=0,
        )

    except (OSError, zlib.error) as error:
        raise CompressionError("GZIP compression failed.") from error

    if len(compressed) > MAX_OBJECT_SIZE_BYTES:
        raise CompressionError("Compressed payload exceeds the storage object limit.")

    return CompressedPayload(
        body=compressed,
        original_size_bytes=len(data),
        compressed_size_bytes=len(compressed),
        original_sha256=calculate_sha256(data),
        compressed_sha256=calculate_sha256(compressed),
    )


def compress_json(payload):
    """Serialize and compress a Python JSON-compatible value."""

    return compress_json_bytes(serialize_json(payload))


def decompress_json_bytes(data):
    """Safely decompress GZIP data with a bounded output size."""

    if not isinstance(data, bytes):
        raise CompressionError("Compressed payload must be bytes.")

    if not data:
        raise CompressionError("Compressed payload cannot be empty.")

    if len(data) > MAX_OBJECT_SIZE_BYTES:
        raise CompressionError("Compressed payload exceeds the storage object limit.")

    if not data.startswith(b"\x1f\x8b"):
        raise CompressionError("Payload does not contain a valid GZIP header.")

    try:
        with gzip.GzipFile(
            fileobj=io.BytesIO(data),
            mode="rb",
        ) as gzip_file:

            decompressed = gzip_file.read(MAX_UNCOMPRESSED_SIZE_BYTES + 1)

    except (
        OSError,
        EOFError,
        zlib.error,
    ) as error:
        raise CompressionError("Invalid or corrupted GZIP payload.") from error

    if len(decompressed) > MAX_UNCOMPRESSED_SIZE_BYTES:
        raise CompressionError("Decompressed payload exceeds the allowed size limit.")

    return validate_json_bytes(decompressed)


def verify_compressed_payload(payload):
    """Verify compressed and original payload integrity."""

    if not isinstance(payload, CompressedPayload):
        raise CompressionError("Expected a CompressedPayload instance.")

    if not isinstance(payload.body, bytes):
        raise CompressionError("Compressed payload body must be bytes.")

    for size in (
        payload.original_size_bytes,
        payload.compressed_size_bytes,
    ):
        if type(size) is not int or size <= 0:
            raise CompressionError("Invalid payload size metadata.")

    for digest in (
        payload.original_sha256,
        payload.compressed_sha256,
    ):
        if (
            not isinstance(digest, str)
            or len(digest) != 64
            or any(c not in "0123456789abcdef" for c in digest)
        ):
            raise CompressionError("Invalid SHA-256 metadata.")

    if len(payload.body) != payload.compressed_size_bytes:
        raise CompressionError("Compressed payload size mismatch.")

    actual_compressed_hash = calculate_sha256(payload.body)

    if not hmac.compare_digest(
        actual_compressed_hash,
        payload.compressed_sha256,
    ):
        raise CompressionError("Compressed payload SHA-256 mismatch.")

    original = decompress_json_bytes(payload.body)

    if len(original) != payload.original_size_bytes:
        raise CompressionError("Original payload size mismatch.")

    actual_original_hash = calculate_sha256(original)

    if not hmac.compare_digest(
        actual_original_hash,
        payload.original_sha256,
    ):
        raise CompressionError("Original payload SHA-256 mismatch.")

    return original
