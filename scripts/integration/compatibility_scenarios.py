"""Synthetic Supabase S3 compatibility scenarios."""

import base64
import gzip
import hashlib
import hmac

from scripts.integration.verify_supabase_s3_compatibility import (
    CompatibilityTestError,
    CompatibilityProviderError,
    build_test_key,
)

SYNTHETIC_PAYLOAD = b'{"synthetic":true,"test":"compatibility"}'

SYNTHETIC_METADATA = {
    "synthetic": "true",
    "purpose": "compatibility-testing",
}


def calculate_checksum(body: bytes) -> str:
    """Calculate a Base64-encoded SHA-256 checksum."""

    return base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")


def require(condition: bool, message: str) -> None:
    """Stop testing when a required condition fails."""

    if condition is not True:
        raise CompatibilityTestError(message)


def verify_response_status(response, expected=200):
    """Validate a successful provider response."""

    require(
        isinstance(response, dict),
        "Invalid provider response.",
    )

    metadata = response.get("ResponseMetadata")

    require(
        isinstance(metadata, dict),
        "Invalid provider response metadata.",
    )

    status = metadata.get("HTTPStatusCode")

    require(
        type(status) is int and status == expected,
        "Unexpected provider HTTP status.",
    )


def verify_metadata(response, expected):
    """Verify expected custom metadata fields."""

    metadata = response.get("Metadata")

    require(
        isinstance(metadata, dict),
        "Provider metadata is missing.",
    )

    for name, value in expected.items():
        require(
            metadata.get(name) == value,
            "Provider metadata mismatch.",
        )


def verify_object(
    *,
    operations,
    key,
    body,
    content_type,
    metadata=None,
):
    """Verify stored content using HEAD and GET."""

    head = operations.head_object(key=key)

    verify_response_status(head)

    require(
        head.get("ContentLength") == len(body),
        "Stored object length mismatch.",
    )

    require(
        head.get("ContentType") == content_type,
        "Stored object content type mismatch.",
    )

    if metadata is not None:
        verify_metadata(head, metadata)

    downloaded = operations.get_object(key=key)

    verify_response_status(downloaded)

    actual_body = downloaded.get("Body")

    require(
        isinstance(actual_body, bytes),
        "Invalid downloaded object body.",
    )

    require(
        hmac.compare_digest(actual_body, body),
        "Downloaded object content mismatch.",
    )

    require(
        downloaded.get("ContentType") == content_type,
        "Downloaded content type mismatch.",
    )

    if metadata is not None:
        verify_metadata(downloaded, metadata)

    return actual_body


# ============================================================
# SCENARIO 1: CUSTOM METADATA
# ============================================================


def test_metadata_compatibility(*, operations, run_id):
    key = build_test_key(
        run_id=run_id,
        filename="metadata_test.json",
    )

    response = operations.put_object(
        key=key,
        body=SYNTHETIC_PAYLOAD,
        content_type="application/json",
        metadata=SYNTHETIC_METADATA,
    )

    verify_response_status(response)

    verify_object(
        operations=operations,
        key=key,
        body=SYNTHETIC_PAYLOAD,
        content_type="application/json",
        metadata=SYNTHETIC_METADATA,
    )

    return "passed"


# ============================================================
# SCENARIO 2: SHA-256 CHECKSUM
# ============================================================


def test_checksum_compatibility(*, operations, run_id):
    key = build_test_key(
        run_id=run_id,
        filename="checksum_test.json",
    )

    checksum = calculate_checksum(SYNTHETIC_PAYLOAD)

    response = operations.put_object(
        key=key,
        body=SYNTHETIC_PAYLOAD,
        content_type="application/json",
        checksum_sha256=checksum,
    )

    verify_response_status(response)

    downloaded = verify_object(
        operations=operations,
        key=key,
        body=SYNTHETIC_PAYLOAD,
        content_type="application/json",
    )

    require(
        hmac.compare_digest(
            calculate_checksum(downloaded),
            checksum,
        ),
        "Downloaded SHA-256 checksum mismatch.",
    )

    return "passed"


# ============================================================
# SCENARIO 3: CONDITIONAL WRITES
# ============================================================


def test_conditional_write_compatibility(
    *,
    operations,
    run_id,
):
    key = build_test_key(
        run_id=run_id,
        filename="conditional_write_test.json",
    )

    response = operations.put_object(
        key=key,
        body=SYNTHETIC_PAYLOAD,
        content_type="application/json",
        conditional=True,
    )

    verify_response_status(response)

    replacement = b'{"synthetic":true,"replacement":true}'

    try:
        operations.put_object(
            key=key,
            body=replacement,
            content_type="application/json",
            conditional=True,
        )

    except CompatibilityProviderError as error:
        require(
            error.http_status == 412 and error.category == "precondition_failed",
            "Conditional write rejection was inconclusive.",
        )

    else:
        raise CompatibilityTestError(
            "Provider did not reject a duplicate " "conditional upload."
        )

    verify_object(
        operations=operations,
        key=key,
        body=SYNTHETIC_PAYLOAD,
        content_type="application/json",
    )

    return "passed"


# ============================================================
# SCENARIO 4: GZIP COMPRESSION
# ============================================================


def test_compression_compatibility(*, operations, run_id):
    key = build_test_key(
        run_id=run_id,
        filename="compression_test.json.gz",
    )

    compressed = gzip.compress(
        SYNTHETIC_PAYLOAD,
        mtime=0,
    )

    response = operations.put_object(
        key=key,
        body=compressed,
        content_type="application/gzip",
    )

    verify_response_status(response)

    downloaded = verify_object(
        operations=operations,
        key=key,
        body=compressed,
        content_type="application/gzip",
    )

    require(
        gzip.decompress(downloaded) == SYNTHETIC_PAYLOAD,
        "GZIP decompression mismatch.",
    )

    return "passed"


# ============================================================
# SCENARIO 5: COMBINED COMPATIBILITY
# ============================================================


def test_combined_compatibility(*, operations, run_id):
    key = build_test_key(
        run_id=run_id,
        filename="combined_test.json.gz",
    )

    compressed = gzip.compress(
        SYNTHETIC_PAYLOAD,
        mtime=0,
    )

    checksum = calculate_checksum(compressed)

    response = operations.put_object(
        key=key,
        body=compressed,
        content_type="application/gzip",
        metadata=SYNTHETIC_METADATA,
        conditional=True,
        checksum_sha256=checksum,
    )

    verify_response_status(response)

    downloaded = verify_object(
        operations=operations,
        key=key,
        body=compressed,
        content_type="application/gzip",
        metadata=SYNTHETIC_METADATA,
    )

    require(
        hmac.compare_digest(
            calculate_checksum(downloaded),
            checksum,
        ),
        "Combined checksum verification failed.",
    )

    require(
        gzip.decompress(downloaded) == SYNTHETIC_PAYLOAD,
        "Combined decompression verification failed.",
    )

    return "passed"


# ============================================================
# SCENARIO REGISTRY
# ============================================================


COMPATIBILITY_SCENARIOS = (
    ("metadata", test_metadata_compatibility),
    ("checksum", test_checksum_compatibility),
    ("conditional_write", test_conditional_write_compatibility),
    ("compression", test_compression_compatibility),
    ("combined", test_combined_compatibility),
)
