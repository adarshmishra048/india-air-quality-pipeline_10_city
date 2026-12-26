"""Unit tests for deterministic Supabase GZIP compression."""

import gzip
import hashlib
import json

from dataclasses import FrozenInstanceError, replace

import pytest

import supabase_integration.compression as compression

from supabase_integration.compression import (
    CompressedPayload,
    CompressionError,
    calculate_sha256,
    validate_json_bytes,
    serialize_json,
    compress_json_bytes,
    compress_json,
    decompress_json_bytes,
    verify_compressed_payload,
)


@pytest.fixture
def sample_payload():
    return {
        "source": "openaq",
        "city": "delhi",
        "parameter": "pm25",
        "unit": "µg/m³",
        "measurements": [
            {
                "sensor_id": 12234778,
                "value": 155.59,
            }
            for _ in range(100)
        ],
    }


@pytest.fixture
def compressed_payload(sample_payload):
    return compress_json(sample_payload)


# ============================================================
# SHA-256 TESTS
# ============================================================


def test_sha256_known_value():
    assert calculate_sha256(b"abc") == (
        "ba7816bf8f01cfea414140de5dae2223" "b00361a396177a9cb410ff61f20015ad"
    )


def test_sha256_empty_bytes():
    assert calculate_sha256(b"") == (hashlib.sha256(b"").hexdigest())


@pytest.mark.parametrize(
    "value",
    [None, "abc", 123, True, bytearray(b"abc"), {}],
)
def test_sha256_invalid_input(value):
    with pytest.raises(CompressionError):
        calculate_sha256(value)


# ============================================================
# JSON VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "data",
    [
        b"{}",
        b"[]",
        b"null",
        b"true",
        b"123",
        b'"hello"',
        b' { "value": 10 } ',
        '{"unit":"µg/m³"}'.encode("utf-8"),
    ],
)
def test_valid_json_bytes(data):
    assert validate_json_bytes(data) == data


@pytest.mark.parametrize(
    "data",
    [
        None,
        "",
        "{}",
        123,
        True,
        {},
        bytearray(b"{}"),
        b"",
        b" ",
        b"{",
        b"not-json",
        b"\xff\xfe",
        b'{"value": NaN}',
        b'{"value": Infinity}',
        b'{"value": -Infinity}',
        b'{"value": 10,}',
        b"{}{}",
    ],
)
def test_invalid_json_bytes(data):
    with pytest.raises(CompressionError):
        validate_json_bytes(data)


def test_uncompressed_size_limit(monkeypatch):
    monkeypatch.setattr(
        compression,
        "MAX_UNCOMPRESSED_SIZE_BYTES",
        10,
    )

    with pytest.raises(
        CompressionError,
        match="uncompressed size limit",
    ):
        validate_json_bytes(b'{"value":12345}')


def test_exact_uncompressed_size_limit(monkeypatch):
    data = b'{"value":12345}'

    monkeypatch.setattr(
        compression,
        "MAX_UNCOMPRESSED_SIZE_BYTES",
        len(data),
    )

    assert validate_json_bytes(data) == data


# ============================================================
# JSON SERIALIZATION TESTS
# ============================================================


def test_deterministic_key_order():
    first = {"b": 2, "a": 1}
    second = {"a": 1, "b": 2}

    assert serialize_json(first) == serialize_json(second)
    assert serialize_json(first) == b'{"a":1,"b":2}'


def test_unicode_preservation():
    payload = {
        "city": "दिल्ली",
        "unit": "µg/m³",
    }

    serialized = serialize_json(payload)

    assert json.loads(serialized.decode("utf-8")) == payload
    assert "दिल्ली".encode("utf-8") in serialized
    assert "µg/m³".encode("utf-8") in serialized


def test_compact_serialization():
    assert serialize_json({"a": [1, 2, 3]}) == (b'{"a":[1,2,3]}')


@pytest.mark.parametrize(
    "payload",
    [
        {"value": float("nan")},
        {"value": float("inf")},
        {"value": float("-inf")},
        {"value": {1, 2, 3}},
        {"value": object()},
        {"value": b"bytes"},
        {"value": "\ud800"},
    ],
)
def test_invalid_serialization(payload):
    with pytest.raises(CompressionError):
        serialize_json(payload)


def test_circular_reference():
    payload = []
    payload.append(payload)

    with pytest.raises(CompressionError):
        serialize_json(payload)


# ============================================================
# GZIP COMPRESSION TESTS
# ============================================================


def test_compressed_payload_type(compressed_payload):
    assert isinstance(
        compressed_payload,
        CompressedPayload,
    )


def test_deterministic_compression(sample_payload):
    first = compress_json(sample_payload)
    second = compress_json(sample_payload)

    assert first == second
    assert first.body == second.body


def test_gzip_magic_header(compressed_payload):
    assert compressed_payload.body.startswith(b"\x1f\x8b")


def test_zero_gzip_timestamp(compressed_payload):
    assert compressed_payload.body[4:8] == (b"\x00\x00\x00\x00")


def test_original_bytes_preserved():
    original = b' { "value": 155.59 } \n'

    payload = compress_json_bytes(original)

    assert gzip.decompress(payload.body) == original


def test_original_size(
    sample_payload,
    compressed_payload,
):
    assert compressed_payload.original_size_bytes == (
        len(serialize_json(sample_payload))
    )


def test_compressed_size(compressed_payload):
    assert compressed_payload.compressed_size_bytes == (len(compressed_payload.body))


def test_original_sha256(
    sample_payload,
    compressed_payload,
):
    expected = hashlib.sha256(serialize_json(sample_payload)).hexdigest()

    assert compressed_payload.original_sha256 == expected


def test_compressed_sha256(compressed_payload):
    expected = hashlib.sha256(compressed_payload.body).hexdigest()

    assert compressed_payload.compressed_sha256 == expected


def test_compression_ratio(compressed_payload):
    expected = (
        compressed_payload.compressed_size_bytes
        / compressed_payload.original_size_bytes
    )

    assert compressed_payload.compression_ratio == expected


def test_storage_savings(compressed_payload):
    assert compressed_payload.savings_percentage > 0

    assert compressed_payload.compressed_size_bytes < (
        compressed_payload.original_size_bytes
    )


def test_small_payload_can_expand():
    payload = compress_json({})

    assert payload.compressed_size_bytes > (payload.original_size_bytes)

    assert payload.savings_percentage < 0


def test_compressed_size_limit(monkeypatch):
    monkeypatch.setattr(
        compression,
        "MAX_OBJECT_SIZE_BYTES",
        10,
    )

    with pytest.raises(
        CompressionError,
        match="storage object limit",
    ):
        compress_json({"value": 155.59})


def test_exact_compressed_size_limit(monkeypatch):
    original = b'{"value":155.59}'
    payload = compress_json_bytes(original)

    monkeypatch.setattr(
        compression,
        "MAX_OBJECT_SIZE_BYTES",
        payload.compressed_size_bytes,
    )

    assert compress_json_bytes(original) == payload


def test_payload_is_immutable(compressed_payload):
    with pytest.raises(FrozenInstanceError):
        compressed_payload.body = b"modified"


def test_payload_body_excluded_from_repr(
    compressed_payload,
):
    assert repr(compressed_payload.body) not in (repr(compressed_payload))


def test_payload_summary(compressed_payload):
    summary = compressed_payload.summary()

    assert summary["compression"] == "gzip"
    assert summary["compression_level"] == 9

    assert summary["original_size_bytes"] == (compressed_payload.original_size_bytes)

    assert summary["compressed_size_bytes"] == (
        compressed_payload.compressed_size_bytes
    )

    assert summary["original_sha256"] == (compressed_payload.original_sha256)

    assert summary["compressed_sha256"] == (compressed_payload.compressed_sha256)

    assert summary["compression_ratio"] == round(
        compressed_payload.compression_ratio,
        6,
    )

    assert summary["savings_percentage"] == (compressed_payload.savings_percentage)

    assert "body" not in summary


# ============================================================
# GZIP DECOMPRESSION TESTS
# ============================================================


def test_successful_decompression(
    sample_payload,
    compressed_payload,
):
    assert decompress_json_bytes(compressed_payload.body) == serialize_json(
        sample_payload
    )


@pytest.mark.parametrize(
    "data",
    [
        None,
        "",
        "gzip",
        123,
        True,
        {},
        bytearray(b"gzip"),
        b"",
        b"not-gzip",
        b"\x1f\x8b",
    ],
)
def test_invalid_compressed_input(data):
    with pytest.raises(CompressionError):
        decompress_json_bytes(data)


def test_truncated_gzip(compressed_payload):
    truncated = compressed_payload.body[:-8]

    with pytest.raises(CompressionError):
        decompress_json_bytes(truncated)


def test_corrupted_gzip_checksum(compressed_payload):
    corrupted = bytearray(compressed_payload.body)

    corrupted[-8] ^= 0xFF

    with pytest.raises(CompressionError):
        decompress_json_bytes(bytes(corrupted))


@pytest.mark.parametrize(
    "original",
    [
        b"not-json",
        b"\xff\xfe",
        b"",
        b'{"value":NaN}',
    ],
)
def test_gzip_with_invalid_json(original):
    compressed = gzip.compress(original, mtime=0)

    with pytest.raises(CompressionError):
        decompress_json_bytes(compressed)


def test_decompression_input_size_limit(
    monkeypatch,
    compressed_payload,
):
    monkeypatch.setattr(
        compression,
        "MAX_OBJECT_SIZE_BYTES",
        compressed_payload.compressed_size_bytes - 1,
    )

    with pytest.raises(
        CompressionError,
        match="storage object limit",
    ):
        decompress_json_bytes(compressed_payload.body)


def test_bounded_decompression(monkeypatch):
    original = b'"' + b"a" * 10_000 + b'"'

    compressed = gzip.compress(original, mtime=0)

    monkeypatch.setattr(
        compression,
        "MAX_UNCOMPRESSED_SIZE_BYTES",
        100,
    )

    with pytest.raises(
        CompressionError,
        match="Decompressed payload exceeds",
    ):
        decompress_json_bytes(compressed)


def test_exact_decompression_limit(monkeypatch):
    original = b'{"value":155.59}'
    compressed = gzip.compress(original, mtime=0)

    monkeypatch.setattr(
        compression,
        "MAX_UNCOMPRESSED_SIZE_BYTES",
        len(original),
    )

    assert decompress_json_bytes(compressed) == original


# ============================================================
# INTEGRITY VERIFICATION TESTS
# ============================================================


def test_successful_integrity_verification(
    sample_payload,
    compressed_payload,
):
    restored = verify_compressed_payload(compressed_payload)

    assert restored == serialize_json(sample_payload)


@pytest.mark.parametrize(
    "payload",
    [None, {}, b"gzip", "gzip", 123, True],
)
def test_invalid_payload_type(payload):
    with pytest.raises(CompressionError):
        verify_compressed_payload(payload)


def test_invalid_payload_body(compressed_payload):
    modified = replace(
        compressed_payload,
        body="not-bytes",
    )

    with pytest.raises(
        CompressionError,
        match="body must be bytes",
    ):
        verify_compressed_payload(modified)


@pytest.mark.parametrize(
    "attribute",
    [
        "original_size_bytes",
        "compressed_size_bytes",
    ],
)
@pytest.mark.parametrize(
    "value",
    [0, -1, True, None, "100", 1.5],
)
def test_invalid_size_metadata(
    compressed_payload,
    attribute,
    value,
):
    modified = replace(
        compressed_payload,
        **{attribute: value},
    )

    with pytest.raises(
        CompressionError,
        match="Invalid payload size metadata",
    ):
        verify_compressed_payload(modified)


@pytest.mark.parametrize(
    "attribute",
    [
        "original_sha256",
        "compressed_sha256",
    ],
)
@pytest.mark.parametrize(
    "value",
    [
        None,
        123,
        "",
        "a" * 63,
        "a" * 65,
        "g" * 64,
        "A" * 64,
    ],
)
def test_invalid_hash_metadata(
    compressed_payload,
    attribute,
    value,
):
    modified = replace(
        compressed_payload,
        **{attribute: value},
    )

    with pytest.raises(
        CompressionError,
        match="Invalid SHA-256 metadata",
    ):
        verify_compressed_payload(modified)


def test_compressed_size_mismatch(compressed_payload):
    modified = replace(
        compressed_payload,
        compressed_size_bytes=(compressed_payload.compressed_size_bytes + 1),
    )

    with pytest.raises(
        CompressionError,
        match="Compressed payload size mismatch",
    ):
        verify_compressed_payload(modified)


def test_original_size_mismatch(compressed_payload):
    modified = replace(
        compressed_payload,
        original_size_bytes=(compressed_payload.original_size_bytes + 1),
    )

    with pytest.raises(
        CompressionError,
        match="Original payload size mismatch",
    ):
        verify_compressed_payload(modified)


def test_compressed_hash_mismatch(compressed_payload):
    modified = replace(
        compressed_payload,
        compressed_sha256="0" * 64,
    )

    with pytest.raises(
        CompressionError,
        match="Compressed payload SHA-256 mismatch",
    ):
        verify_compressed_payload(modified)


def test_original_hash_mismatch(compressed_payload):
    modified = replace(
        compressed_payload,
        original_sha256="0" * 64,
    )

    with pytest.raises(
        CompressionError,
        match="Original payload SHA-256 mismatch",
    ):
        verify_compressed_payload(modified)


def test_modified_compressed_body(compressed_payload):
    corrupted = bytearray(compressed_payload.body)
    corrupted[-1] ^= 0xFF

    modified = replace(
        compressed_payload,
        body=bytes(corrupted),
    )

    with pytest.raises(
        CompressionError,
        match="Compressed payload SHA-256 mismatch",
    ):
        verify_compressed_payload(modified)


def test_corrupted_body_with_updated_hash(
    compressed_payload,
):
    corrupted = bytearray(compressed_payload.body)
    corrupted[-8] ^= 0xFF
    corrupted = bytes(corrupted)

    modified = replace(
        compressed_payload,
        body=corrupted,
        compressed_sha256=calculate_sha256(corrupted),
    )

    with pytest.raises(
        CompressionError,
        match="Invalid or corrupted GZIP payload",
    ):
        verify_compressed_payload(modified)
