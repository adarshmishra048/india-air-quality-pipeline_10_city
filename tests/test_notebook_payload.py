"""Offline dynamic notebook payload verification tests."""

import gzip
import io
import json
from copy import deepcopy

import pytest

from databricks_integration import notebook_payload as p
from databricks_integration import notebook_parameters as n

from tests.test_notebook_parameters import (
    prohibit_cloud_execution,
)


def make_payload(payload):

    original = json.dumps(
        payload,
        separators=(",", ":"),
    ).encode("utf-8")

    compressed = gzip.compress(
        original,
        mtime=0,
    )

    obj = {
        "city_id": "delhi",
        "sensor_id": 1001,
        "location_id": 2001,
        "page_number": 1,
        "key": "offline-test-object.json.gz",
        "measurement_count": 2,
        "original_size_bytes": len(original),
        "compressed_size_bytes": len(compressed),
        "original_sha256": n.sha256(original),
        "compressed_sha256": n.sha256(compressed),
    }

    return original, compressed, obj


@pytest.fixture
def payload():

    return {
        "meta": {
            "page": 1,
            "found": 2,
        },
        "results": [
            {"value": 85.0},
            {"value": 95.0},
        ],
    }


@pytest.fixture
def sample(payload):

    return make_payload(payload)


@pytest.fixture
def response(sample):

    original, compressed, obj = sample

    return {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "ContentLength": len(compressed),
        "ContentType": "application/gzip",
        "Metadata": p.expected_object_metadata(obj),
        "Body": io.BytesIO(compressed),
    }


def test_valid_payload(sample):

    original, compressed, obj = sample

    assert (
        p.verify_object_payload(
            compressed,
            obj,
        )
        == original
    )


def test_valid_response(sample, response):

    original, _, obj = sample

    assert (
        p.verify_download_response(
            response,
            obj,
        )
        == original
    )

    assert response["Body"].closed


@pytest.mark.parametrize(
    "count",
    [1, 10, 50, 88, 96, 100],
)
def test_dynamic_measurement_counts(count):

    original, compressed, obj = make_payload(
        {
            "meta": {
                "page": 1,
                "found": count,
            },
            "results": [{"value": 85.0} for _ in range(count)],
        }
    )

    obj["measurement_count"] = count

    assert (
        p.verify_object_payload(
            compressed,
            obj,
        )
        == original
    )


@pytest.mark.parametrize(
    "field",
    [
        "original_sha256",
        "compressed_sha256",
    ],
)
def test_checksum_mismatch(sample, field):

    _, compressed, obj = sample

    obj[field] = "f" * 64

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


@pytest.mark.parametrize(
    "field",
    [
        "original_size_bytes",
        "compressed_size_bytes",
    ],
)
@pytest.mark.parametrize(
    "value",
    [0, -1, True, 1000001, "100"],
)
def test_invalid_sizes(sample, field, value):

    _, compressed, obj = sample

    obj[field] = value

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


@pytest.mark.parametrize(
    "field",
    sorted(n.EXPECTED_OBJECT_FIELDS),
)
def test_missing_object_field(sample, field):

    _, compressed, obj = sample

    obj.pop(field)

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


def test_extra_object_field(sample):

    _, compressed, obj = sample

    obj["unexpected"] = True

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


@pytest.mark.parametrize(
    "field,value",
    [
        ("page", 2),
        ("page", True),
        ("page", "1"),
        ("found", 3),
        ("found", 2.0),
        ("found", "2"),
    ],
)
def test_invalid_api_metadata(
    payload,
    field,
    value,
):

    payload["meta"][field] = value

    _, compressed, obj = make_payload(payload)

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


@pytest.mark.parametrize(
    "results",
    [
        [],
        None,
        {},
        [1, 2],
        [{"value": 85}],
    ],
)
def test_invalid_results(payload, results):

    payload["results"] = results

    _, compressed, obj = make_payload(payload)

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


def test_nonfinite_measurement(payload):

    payload["results"][0]["value"] = float("nan")

    _, compressed, obj = make_payload(payload)

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


def test_duplicate_json_keys(sample):

    _, _, obj = sample

    original = b'{"meta":{"page":1,"found":2},' b'"results":[{},{}],"results":[{},{}]}'

    compressed = gzip.compress(original, mtime=0)

    obj.update(
        {
            "original_size_bytes": len(original),
            "compressed_size_bytes": len(compressed),
            "original_sha256": n.sha256(original),
            "compressed_sha256": n.sha256(compressed),
        }
    )

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


def test_invalid_gzip(sample):

    _, _, obj = sample

    compressed = b"not-a-gzip-payload"

    obj["compressed_size_bytes"] = len(compressed)

    obj["compressed_sha256"] = n.sha256(compressed)

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


def test_decompression_overflow(sample):

    _, compressed, obj = sample

    obj["original_size_bytes"] -= 1

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


def test_decompression_underflow(sample):

    _, compressed, obj = sample

    obj["original_size_bytes"] += 1

    with pytest.raises(p.NotebookPayloadError):

        p.verify_object_payload(compressed, obj)


@pytest.mark.parametrize(
    "field,value",
    [
        ("ResponseMetadata", {}),
        ("ResponseMetadata", None),
        ("ResponseMetadata", {"HTTPStatusCode": 403}),
        ("ResponseMetadata", {"HTTPStatusCode": 200.0}),
        ("ContentLength", 0),
        ("ContentLength", True),
        ("ContentType", "application/json"),
        ("Metadata", {}),
        ("Metadata", None),
    ],
)
def test_invalid_response(
    sample,
    response,
    field,
    value,
):

    _, _, obj = sample

    response[field] = value

    with pytest.raises(p.NotebookPayloadError):

        p.verify_download_response(response, obj)

    assert response["Body"].closed


@pytest.mark.parametrize(
    "field",
    [
        "sha256",
        "original-sha256",
        "original-size-bytes",
        "stored-size-bytes",
        "compression",
    ],
)
def test_invalid_object_metadata(
    sample,
    response,
    field,
):

    _, _, obj = sample

    response["Metadata"][field] = "invalid"

    with pytest.raises(p.NotebookPayloadError):

        p.verify_download_response(response, obj)

    assert response["Body"].closed


@pytest.mark.parametrize(
    "data,expected",
    [
        (b"abc", 2),
        (b"abc", 4),
        (b"", 1),
    ],
)
def test_stream_size_mismatch(data, expected):

    with pytest.raises(p.NotebookPayloadError):

        p.read_bounded_stream(
            io.BytesIO(data),
            expected,
            maximum_size=100,
        )


def test_bounded_read():

    stream = io.BytesIO(b"x" * 10000)

    with pytest.raises(p.NotebookPayloadError):

        p.read_bounded_stream(
            stream,
            100,
            maximum_size=100,
        )

    assert stream.tell() == 101


def test_oversized_stream_chunk():

    class InvalidStream:

        def read(self, size):

            return b"x" * (size + 1)

    with pytest.raises(p.NotebookPayloadError):

        p.read_bounded_stream(
            InvalidStream(),
            100,
            maximum_size=100,
        )


def test_invalid_stream_type():

    class InvalidStream:

        def read(self, size):

            return "not-bytes"

    with pytest.raises(p.NotebookPayloadError):

        p.read_bounded_stream(
            InvalidStream(),
            100,
            maximum_size=100,
        )


def test_independent_size_ceiling():

    with pytest.raises(p.NotebookPayloadError):

        p.read_bounded_stream(
            io.BytesIO(b"abc"),
            101,
            maximum_size=100,
        )


def test_payload_metadata_not_mutated(sample):

    _, compressed, obj = sample

    before = deepcopy(obj)

    p.verify_object_payload(compressed, obj)

    assert obj == before
