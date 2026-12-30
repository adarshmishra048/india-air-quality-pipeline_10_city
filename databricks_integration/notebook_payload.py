"""Bounded payload verification for dynamic notebook ingestion."""

import gzip
import io
import json

from databricks_integration import notebook_parameters as n

READ_CHUNK_SIZE = 4096


class NotebookPayloadError(RuntimeError):
    """Invalid or unsafe download payload."""


def require(condition, message):

    if not condition:
        raise NotebookPayloadError(message)


def read_bounded_stream(
    stream,
    expected_size,
    *,
    maximum_size,
):

    require(
        type(maximum_size) is int and 1 <= maximum_size <= n.MAX_RAW_PER_OBJECT,
        "Invalid independent size ceiling.",
    )

    require(
        type(expected_size) is int and 1 <= expected_size <= maximum_size,
        "Invalid expected payload size.",
    )

    require(
        callable(getattr(stream, "read", None)),
        "Invalid payload stream.",
    )

    result = bytearray()

    limit = expected_size + 1

    while len(result) < limit:

        requested = min(
            READ_CHUNK_SIZE,
            limit - len(result),
        )

        chunk = stream.read(requested)

        require(
            type(chunk) is bytes,
            "Invalid response body type.",
        )

        require(
            len(chunk) <= requested,
            "Response exceeded requested size.",
        )

        if not chunk:
            break

        result.extend(chunk)

    require(
        len(result) == expected_size,
        "Payload size mismatch.",
    )

    return bytes(result)


def validate_payload_metadata(obj):

    require(
        type(obj) is dict and set(obj) == n.EXPECTED_OBJECT_FIELDS,
        "Invalid object metadata schema.",
    )

    require(
        type(obj["compressed_size_bytes"]) is int
        and 1 <= obj["compressed_size_bytes"] <= n.MAX_COMPRESSED_PER_OBJECT,
        "Invalid compressed size.",
    )

    require(
        type(obj["original_size_bytes"]) is int
        and 1 <= obj["original_size_bytes"] <= n.MAX_RAW_PER_OBJECT,
        "Invalid original size.",
    )

    require(
        type(obj["measurement_count"]) is int
        and 1 <= obj["measurement_count"] <= n.MAX_MEASUREMENTS_PER_OBJECT,
        "Invalid measurement count.",
    )

    require(
        type(obj["page_number"]) is int and obj["page_number"] == 1,
        "Invalid page number.",
    )

    try:

        n.validate_checksum(obj["compressed_sha256"])

        n.validate_checksum(obj["original_sha256"])

    except n.NotebookParameterError as exc:

        raise NotebookPayloadError("Invalid payload checksum.") from exc


def verify_object_payload(compressed, obj):

    validate_payload_metadata(obj)

    require(
        type(compressed) is bytes,
        "Invalid compressed payload type.",
    )

    require(
        len(compressed) == obj["compressed_size_bytes"],
        "Compressed size mismatch.",
    )

    require(
        n.sha256(compressed) == obj["compressed_sha256"],
        "Compressed checksum mismatch.",
    )

    try:

        with gzip.GzipFile(
            fileobj=io.BytesIO(compressed),
            mode="rb",
        ) as stream:

            original = read_bounded_stream(
                stream,
                obj["original_size_bytes"],
                maximum_size=n.MAX_RAW_PER_OBJECT,
            )

    except NotebookPayloadError:

        raise

    except Exception as exc:

        raise NotebookPayloadError("Invalid gzip payload.") from exc

    require(
        n.sha256(original) == obj["original_sha256"],
        "Original checksum mismatch.",
    )

    try:

        payload = json.loads(
            original.decode("utf-8"),
            object_pairs_hook=n.reject_duplicate_keys,
            parse_constant=n.reject_json_constant,
        )

        # Reject nonfinite numeric values, including
        # floating-point overflow during JSON parsing.
        n.canonical(payload)

    except (
        ValueError,
        TypeError,
        RecursionError,
        n.NotebookParameterError,
    ) as exc:

        raise NotebookPayloadError("Invalid JSON payload.") from exc

    require(
        type(payload) is dict,
        "Invalid payload structure.",
    )

    results = payload.get("results")

    require(
        type(results) is list,
        "Missing measurement results.",
    )

    require(
        len(results) == obj["measurement_count"],
        "Measurement count mismatch.",
    )

    require(
        all(type(row) is dict for row in results),
        "Invalid measurement record.",
    )

    meta = payload.get("meta")

    require(
        type(meta) is dict,
        "Missing API metadata.",
    )

    require(
        type(meta.get("page")) is int and meta["page"] == obj["page_number"],
        "Page number mismatch.",
    )

    require(
        type(meta.get("found")) is int and meta["found"] == obj["measurement_count"],
        "API measurement total mismatch.",
    )

    return original


def expected_object_metadata(obj):

    validate_payload_metadata(obj)

    return {
        "sha256": obj["compressed_sha256"],
        "original-sha256": obj["original_sha256"],
        "original-size-bytes": str(obj["original_size_bytes"]),
        "stored-size-bytes": str(obj["compressed_size_bytes"]),
        "compression": "gzip",
    }


def verify_download_response(response, obj):
    """Validate an existing response without issuing requests."""

    stream = None

    try:

        require(
            type(response) is dict,
            "Invalid download response.",
        )

        stream = response.get("Body")

        validate_payload_metadata(obj)

        require(
            callable(getattr(stream, "read", None))
            and callable(getattr(stream, "close", None)),
            "Invalid response stream.",
        )

        response_metadata = response.get("ResponseMetadata")

        require(
            type(response_metadata) is dict,
            "Missing response metadata.",
        )

        status = response_metadata.get("HTTPStatusCode")

        require(
            type(status) is int and status == 200,
            "Unexpected HTTP status.",
        )

        content_length = response.get("ContentLength")

        require(
            type(content_length) is int
            and content_length == obj["compressed_size_bytes"],
            "Content-Length mismatch.",
        )

        require(
            response.get("ContentType") == "application/gzip",
            "Content-Type mismatch.",
        )

        metadata = response.get("Metadata")

        require(
            type(metadata) is dict,
            "Missing object metadata.",
        )

        for field, expected in expected_object_metadata(obj).items():

            require(
                metadata.get(field) == expected,
                f"Object metadata mismatch: {field}.",
            )

        compressed = read_bounded_stream(
            stream,
            obj["compressed_size_bytes"],
            maximum_size=n.MAX_COMPRESSED_PER_OBJECT,
        )

        return verify_object_payload(
            compressed,
            obj,
        )

    finally:

        if callable(getattr(stream, "close", None)):

            stream.close()
