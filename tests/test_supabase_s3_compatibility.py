"""Automated tests for controlled Supabase compatibility testing."""

import base64
import hashlib
import io

from dataclasses import replace
from unittest.mock import Mock

import pytest

from botocore.exceptions import ClientError

from scripts.integration import (
    verify_supabase_s3_compatibility as module,
)

from supabase_integration.s3_config import SupabaseS3Config

TEST_RUN_ID = "20261226T120000123456Z_abcdef123456"

TEST_ENDPOINT = "https://abcdefghijklmnopqrst.storage.supabase.co" "/storage/v1/s3"

TEST_PAYLOAD = b'{"synthetic":true}'


# ============================================================
# FIXTURES AND NETWORK PROTECTION
# ============================================================


@pytest.fixture(autouse=True)
def block_real_cloud(monkeypatch):
    """Prevent real boto3 client creation."""

    blocked = Mock(
        side_effect=AssertionError("Real cloud client creation is prohibited.")
    )

    monkeypatch.setattr(module.boto3, "client", blocked)

    monkeypatch.delenv(
        module.CLOUD_EXECUTION_ENV_VAR,
        raising=False,
    )

    yield blocked

    blocked.assert_not_called()


@pytest.fixture
def config(monkeypatch):
    """Use synthetic credentials and a synthetic endpoint."""

    monkeypatch.setattr(
        module,
        "EXPECTED_ENDPOINT",
        TEST_ENDPOINT,
    )

    return SupabaseS3Config(
        endpoint=TEST_ENDPOINT,
        region=module.EXPECTED_REGION,
        bucket=module.EXPECTED_BUCKET,
        access_key_id="synthetic-access-key",
        secret_access_key="synthetic-secret-key",
    )


@pytest.fixture
def budget():
    return module.CloudOperationBudget(
        run_id=TEST_RUN_ID,
    )


@pytest.fixture
def key():
    return module.build_test_key(
        run_id=TEST_RUN_ID,
        filename="metadata_test.json",
    )


@pytest.fixture
def client():
    return Mock()


@pytest.fixture
def operations(
    monkeypatch,
    config,
    budget,
    client,
):
    monkeypatch.setenv(
        module.CLOUD_EXECUTION_ENV_VAR,
        "true",
    )

    arguments = module.parse_arguments(
        [
            module.CLOUD_EXECUTION_FLAG,
        ]
    )

    return module.ControlledS3Operations(
        client=client,
        config=config,
        budget=budget,
        arguments=arguments,
    )


# ============================================================
# CONFIGURATION VALIDATION
# ============================================================


def test_valid_configuration(config):
    module.validate_test_config(config)


@pytest.mark.parametrize(
    "field,value",
    [
        (
            "endpoint",
            "https://zyxwvutsrqponmlkjihg.storage.supabase.co" "/storage/v1/s3",
        ),
        ("region", "us-east-1"),
        ("bucket", "another-bucket"),
    ],
)
def test_unexpected_destination(config, field, value):
    with pytest.raises(ValueError):
        # Either the configuration constructor or the
        # compatibility validator must reject the destination.
        try:
            modified = replace(config, **{field: value})
            module.validate_test_config(modified)
        except module.CompatibilityTestError as error:
            raise ValueError("Unexpected destination.") from error


@pytest.mark.parametrize(
    "config",
    [None, {}, [], "", 123],
)
def test_invalid_configuration_type(config):
    with pytest.raises(module.CompatibilityTestError):
        module.validate_test_config(config)


# ============================================================
# RUN ID AND OBJECT KEY VALIDATION
# ============================================================


def test_generated_run_ids_are_unique():
    run_ids = {module.generate_test_run_id() for _ in range(100)}

    assert len(run_ids) == 100

    for run_id in run_ids:
        module.validate_run_id(run_id)


@pytest.mark.parametrize(
    "filename",
    [
        "metadata_test.json",
        "checksum_test.json",
        "conditional_write_test.json",
        "compression_test.json.gz",
        "combined_test.json.gz",
    ],
)
def test_allowed_filenames(filename):
    key = module.build_test_key(
        run_id=TEST_RUN_ID,
        filename=filename,
    )

    assert key == (f"{module.TEST_PREFIX}/" f"run_id={TEST_RUN_ID}/{filename}")


@pytest.mark.parametrize(
    "filename",
    [
        "",
        "../metadata_test.json",
        "production.json",
        "raw.json",
        "/metadata_test.json",
        None,
        123,
        [],
    ],
)
def test_invalid_filenames(filename):
    with pytest.raises(module.CompatibilityTestError):
        module.build_test_key(
            run_id=TEST_RUN_ID,
            filename=filename,
        )


@pytest.mark.parametrize(
    "run_id",
    ["", "../production", "invalid", None, 123],
)
def test_invalid_run_ids(run_id):
    with pytest.raises(module.CompatibilityTestError):
        module.build_test_key(
            run_id=run_id,
            filename="metadata_test.json",
        )


# ============================================================
# PAYLOAD VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "body",
    [
        b"a",
        TEST_PAYLOAD,
        b"x" * module.MAX_TEST_OBJECT_SIZE_BYTES,
    ],
)
def test_valid_payloads(body):
    module.validate_test_payload(body)


@pytest.mark.parametrize(
    "body",
    [
        b"",
        "",
        "text",
        None,
        123,
        bytearray(b"data"),
        b"x" * (module.MAX_TEST_OBJECT_SIZE_BYTES + 1),
    ],
)
def test_invalid_payloads(body):
    with pytest.raises(module.CompatibilityTestError):
        module.validate_test_payload(body)


# ============================================================
# OPERATION BUDGET
# ============================================================


def test_initial_budget(budget):
    summary = budget.summary()

    assert summary["unique_objects"] == 0
    assert summary["upload_attempts"] == 0
    assert summary["read_attempts"] == 0
    assert summary["total_requests"] == 0
    assert summary["deletion_allowed"] is False


def test_upload_reservation(budget, key):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    summary = budget.summary()

    assert summary["unique_objects"] == 1
    assert summary["upload_attempts"] == 1
    assert summary["upload_bytes_reserved"] == len(TEST_PAYLOAD)


def test_repeated_upload_counts_one_unique_object(
    budget,
    key,
):
    for _ in range(2):
        budget.reserve_upload(
            key=key,
            body=TEST_PAYLOAD,
        )

    assert budget.unique_objects == 1
    assert budget.total_requests == 2


def test_upload_budget_exhaustion(budget, key):
    for _ in range(module.MAX_UPLOAD_ATTEMPTS):
        budget.reserve_upload(
            key=key,
            body=TEST_PAYLOAD,
        )

    before = budget.summary()

    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_upload(
            key=key,
            body=TEST_PAYLOAD,
        )

    assert budget.summary() == before


def test_read_before_upload_blocked(budget, key):
    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_read(
            key=key,
            maximum_download_bytes=0,
        )

    assert budget.total_requests == 0


def test_read_budget_exhaustion(budget, key):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    for _ in range(module.MAX_READ_ATTEMPTS):
        budget.reserve_read(
            key=key,
            maximum_download_bytes=0,
        )

    before = budget.summary()

    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_read(
            key=key,
            maximum_download_bytes=0,
        )

    assert budget.summary() == before


@pytest.mark.parametrize(
    "size",
    [
        -1,
        True,
        False,
        None,
        "100",
        1.5,
        module.MAX_TEST_OBJECT_SIZE_BYTES + 2,
    ],
)
def test_invalid_download_reservations(
    budget,
    key,
    size,
):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    before = budget.summary()

    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_read(
            key=key,
            maximum_download_bytes=size,
        )

    assert budget.summary() == before


def test_cross_run_upload_blocked(budget):
    foreign_key = module.build_test_key(
        run_id=module.generate_test_run_id(),
        filename="metadata_test.json",
    )

    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_upload(
            key=foreign_key,
            body=TEST_PAYLOAD,
        )

    assert budget.total_requests == 0


def test_budget_deletion_blocked(budget, key):
    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_delete(key=key)

    assert budget.total_requests == 0


def test_cumulative_download_budget(budget, key):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    size = module.MAX_TEST_OBJECT_SIZE_BYTES + 1

    allowed = module.MAX_TOTAL_DOWNLOAD_BYTES // size

    for _ in range(allowed):
        budget.reserve_read(
            key=key,
            maximum_download_bytes=size,
        )

    before = budget.summary()

    with pytest.raises(module.CompatibilityTestError):
        budget.reserve_read(
            key=key,
            maximum_download_bytes=size,
        )

    assert budget.summary() == before


# ============================================================
# CLOUD AUTHORIZATION
# ============================================================


def test_default_cloud_execution_disabled():
    arguments = module.parse_arguments([])

    assert module.resolve_cloud_authorization(arguments) is False


def test_flag_without_environment_blocked():
    arguments = module.parse_arguments(
        [
            module.CLOUD_EXECUTION_FLAG,
        ]
    )

    with pytest.raises(module.CompatibilityTestError):
        module.resolve_cloud_authorization(arguments)


@pytest.mark.parametrize(
    "value",
    ["TRUE", "True", "false", "1", "", " true "],
)
def test_invalid_cloud_environment(
    monkeypatch,
    value,
):
    monkeypatch.setenv(
        module.CLOUD_EXECUTION_ENV_VAR,
        value,
    )

    arguments = module.parse_arguments(
        [
            module.CLOUD_EXECUTION_FLAG,
        ]
    )

    with pytest.raises(module.CompatibilityTestError):
        module.resolve_cloud_authorization(arguments)


def test_explicit_cloud_authorization(monkeypatch):
    monkeypatch.setenv(
        module.CLOUD_EXECUTION_ENV_VAR,
        "true",
    )

    arguments = module.parse_arguments(
        [
            module.CLOUD_EXECUTION_FLAG,
        ]
    )

    assert module.resolve_cloud_authorization(arguments) is True


def test_authorization_revoked(
    operations,
    monkeypatch,
    client,
    key,
):
    monkeypatch.delenv(
        module.CLOUD_EXECUTION_ENV_VAR,
    )

    with pytest.raises(module.CompatibilityTestError):
        operations.put_object(
            key=key,
            body=TEST_PAYLOAD,
            content_type="application/json",
        )

    client.put_object.assert_not_called()


# ============================================================
# CONTROLLED UPLOADS
# ============================================================


def test_successful_upload(
    operations,
    client,
    config,
    key,
):
    operations.put_object(
        key=key,
        body=TEST_PAYLOAD,
        content_type="application/json",
    )

    client.put_object.assert_called_once_with(
        Bucket=config.bucket,
        Key=key,
        Body=TEST_PAYLOAD,
        ContentType="application/json",
        ContentLength=len(TEST_PAYLOAD),
    )


def test_conditional_upload(operations, client, key):
    operations.put_object(
        key=key,
        body=TEST_PAYLOAD,
        content_type="application/json",
        conditional=True,
    )

    request = client.put_object.call_args.kwargs

    assert request["IfNoneMatch"] == "*"


def test_metadata_upload(operations, client, key):
    metadata = {"synthetic": "true"}

    operations.put_object(
        key=key,
        body=TEST_PAYLOAD,
        content_type="application/json",
        metadata=metadata,
    )

    request = client.put_object.call_args.kwargs

    assert request["Metadata"] == metadata
    assert request["Metadata"] is not metadata


def test_checksum_upload(operations, client, key):
    checksum = base64.b64encode(hashlib.sha256(TEST_PAYLOAD).digest()).decode("ascii")

    operations.put_object(
        key=key,
        body=TEST_PAYLOAD,
        content_type="application/json",
        checksum_sha256=checksum,
    )

    request = client.put_object.call_args.kwargs

    assert request["ChecksumAlgorithm"] == "SHA256"
    assert request["ChecksumSHA256"] == checksum


@pytest.mark.parametrize(
    "checksum",
    [
        "",
        "invalid-base64",
        123,
        base64.b64encode(b"short").decode("ascii"),
        base64.b64encode(b"x" * 32).decode("ascii"),
    ],
)
def test_invalid_checksum_blocked(
    operations,
    client,
    key,
    checksum,
):
    with pytest.raises(module.CompatibilityTestError):
        operations.put_object(
            key=key,
            body=TEST_PAYLOAD,
            content_type="application/json",
            checksum_sha256=checksum,
        )

    client.put_object.assert_not_called()

    assert operations.summary()["total_requests"] == 0


@pytest.mark.parametrize(
    "metadata",
    [
        [],
        "",
        123,
        {"key": 123},
        {123: "value"},
    ],
)
def test_invalid_metadata_blocked(
    operations,
    client,
    key,
    metadata,
):
    with pytest.raises(module.CompatibilityTestError):
        operations.put_object(
            key=key,
            body=TEST_PAYLOAD,
            content_type="application/json",
            metadata=metadata,
        )

    client.put_object.assert_not_called()


@pytest.mark.parametrize(
    "content_type",
    ["text/plain", "application/xml", "", None],
)
def test_invalid_content_type(
    operations,
    client,
    key,
    content_type,
):
    with pytest.raises(module.CompatibilityTestError):
        operations.put_object(
            key=key,
            body=TEST_PAYLOAD,
            content_type=content_type,
        )

    client.put_object.assert_not_called()


# ============================================================
# CONTROLLED DOWNLOADS
# ============================================================


def test_successful_download(
    operations,
    budget,
    client,
    key,
):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    stream = io.BytesIO(TEST_PAYLOAD)

    client.get_object.return_value = {
        "Body": stream,
        "ContentLength": len(TEST_PAYLOAD),
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
    }

    response = operations.get_object(key=key)

    assert response["Body"] == TEST_PAYLOAD
    assert stream.closed is True


@pytest.mark.parametrize(
    "length",
    [
        0,
        -1,
        True,
        None,
        "100",
        module.MAX_TEST_OBJECT_SIZE_BYTES + 1,
    ],
)
def test_invalid_download_length(
    operations,
    budget,
    client,
    key,
    length,
):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    stream = io.BytesIO(TEST_PAYLOAD)

    client.get_object.return_value = {
        "Body": stream,
        "ContentLength": length,
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
    }

    with pytest.raises(module.CompatibilityTestError):
        operations.get_object(key=key)

    assert stream.closed is True


@pytest.mark.parametrize(
    "length_difference",
    [-1, 1],
)
def test_download_length_mismatch(
    operations,
    budget,
    client,
    key,
    length_difference,
):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    stream = io.BytesIO(TEST_PAYLOAD)

    client.get_object.return_value = {
        "Body": stream,
        "ContentLength": (len(TEST_PAYLOAD) + length_difference),
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
    }

    with pytest.raises(module.CompatibilityTestError):
        operations.get_object(key=key)

    assert stream.closed is True


def test_download_read_failure(
    operations,
    budget,
    client,
    key,
):
    budget.reserve_upload(
        key=key,
        body=TEST_PAYLOAD,
    )

    stream = Mock()

    stream.read.side_effect = OSError("synthetic-sensitive-error")

    client.get_object.return_value = {
        "Body": stream,
        "ContentLength": len(TEST_PAYLOAD),
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
    }

    with pytest.raises(module.CompatibilityProviderError) as error:
        operations.get_object(key=key)

    assert error.value.category == "stream_read_failure"
    assert "synthetic-sensitive-error" not in str(error.value)

    stream.close.assert_called_once()


# ============================================================
# PROVIDER ERROR SANITIZATION
# ============================================================


@pytest.mark.parametrize(
    "status,code,category",
    [
        (412, "PreconditionFailed", "precondition_failed"),
        (409, "Conflict", "conflict"),
        (401, "Unauthorized", "authorization_failed"),
        (403, "AccessDenied", "authorization_failed"),
        (404, "NotFound", "not_found"),
        (400, "BadDigest", "checksum_rejected"),
        (400, "InvalidRequest", "request_rejected"),
        (429, "TooManyRequests", "rate_limited"),
        (500, "InternalError", "provider_failure"),
    ],
)
def test_provider_error_categories(
    operations,
    client,
    key,
    status,
    code,
    category,
):
    client.put_object.side_effect = ClientError(
        {
            "Error": {
                "Code": code,
                "Message": "synthetic-sensitive-error",
            },
            "ResponseMetadata": {
                "HTTPStatusCode": status,
            },
        },
        "PutObject",
    )

    with pytest.raises(module.CompatibilityProviderError) as error:
        operations.put_object(
            key=key,
            body=TEST_PAYLOAD,
            content_type="application/json",
        )

    assert error.value.category == category
    assert error.value.http_status == status

    assert "synthetic-sensitive-error" not in str(error.value)

    assert operations.summary()["upload_attempts"] == 1

    client.put_object.assert_called_once()


def test_controlled_deletion_blocked(
    operations,
    client,
    key,
):
    with pytest.raises(module.CompatibilityTestError):
        operations.delete_object(key=key)

    client.delete_object.assert_not_called()

    assert operations.summary()["total_requests"] == 0
