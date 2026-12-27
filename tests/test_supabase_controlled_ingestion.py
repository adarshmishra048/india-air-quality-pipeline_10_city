"""Automated tests for controlled historical OpenAQ ingestion."""

import base64
import hashlib
import io
import json

from copy import deepcopy
from dataclasses import replace
from unittest.mock import Mock

import pytest

from botocore.exceptions import (
    ClientError,
    ReadTimeoutError,
    EndpointConnectionError,
)

from supabase_integration import controlled_ingestion as ingestion

from supabase_integration.s3_config import SupabaseS3Config

from supabase_integration.s3_keys import build_measurement_key

# ============================================================
# SYNTHETIC TEST CONSTANTS
# ============================================================

TEST_ENDPOINT = "https://abcdefghijklmnopqrst.storage.supabase.co" "/storage/v1/s3"

TEST_REGION = "ap-northeast-1"

TEST_BUCKET = "air-quality-raw"

TEST_ACCESS_KEY = "synthetic-access-key"

TEST_SECRET_KEY = "synthetic-secret-key"

TEST_DATE = "2026-12-15"

TEST_CITY = "delhi"

TEST_SENSOR_ID = 12234778

TEST_PARAMETER = "pm25"

TEST_RUN_ID = "20261227T120000123456Z_abcdef123456"

TEST_MEASUREMENT_COUNT = 88


# ============================================================
# GLOBAL CLOUD EXECUTION GUARD
# ============================================================


@pytest.fixture(autouse=True)
def block_real_boto3_client(monkeypatch):
    """Prevent real cloud client construction."""

    blocked_client = Mock(
        side_effect=AssertionError(
            "Real cloud client construction is prohibited "
            "during controlled ingestion tests."
        )
    )

    monkeypatch.setattr(
        "boto3.client",
        blocked_client,
    )

    yield blocked_client


@pytest.fixture(autouse=True)
def isolate_cloud_authorization(monkeypatch):
    """Prevent inherited cloud execution authorization."""

    monkeypatch.delenv(
        ingestion.CLOUD_EXECUTION_ENV_VAR,
        raising=False,
    )


# ============================================================
# CONFIGURATION FIXTURES
# ============================================================


@pytest.fixture
def config(monkeypatch):
    """Return an isolated synthetic storage configuration."""

    monkeypatch.setattr(
        ingestion,
        "EXPECTED_ENDPOINT",
        TEST_ENDPOINT,
    )

    return SupabaseS3Config(
        endpoint=TEST_ENDPOINT,
        region=TEST_REGION,
        bucket=TEST_BUCKET,
        access_key_id=TEST_ACCESS_KEY,
        secret_access_key=TEST_SECRET_KEY,
    )


@pytest.fixture
def authorized_environment(monkeypatch):
    """Authorize simulated execution for one test."""

    monkeypatch.setenv(
        ingestion.CLOUD_EXECUTION_ENV_VAR,
        "true",
    )


# ============================================================
# SYNTHETIC HISTORICAL PAYLOAD
# ============================================================


@pytest.fixture
def measurement_payload():
    """Return a synthetic OpenAQ-style measurement page."""

    return {
        "meta": {
            "name": "openaq-api",
            "website": "/",
            "page": 1,
            "limit": 100,
            "found": TEST_MEASUREMENT_COUNT,
        },
        "results": [
            {
                "value": float(100 + index),
                "parameter": {
                    "id": 2,
                    "name": "pm25",
                    "units": "µg/m³",
                },
                "flagInfo": {
                    "hasFlags": False,
                },
            }
            for index in range(TEST_MEASUREMENT_COUNT)
        ],
    }


@pytest.fixture
def pilot_source(
    tmp_path,
    monkeypatch,
    measurement_payload,
):
    """Create an isolated source file with known integrity."""

    source_path = tmp_path / "synthetic_measurements.json"

    original_body = json.dumps(
        measurement_payload,
        ensure_ascii=False,
        indent=4,
    ).encode("utf-8")

    source_path.write_bytes(original_body)

    original_sha256 = hashlib.sha256(original_body).hexdigest()

    monkeypatch.setattr(
        ingestion,
        "PILOT_SOURCE_PATH",
        source_path,
    )

    monkeypatch.setattr(
        ingestion,
        "PILOT_SOURCE_SHA256",
        original_sha256,
    )

    monkeypatch.setattr(
        ingestion,
        "PILOT_ORIGINAL_SIZE_BYTES",
        len(original_body),
    )

    monkeypatch.setattr(
        ingestion,
        "PILOT_MEASUREMENT_COUNT",
        TEST_MEASUREMENT_COUNT,
    )

    return source_path


# ============================================================
# OBJECT KEY AND PREPARED PAYLOAD FIXTURES
# ============================================================


@pytest.fixture
def measurement_key():
    """Return a valid controlled ingestion object key."""

    return build_measurement_key(
        parameter=TEST_PARAMETER,
        measurement_date=TEST_DATE,
        city=TEST_CITY,
        sensor_id=TEST_SENSOR_ID,
        run_id=TEST_RUN_ID,
        page_number=1,
    )


@pytest.fixture
def prepared(config, pilot_source):
    """Prepare the synthetic historical payload."""

    return ingestion.prepare_pilot_upload(
        config=config,
        run_id=TEST_RUN_ID,
    )


@pytest.fixture
def budget(measurement_key):
    """Return a fresh operation budget."""

    return ingestion.IngestionOperationBudget(
        expected_key=measurement_key,
    )


# ============================================================
# MOCK CLIENT FIXTURES
# ============================================================


@pytest.fixture
def mock_client():
    """Return an isolated mocked S3 client."""

    client = Mock()

    client.put_object.return_value = {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
    }

    return client


@pytest.fixture
def valid_metadata(prepared):
    """Return expected object integrity metadata."""

    return {
        "sha256": prepared.sha256_hex,
        "original-sha256": prepared.original_sha256_hex,
        "original-size-bytes": str(prepared.original_size_bytes),
        "stored-size-bytes": str(prepared.size_bytes),
        "compression": prepared.compression,
    }


@pytest.fixture
def valid_download(prepared, valid_metadata):
    """Return a valid downloaded-object representation."""

    return {
        "status": "downloaded_unverified",
        "bucket": prepared.bucket,
        "key": prepared.key,
        "http_status": 200,
        "content_type": prepared.content_type,
        "size_bytes": prepared.size_bytes,
        "body": prepared.body,
        "metadata": valid_metadata.copy(),
        "integrity_verified": False,
    }


@pytest.fixture
def provider_download_response(
    prepared,
    valid_metadata,
):
    """Return a simulated S3 GET response."""

    return {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "Body": io.BytesIO(prepared.body),
        "ContentLength": prepared.size_bytes,
        "ContentType": prepared.content_type,
        "Metadata": valid_metadata.copy(),
    }


# ============================================================
# CONFIGURATION VALIDATION TESTS
# ============================================================


def test_valid_ingestion_config(config):
    ingestion.validate_ingestion_config(config)


@pytest.mark.parametrize(
    "invalid_config",
    [
        None,
        {},
        "invalid",
        123,
        True,
    ],
)
def test_invalid_config_type(invalid_config):
    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.validate_ingestion_config(invalid_config)


@pytest.mark.parametrize(
    "field, invalid_value",
    [
        (
            "endpoint",
            "https://zyxwvutsrqponmlkjihg.storage.supabase.co" "/storage/v1/s3",
        ),
        ("region", "us-east-1"),
        ("bucket", "unauthorized-bucket"),
        ("allow_overwrite", True),
        ("production_enabled", True),
        ("cloud_read_enabled", True),
        ("cloud_write_enabled", True),
        ("max_object_size_bytes", 99999),
    ],
)
def test_unsafe_ingestion_config(
    config,
    field,
    invalid_value,
):
    # Create an independent configuration instance.
    unsafe_config = deepcopy(config)

    # Deliberately simulate a corrupted configuration
    # to test the ingestion validator independently.
    object.__setattr__(
        unsafe_config,
        field,
        invalid_value,
    )

    assert getattr(unsafe_config, field) == invalid_value

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.validate_ingestion_config(unsafe_config)


def test_minimum_object_size_limit(config):
    minimum_config = deepcopy(config)

    object.__setattr__(
        minimum_config,
        "max_object_size_bytes",
        ingestion.MAX_COMPRESSED_SIZE_BYTES,
    )

    assert minimum_config.max_object_size_bytes == ingestion.MAX_COMPRESSED_SIZE_BYTES

    ingestion.validate_ingestion_config(minimum_config)


# ============================================================
# CLOUD AUTHORIZATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "flag, environment_value, expected",
    [
        (False, None, False),
        (False, "true", False),
        (False, "false", False),
        (False, "", False),
        (True, "true", True),
    ],
)
def test_valid_authorization_states(
    flag,
    environment_value,
    expected,
):
    environment = {}

    if environment_value is not None:
        environment[ingestion.CLOUD_EXECUTION_ENV_VAR] = environment_value

    result = ingestion.validate_cloud_authorization(
        execute_cloud_ingestion=flag,
        environ=environment,
    )

    assert result is expected


@pytest.mark.parametrize(
    "environment_value",
    [
        None,
        "",
        "false",
        "TRUE",
        "True",
        "1",
        "yes",
        " true ",
        "true ",
        " true",
        "true\n",
    ],
)
def test_invalid_environment_authorization(
    environment_value,
):
    environment = {}

    if environment_value is not None:
        environment[ingestion.CLOUD_EXECUTION_ENV_VAR] = environment_value

    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.validate_cloud_authorization(
            execute_cloud_ingestion=True,
            environ=environment,
        )


@pytest.mark.parametrize(
    "invalid_flag",
    [
        None,
        0,
        1,
        "true",
        "false",
        [],
        {},
    ],
)
def test_invalid_authorization_flag(invalid_flag):
    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.validate_cloud_authorization(
            execute_cloud_ingestion=invalid_flag,
            environ={
                ingestion.CLOUD_EXECUTION_ENV_VAR: "true",
            },
        )


@pytest.mark.parametrize(
    "invalid_environment",
    [
        [],
        "true",
        123,
        True,
    ],
)
def test_invalid_environment_type(
    invalid_environment,
):
    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.validate_cloud_authorization(
            execute_cloud_ingestion=True,
            environ=invalid_environment,
        )


def test_authorization_from_process_environment(
    authorized_environment,
):
    result = ingestion.validate_cloud_authorization(
        execute_cloud_ingestion=True,
    )

    assert result is True


def test_missing_process_environment_authorization():
    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.validate_cloud_authorization(
            execute_cloud_ingestion=True,
        )


def test_unauthorized_runner_never_builds_client(
    monkeypatch,
    block_real_boto3_client,
):
    client_factory = Mock()

    monkeypatch.setattr(
        ingestion,
        "build_controlled_s3_client",
        client_factory,
    )

    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.run_controlled_ingestion(
            execute_cloud_ingestion=True,
        )

    client_factory.assert_not_called()

    block_real_boto3_client.assert_not_called()


# ============================================================
# PAYLOAD PREPARATION TESTS
# ============================================================


def test_prepare_pilot_upload(
    prepared,
    pilot_source,
    measurement_key,
    block_real_boto3_client,
):
    original_body = pilot_source.read_bytes()

    assert prepared.bucket == TEST_BUCKET
    assert prepared.key == measurement_key
    assert prepared.content_type == "application/gzip"
    assert prepared.compression == "gzip"

    assert type(prepared.body) is bytes
    assert prepared.size_bytes == len(prepared.body)
    assert prepared.original_size_bytes == len(original_body)

    assert prepared.original_sha256_hex == hashlib.sha256(original_body).hexdigest()

    assert prepared.sha256_hex == hashlib.sha256(prepared.body).hexdigest()

    assert 0 < prepared.size_bytes <= ingestion.MAX_COMPRESSED_SIZE_BYTES

    block_real_boto3_client.assert_not_called()


def test_prepared_payload_round_trip(
    prepared,
    pilot_source,
    measurement_payload,
):
    import gzip

    restored_body = gzip.decompress(prepared.body)

    assert restored_body == pilot_source.read_bytes()

    restored_payload = json.loads(restored_body)

    assert restored_payload == measurement_payload

    assert len(restored_payload["results"]) == 88


def test_payload_preparation_preserves_source(
    config,
    pilot_source,
):
    original_body = pilot_source.read_bytes()

    ingestion.prepare_pilot_upload(
        config=config,
        run_id=TEST_RUN_ID,
    )

    assert pilot_source.read_bytes() == original_body


def test_payload_preparation_is_deterministic(
    config,
    pilot_source,
):
    first = ingestion.prepare_pilot_upload(
        config=config,
        run_id=TEST_RUN_ID,
    )

    second = ingestion.prepare_pilot_upload(
        config=config,
        run_id=TEST_RUN_ID,
    )

    assert first.key == second.key
    assert first.body == second.body
    assert first.sha256_hex == second.sha256_hex
    assert first.original_sha256_hex == second.original_sha256_hex


def test_payload_preparation_rejects_wrong_source_checksum(
    config,
    pilot_source,
    monkeypatch,
):
    monkeypatch.setattr(
        ingestion,
        "PILOT_SOURCE_SHA256",
        "0" * 64,
    )

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.prepare_pilot_upload(
            config=config,
            run_id=TEST_RUN_ID,
        )


def test_payload_preparation_rejects_wrong_source_size(
    config,
    pilot_source,
    monkeypatch,
):
    monkeypatch.setattr(
        ingestion,
        "PILOT_ORIGINAL_SIZE_BYTES",
        pilot_source.stat().st_size + 1,
    )

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.prepare_pilot_upload(
            config=config,
            run_id=TEST_RUN_ID,
        )


def test_payload_preparation_rejects_modified_source(
    config,
    pilot_source,
):
    original_body = pilot_source.read_bytes()

    modified_body = original_body.replace(
        b"100.0",
        b"999.0",
        1,
    )

    assert modified_body != original_body
    assert len(modified_body) == len(original_body)

    pilot_source.write_bytes(modified_body)

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.prepare_pilot_upload(
            config=config,
            run_id=TEST_RUN_ID,
        )


def test_payload_preparation_rejects_unsafe_config(
    config,
    pilot_source,
    block_real_boto3_client,
):
    unsafe_config = deepcopy(config)

    object.__setattr__(
        unsafe_config,
        "production_enabled",
        True,
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.prepare_pilot_upload(
            config=unsafe_config,
            run_id=TEST_RUN_ID,
        )

    block_real_boto3_client.assert_not_called()


# ============================================================
# OPERATION BUDGET TESTS
# ============================================================


def test_initial_operation_budget(budget):
    summary = budget.summary()

    assert summary["upload_attempts"] == 0
    assert summary["download_attempts"] == 0
    assert summary["cloud_requests_reserved"] == 0
    assert summary["upload_bytes_reserved"] == 0
    assert summary["download_bytes_reserved"] == 0
    assert summary["delete_requests"] == 0

    assert summary["maximum_upload_attempts"] == 1
    assert summary["maximum_download_attempts"] == 1
    assert summary["maximum_cloud_requests"] == 2
    assert summary["maximum_upload_bytes"] == 100000
    assert summary["maximum_download_bytes"] == 100001
    assert summary["maximum_automatic_retries"] == 0


def test_reserve_valid_upload(budget, prepared):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 0
    assert summary["cloud_requests_reserved"] == 1
    assert summary["upload_bytes_reserved"] == prepared.size_bytes


def test_second_upload_is_blocked(budget, prepared):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionBudgetError):
        budget.reserve_upload(
            key=prepared.key,
            body=prepared.body,
        )

    assert budget.summary() == previous_summary


def test_upload_with_wrong_key_is_blocked(
    budget,
    prepared,
):
    previous_summary = budget.summary()

    wrong_key = prepared.key.replace(
        "page_0001.json.gz",
        "page_0002.json.gz",
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        budget.reserve_upload(
            key=wrong_key,
            body=prepared.body,
        )

    assert budget.summary() == previous_summary


@pytest.mark.parametrize(
    "invalid_body",
    [
        None,
        "",
        "synthetic-data",
        123,
        True,
        bytearray(b"data"),
        b"",
    ],
)
def test_invalid_upload_body_is_blocked(
    budget,
    measurement_key,
    invalid_body,
):
    previous_summary = budget.summary()

    expected_error = (
        ingestion.IngestionBudgetError
        if type(invalid_body) is bytes
        else ingestion.IngestionSafetyError
    )

    with pytest.raises(expected_error):
        budget.reserve_upload(
            key=measurement_key,
            body=invalid_body,
        )

    assert budget.summary() == previous_summary


def test_oversized_upload_is_blocked(
    budget,
    measurement_key,
):
    oversized_body = b"x" * (ingestion.MAX_COMPRESSED_SIZE_BYTES + 1)

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionBudgetError):
        budget.reserve_upload(
            key=measurement_key,
            body=oversized_body,
        )

    assert budget.summary() == previous_summary


def test_maximum_upload_size_is_allowed(
    budget,
    measurement_key,
):
    maximum_body = b"x" * (ingestion.MAX_COMPRESSED_SIZE_BYTES)

    budget.reserve_upload(
        key=measurement_key,
        body=maximum_body,
    )

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["upload_bytes_reserved"] == 100000


def test_download_before_upload_is_blocked(
    budget,
    prepared,
):
    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionSafetyError):
        budget.reserve_download(
            key=prepared.key,
            maximum_download_bytes=prepared.size_bytes + 1,
        )

    assert budget.summary() == previous_summary


def test_reserve_valid_download(budget, prepared):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    budget.reserve_download(
        key=prepared.key,
        maximum_download_bytes=prepared.size_bytes + 1,
    )

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2

    assert summary["download_bytes_reserved"] == prepared.size_bytes + 1


def test_second_download_is_blocked(budget, prepared):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    budget.reserve_download(
        key=prepared.key,
        maximum_download_bytes=prepared.size_bytes + 1,
    )

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionBudgetError):
        budget.reserve_download(
            key=prepared.key,
            maximum_download_bytes=prepared.size_bytes + 1,
        )

    assert budget.summary() == previous_summary


def test_download_with_wrong_key_is_blocked(
    budget,
    prepared,
):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    previous_summary = budget.summary()

    wrong_key = prepared.key.replace(
        "page_0001.json.gz",
        "page_0002.json.gz",
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        budget.reserve_download(
            key=wrong_key,
            maximum_download_bytes=prepared.size_bytes + 1,
        )

    assert budget.summary() == previous_summary


@pytest.mark.parametrize(
    "invalid_size",
    [
        None,
        0,
        -1,
        True,
        False,
        "100",
        100.5,
        100002,
    ],
)
def test_invalid_download_size_is_blocked(
    budget,
    prepared,
    invalid_size,
):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionBudgetError):
        budget.reserve_download(
            key=prepared.key,
            maximum_download_bytes=invalid_size,
        )

    assert budget.summary() == previous_summary


def test_maximum_download_size_is_allowed(
    budget,
    prepared,
):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    budget.reserve_download(
        key=prepared.key,
        maximum_download_bytes=100001,
    )

    summary = budget.summary()

    assert summary["download_attempts"] == 1
    assert summary["download_bytes_reserved"] == 100001
    assert summary["cloud_requests_reserved"] == 2


@pytest.mark.parametrize(
    "after_upload",
    [False, True],
)
def test_delete_is_always_blocked(
    budget,
    prepared,
    after_upload,
):
    if after_upload:
        budget.reserve_upload(
            key=prepared.key,
            body=prepared.body,
        )

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionSafetyError):
        budget.reserve_delete(
            key=prepared.key,
        )

    assert budget.summary() == previous_summary
    assert budget.summary()["delete_requests"] == 0


def test_complete_operation_budget(
    budget,
    prepared,
    block_real_boto3_client,
):
    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    budget.reserve_download(
        key=prepared.key,
        maximum_download_bytes=prepared.size_bytes + 1,
    )

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2
    assert summary["upload_bytes_reserved"] == prepared.size_bytes
    assert summary["download_bytes_reserved"] == prepared.size_bytes + 1
    assert summary["delete_requests"] == 0

    block_real_boto3_client.assert_not_called()


# ============================================================
# CONTROLLED S3 CLIENT CONFIGURATION TESTS
# ============================================================


def test_controlled_client_configuration(
    config,
    authorized_environment,
    monkeypatch,
):
    client = Mock()
    client_factory = Mock(return_value=client)

    monkeypatch.setattr(
        "boto3.client",
        client_factory,
    )

    result = ingestion.build_controlled_s3_client(
        config=config,
        execute_cloud_ingestion=True,
    )

    assert result is client

    client_factory.assert_called_once()

    args = client_factory.call_args.args
    kwargs = client_factory.call_args.kwargs

    assert args == ("s3",)

    assert kwargs["endpoint_url"] == TEST_ENDPOINT
    assert kwargs["region_name"] == TEST_REGION
    assert kwargs["aws_access_key_id"] == TEST_ACCESS_KEY
    assert kwargs["aws_secret_access_key"] == TEST_SECRET_KEY
    assert kwargs["verify"] is True

    client_config = kwargs["config"]

    assert client_config.signature_version == "s3v4"

    assert client_config.connect_timeout == 10
    assert client_config.read_timeout == 20

    assert client_config.retries["total_max_attempts"] == 1
    assert client_config.retries["mode"] == "standard"

    assert client_config.s3["addressing_style"] == "path"

    assert client_config.request_checksum_calculation == "when_required"

    assert client_config.response_checksum_validation == "when_required"

    client.put_object.assert_not_called()
    client.get_object.assert_not_called()
    client.delete_object.assert_not_called()


def test_client_requires_environment_authorization(
    config,
    block_real_boto3_client,
):
    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.build_controlled_s3_client(
            config=config,
            execute_cloud_ingestion=True,
        )

    block_real_boto3_client.assert_not_called()


def test_client_requires_explicit_execution_flag(
    config,
    authorized_environment,
    block_real_boto3_client,
):
    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.build_controlled_s3_client(
            config=config,
            execute_cloud_ingestion=False,
        )

    block_real_boto3_client.assert_not_called()


@pytest.mark.parametrize(
    "field, invalid_value",
    [
        (
            "endpoint",
            "https://zyxwvutsrqponmlkjihg.storage.supabase.co" "/storage/v1/s3",
        ),
        ("region", "us-east-1"),
        ("bucket", "unauthorized-bucket"),
        ("allow_overwrite", True),
        ("production_enabled", True),
        ("cloud_read_enabled", True),
        ("cloud_write_enabled", True),
        ("max_object_size_bytes", 99999),
    ],
)
def test_client_rejects_unsafe_configuration(
    config,
    authorized_environment,
    block_real_boto3_client,
    field,
    invalid_value,
):
    unsafe_config = deepcopy(config)

    object.__setattr__(
        unsafe_config,
        field,
        invalid_value,
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.build_controlled_s3_client(
            config=unsafe_config,
            execute_cloud_ingestion=True,
        )

    block_real_boto3_client.assert_not_called()


def test_client_initialization_failure_is_sanitized(
    config,
    authorized_environment,
    monkeypatch,
):
    sensitive_message = (
        f"Provider initialization failed: " f"{TEST_ACCESS_KEY} {TEST_SECRET_KEY}"
    )

    client_factory = Mock(side_effect=RuntimeError(sensitive_message))

    monkeypatch.setattr(
        "boto3.client",
        client_factory,
    )

    with pytest.raises(ingestion.IngestionProviderError) as error:
        ingestion.build_controlled_s3_client(
            config=config,
            execute_cloud_ingestion=True,
        )

    error_message = str(error.value)

    assert TEST_ACCESS_KEY not in error_message
    assert TEST_SECRET_KEY not in error_message
    assert sensitive_message not in error_message

    client_factory.assert_called_once()


# ============================================================
# CONTROLLED UPLOAD TESTS
# ============================================================


def test_successful_controlled_upload(
    config,
    prepared,
    budget,
    mock_client,
    valid_metadata,
    authorized_environment,
    block_real_boto3_client,
):
    result = ingestion.upload_pilot_object(
        config=config,
        client=mock_client,
        prepared=prepared,
        budget=budget,
        execute_cloud_ingestion=True,
    )

    expected_checksum = base64.b64encode(hashlib.sha256(prepared.body).digest()).decode(
        "ascii"
    )

    mock_client.put_object.assert_called_once_with(
        Bucket=TEST_BUCKET,
        Key=prepared.key,
        Body=prepared.body,
        ContentType="application/gzip",
        ContentLength=prepared.size_bytes,
        IfNoneMatch="*",
        ChecksumAlgorithm="SHA256",
        ChecksumSHA256=expected_checksum,
        Metadata=valid_metadata,
    )

    assert result["status"] == "uploaded_unverified"
    assert result["bucket"] == TEST_BUCKET
    assert result["key"] == prepared.key
    assert result["http_status"] == 200
    assert result["size_bytes"] == prepared.size_bytes

    assert result["original_size_bytes"] == prepared.original_size_bytes

    assert result["sha256_hex"] == prepared.sha256_hex

    assert result["original_sha256_hex"] == prepared.original_sha256_hex

    assert result["conditional_write"] is True
    assert result["checksum_algorithm"] == "SHA256"
    assert result["integrity_verified"] is False

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 0
    assert summary["cloud_requests_reserved"] == 1
    assert summary["upload_bytes_reserved"] == prepared.size_bytes

    assert result["budget"] == summary

    mock_client.get_object.assert_not_called()
    mock_client.delete_object.assert_not_called()
    block_real_boto3_client.assert_not_called()


def test_upload_requires_environment_authorization(
    config,
    prepared,
    budget,
    mock_client,
):
    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_not_called()

    assert budget.summary() == previous_summary


def test_upload_requires_explicit_execution_flag(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=False,
        )

    mock_client.put_object.assert_not_called()

    assert budget.summary() == previous_summary


def test_upload_rejects_unsafe_configuration(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    unsafe_config = deepcopy(config)

    object.__setattr__(
        unsafe_config,
        "allow_overwrite",
        True,
    )

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.upload_pilot_object(
            config=unsafe_config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_not_called()

    assert budget.summary() == previous_summary


def test_duplicate_upload_attempt_is_blocked(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    ingestion.upload_pilot_object(
        config=config,
        client=mock_client,
        prepared=prepared,
        budget=budget,
        execute_cloud_ingestion=True,
    )

    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_called_once()

    assert budget.summary() == previous_summary


@pytest.mark.parametrize(
    "provider_response",
    [
        None,
        [],
        "invalid-response",
        {},
        {"ResponseMetadata": None},
        {"ResponseMetadata": {}},
        {"ResponseMetadata": {"HTTPStatusCode": 201}},
        {"ResponseMetadata": {"HTTPStatusCode": 403}},
        {"ResponseMetadata": {"HTTPStatusCode": 500}},
        {"ResponseMetadata": {"HTTPStatusCode": "200"}},
        {"ResponseMetadata": {"HTTPStatusCode": True}},
    ],
)
def test_upload_rejects_invalid_provider_response(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
    provider_response,
):
    mock_client.put_object.return_value = provider_response

    with pytest.raises(ingestion.IngestionProviderError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 1
    assert summary["upload_bytes_reserved"] == prepared.size_bytes


def test_failed_upload_does_not_retry(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    mock_client.put_object.side_effect = ReadTimeoutError(
        endpoint_url=TEST_ENDPOINT,
    )

    with pytest.raises(ingestion.IngestionProviderError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()
    mock_client.delete_object.assert_not_called()

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 1

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_called_once()

    assert budget.summary() == summary


# ============================================================
# CONTROLLED DOWNLOAD TESTS
# ============================================================


@pytest.fixture
def uploaded_budget(budget, prepared):
    """Simulate a previously reserved upload."""

    budget.reserve_upload(
        key=prepared.key,
        body=prepared.body,
    )

    return budget


def test_successful_controlled_download(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    provider_download_response,
    valid_metadata,
    authorized_environment,
    block_real_boto3_client,
):
    response_stream = provider_download_response["Body"]

    mock_client.get_object.return_value = provider_download_response

    result = ingestion.download_pilot_object(
        config=config,
        client=mock_client,
        prepared=prepared,
        budget=uploaded_budget,
        execute_cloud_ingestion=True,
    )

    mock_client.get_object.assert_called_once_with(
        Bucket=TEST_BUCKET,
        Key=prepared.key,
    )

    assert result["status"] == "downloaded_unverified"
    assert result["bucket"] == TEST_BUCKET
    assert result["key"] == prepared.key
    assert result["http_status"] == 200
    assert result["content_type"] == "application/gzip"
    assert result["size_bytes"] == prepared.size_bytes
    assert result["body"] == prepared.body
    assert result["metadata"] == valid_metadata
    assert result["integrity_verified"] is False

    assert response_stream.closed is True

    summary = uploaded_budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2

    assert summary["download_bytes_reserved"] == prepared.size_bytes + 1

    assert result["budget"] == summary

    mock_client.put_object.assert_not_called()
    mock_client.delete_object.assert_not_called()
    block_real_boto3_client.assert_not_called()


@pytest.mark.parametrize(
    "execution_flag, environment_value",
    [
        (True, None),
        (True, "false"),
        (False, "true"),
        (False, None),
    ],
)
def test_download_requires_dual_authorization(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    monkeypatch,
    execution_flag,
    environment_value,
):
    if environment_value is not None:
        monkeypatch.setenv(
            ingestion.CLOUD_EXECUTION_ENV_VAR,
            environment_value,
        )

    previous_summary = uploaded_budget.summary()

    with pytest.raises(ingestion.IngestionAuthorizationError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=execution_flag,
        )

    mock_client.get_object.assert_not_called()

    assert uploaded_budget.summary() == previous_summary


def test_download_rejects_unsafe_configuration(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    authorized_environment,
):
    unsafe_config = deepcopy(config)

    object.__setattr__(
        unsafe_config,
        "production_enabled",
        True,
    )

    previous_summary = uploaded_budget.summary()

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.download_pilot_object(
            config=unsafe_config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_not_called()

    assert uploaded_budget.summary() == previous_summary


def test_controlled_download_before_upload_is_blocked(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    previous_summary = budget.summary()

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_not_called()

    assert budget.summary() == previous_summary


def test_duplicate_download_attempt_is_blocked(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    provider_download_response,
    authorized_environment,
):
    mock_client.get_object.return_value = provider_download_response

    ingestion.download_pilot_object(
        config=config,
        client=mock_client,
        prepared=prepared,
        budget=uploaded_budget,
        execute_cloud_ingestion=True,
    )

    previous_summary = uploaded_budget.summary()

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_called_once()

    assert uploaded_budget.summary() == previous_summary


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        [],
        "invalid-response",
        {},
    ],
)
def test_download_rejects_invalid_response(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    authorized_environment,
    invalid_response,
):
    mock_client.get_object.return_value = invalid_response

    with pytest.raises(ingestion.ControlledIngestionError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_called_once()

    summary = uploaded_budget.summary()

    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2


@pytest.mark.parametrize(
    "field, invalid_value",
    [
        ("ResponseMetadata", None),
        ("ResponseMetadata", {}),
        ("ResponseMetadata", {"HTTPStatusCode": 403}),
        ("ResponseMetadata", {"HTTPStatusCode": 500}),
        ("ResponseMetadata", {"HTTPStatusCode": "200"}),
        ("ResponseMetadata", {"HTTPStatusCode": True}),
        ("ContentLength", None),
        ("ContentLength", 0),
        ("ContentLength", -1),
        ("ContentLength", True),
        ("ContentLength", "100"),
        ("ContentLength", 100002),
        ("ContentType", None),
        ("ContentType", "application/json"),
        ("ContentType", "text/plain"),
        ("Metadata", None),
        ("Metadata", []),
    ],
)
def test_download_rejects_invalid_response_fields(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    provider_download_response,
    authorized_environment,
    field,
    invalid_value,
):
    response_stream = provider_download_response["Body"]

    provider_download_response[field] = invalid_value

    mock_client.get_object.return_value = provider_download_response

    with pytest.raises(ingestion.ControlledIngestionError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_called_once()

    assert response_stream.closed is True

    summary = uploaded_budget.summary()

    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2


@pytest.mark.parametrize(
    "body_mode",
    [
        "empty",
        "truncated",
        "trailing_bytes",
    ],
)
def test_download_rejects_incorrect_body_length(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    provider_download_response,
    authorized_environment,
    body_mode,
):
    if body_mode == "empty":
        invalid_body = b""

    elif body_mode == "truncated":
        invalid_body = prepared.body[:-1]

    else:
        invalid_body = prepared.body + b"x"

    provider_download_response["Body"].close()

    response_stream = io.BytesIO(invalid_body)

    provider_download_response["Body"] = response_stream

    mock_client.get_object.return_value = provider_download_response

    with pytest.raises(ingestion.ControlledIngestionError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    assert response_stream.closed is True

    mock_client.get_object.assert_called_once()

    assert uploaded_budget.summary()["download_attempts"] == 1


def test_download_stream_read_is_bounded(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    provider_download_response,
    authorized_environment,
):
    response_stream = provider_download_response["Body"]

    stream = Mock(wraps=response_stream)

    provider_download_response["Body"] = stream

    mock_client.get_object.return_value = provider_download_response

    result = ingestion.download_pilot_object(
        config=config,
        client=mock_client,
        prepared=prepared,
        budget=uploaded_budget,
        execute_cloud_ingestion=True,
    )

    assert result["body"] == prepared.body

    assert stream.read.call_count >= 1

    for read_call in stream.read.call_args_list:
        requested_bytes = read_call.args[0]

        assert type(requested_bytes) is int

        assert 0 < requested_bytes <= ingestion.DOWNLOAD_CHUNK_SIZE_BYTES

        assert requested_bytes <= prepared.size_bytes + 1

    stream.close.assert_called_once()

    assert response_stream.closed is True


def test_failed_download_does_not_retry(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    authorized_environment,
):
    mock_client.get_object.side_effect = ReadTimeoutError(
        endpoint_url=TEST_ENDPOINT,
    )

    with pytest.raises(ingestion.IngestionProviderError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_called_once()
    mock_client.delete_object.assert_not_called()

    previous_summary = uploaded_budget.summary()

    assert previous_summary["download_attempts"] == 1
    assert previous_summary["cloud_requests_reserved"] == 2

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_called_once()

    assert uploaded_budget.summary() == previous_summary


# ============================================================
# END-TO-END INTEGRITY VERIFICATION TESTS
# ============================================================


def test_successful_integrity_verification(
    prepared,
    valid_download,
    pilot_source,
    block_real_boto3_client,
):
    original_body = pilot_source.read_bytes()

    result = ingestion.verify_pilot_download(
        prepared=prepared,
        downloaded=valid_download,
    )

    assert result["status"] == "verified"
    assert result["bucket"] == TEST_BUCKET
    assert result["key"] == prepared.key

    assert result["city"] == TEST_CITY
    assert result["sensor_id"] == TEST_SENSOR_ID
    assert result["parameter"] == TEST_PARAMETER
    assert result["measurement_date"] == TEST_DATE

    assert result["measurement_count"] == TEST_MEASUREMENT_COUNT

    assert result["compressed_size_bytes"] == prepared.size_bytes

    assert result["original_size_bytes"] == prepared.original_size_bytes

    assert result["compressed_sha256_hex"] == prepared.sha256_hex

    assert result["original_sha256_hex"] == prepared.original_sha256_hex

    verification_fields = [
        "compressed_checksum_verified",
        "compressed_bytes_verified",
        "original_checksum_verified",
        "metadata_verified",
        "decompression_verified",
        "json_verified",
        "measurement_count_verified",
        "pagination_verified",
        "integrity_verified",
    ]

    for field in verification_fields:
        assert result[field] is True, field

    assert pilot_source.read_bytes() == original_body

    block_real_boto3_client.assert_not_called()


@pytest.mark.parametrize(
    "invalid_download",
    [
        None,
        [],
        "invalid-download",
        123,
        True,
        {},
    ],
)
def test_integrity_rejects_invalid_download(
    prepared,
    invalid_download,
):
    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=invalid_download,
        )


@pytest.mark.parametrize(
    "field, invalid_value",
    [
        ("status", "verified"),
        ("status", "failed"),
        ("bucket", "unauthorized-bucket"),
        ("key", "unauthorized-key.json.gz"),
        ("content_type", "application/json"),
        ("size_bytes", -1),
        ("size_bytes", 0),
        ("size_bytes", "invalid"),
        ("metadata", None),
        ("metadata", []),
    ],
)
def test_integrity_rejects_invalid_download_fields(
    prepared,
    valid_download,
    field,
    invalid_value,
):
    valid_download[field] = invalid_value

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


@pytest.mark.parametrize(
    "invalid_body",
    [
        None,
        "",
        "invalid-body",
        123,
        True,
        bytearray(b"invalid"),
        b"",
    ],
)
def test_integrity_rejects_invalid_body(
    prepared,
    valid_download,
    invalid_body,
):
    valid_download["body"] = invalid_body

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


def test_integrity_rejects_oversized_body(
    prepared,
    valid_download,
):
    oversized_body = b"x" * (ingestion.MAX_COMPRESSED_SIZE_BYTES + 1)

    valid_download["body"] = oversized_body
    valid_download["size_bytes"] = len(oversized_body)

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


@pytest.mark.parametrize(
    "corruption_mode",
    [
        "modified",
        "truncated",
        "trailing_bytes",
    ],
)
def test_integrity_rejects_corrupted_payload(
    prepared,
    valid_download,
    corruption_mode,
):
    original_body = prepared.body

    if corruption_mode == "modified":
        corrupted_body = bytearray(original_body)

        middle_index = len(corrupted_body) // 2

        corrupted_body[middle_index] ^= 1

        corrupted_body = bytes(corrupted_body)

        assert len(corrupted_body) == len(original_body)

    elif corruption_mode == "truncated":
        corrupted_body = original_body[:-1]

    else:
        corrupted_body = original_body + b"x"

    assert corrupted_body != original_body

    valid_download["body"] = corrupted_body
    valid_download["size_bytes"] = len(corrupted_body)

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


@pytest.mark.parametrize(
    "metadata_field",
    [
        "sha256",
        "original-sha256",
        "original-size-bytes",
        "stored-size-bytes",
        "compression",
    ],
)
def test_integrity_rejects_incorrect_metadata(
    prepared,
    valid_download,
    metadata_field,
):
    valid_download["metadata"][metadata_field] = "incorrect-value"

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


@pytest.mark.parametrize(
    "metadata_field",
    [
        "sha256",
        "original-sha256",
        "original-size-bytes",
        "stored-size-bytes",
        "compression",
    ],
)
def test_integrity_rejects_missing_metadata(
    prepared,
    valid_download,
    metadata_field,
):
    del valid_download["metadata"][metadata_field]

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


@pytest.mark.parametrize(
    "metadata_field",
    [
        "sha256",
        "original-sha256",
        "original-size-bytes",
        "stored-size-bytes",
        "compression",
    ],
)
def test_integrity_rejects_non_string_metadata(
    prepared,
    valid_download,
    metadata_field,
):
    valid_download["metadata"][metadata_field] = 123

    with pytest.raises(ingestion.IngestionIntegrityError):
        ingestion.verify_pilot_download(
            prepared=prepared,
            downloaded=valid_download,
        )


def test_integrity_verification_preserves_download(
    prepared,
    valid_download,
):
    original_download = deepcopy(valid_download)

    ingestion.verify_pilot_download(
        prepared=prepared,
        downloaded=valid_download,
    )

    assert valid_download == original_download


def test_integrity_verification_is_deterministic(
    prepared,
    valid_download,
):
    first_result = ingestion.verify_pilot_download(
        prepared=prepared,
        downloaded=valid_download,
    )

    second_result = ingestion.verify_pilot_download(
        prepared=prepared,
        downloaded=valid_download,
    )

    assert first_result == second_result

    assert first_result["integrity_verified"] is True


# ============================================================
# PROVIDER FAILURE HANDLING TESTS
# ============================================================


@pytest.mark.parametrize(
    "http_status, error_code",
    [
        (400, "BadRequest"),
        (401, "Unauthorized"),
        (403, "AccessDenied"),
        (404, "NoSuchBucket"),
        (409, "ConditionalRequestConflict"),
        (412, "PreconditionFailed"),
        (429, "TooManyRequests"),
        (500, "InternalError"),
        (503, "ServiceUnavailable"),
    ],
)
def test_upload_handles_provider_client_errors(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
    http_status,
    error_code,
):
    sensitive_message = f"Provider error: {TEST_ACCESS_KEY} " f"{TEST_SECRET_KEY}"

    mock_client.put_object.side_effect = ClientError(
        {
            "Error": {
                "Code": error_code,
                "Message": sensitive_message,
            },
            "ResponseMetadata": {
                "HTTPStatusCode": http_status,
            },
        },
        "PutObject",
    )

    with pytest.raises(ingestion.IngestionProviderError) as error:
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    error_message = str(error.value)

    assert TEST_ACCESS_KEY not in error_message
    assert TEST_SECRET_KEY not in error_message
    assert sensitive_message not in error_message

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()
    mock_client.delete_object.assert_not_called()

    summary = budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 0
    assert summary["cloud_requests_reserved"] == 1

    assert summary["upload_bytes_reserved"] == prepared.size_bytes


@pytest.mark.parametrize(
    "http_status, error_code",
    [
        (400, "BadRequest"),
        (401, "Unauthorized"),
        (403, "AccessDenied"),
        (404, "NoSuchKey"),
        (429, "TooManyRequests"),
        (500, "InternalError"),
        (503, "ServiceUnavailable"),
    ],
)
def test_download_handles_provider_client_errors(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    authorized_environment,
    http_status,
    error_code,
):
    sensitive_message = f"Provider error: {TEST_ACCESS_KEY} " f"{TEST_SECRET_KEY}"

    mock_client.get_object.side_effect = ClientError(
        {
            "Error": {
                "Code": error_code,
                "Message": sensitive_message,
            },
            "ResponseMetadata": {
                "HTTPStatusCode": http_status,
            },
        },
        "GetObject",
    )

    with pytest.raises(ingestion.IngestionProviderError) as error:
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    error_message = str(error.value)

    assert TEST_ACCESS_KEY not in error_message
    assert TEST_SECRET_KEY not in error_message
    assert sensitive_message not in error_message

    mock_client.get_object.assert_called_once()
    mock_client.put_object.assert_not_called()
    mock_client.delete_object.assert_not_called()

    summary = uploaded_budget.summary()

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2

    assert summary["download_bytes_reserved"] == prepared.size_bytes + 1


def test_upload_handles_connection_failure(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    mock_client.put_object.side_effect = EndpointConnectionError(
        endpoint_url=TEST_ENDPOINT,
    )

    with pytest.raises(ingestion.IngestionProviderError):
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()
    mock_client.delete_object.assert_not_called()

    assert budget.summary()["upload_attempts"] == 1
    assert budget.summary()["cloud_requests_reserved"] == 1


def test_download_handles_connection_failure(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    authorized_environment,
):
    mock_client.get_object.side_effect = EndpointConnectionError(
        endpoint_url=TEST_ENDPOINT,
    )

    with pytest.raises(ingestion.IngestionProviderError):
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    mock_client.get_object.assert_called_once()
    mock_client.delete_object.assert_not_called()

    summary = uploaded_budget.summary()

    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2


def test_upload_sanitizes_unexpected_provider_error(
    config,
    prepared,
    budget,
    mock_client,
    authorized_environment,
):
    sensitive_message = f"Unexpected error: {TEST_ACCESS_KEY} " f"{TEST_SECRET_KEY}"

    mock_client.put_object.side_effect = RuntimeError(sensitive_message)

    with pytest.raises(ingestion.IngestionProviderError) as error:
        ingestion.upload_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=budget,
            execute_cloud_ingestion=True,
        )

    error_message = str(error.value)

    assert TEST_ACCESS_KEY not in error_message
    assert TEST_SECRET_KEY not in error_message
    assert sensitive_message not in error_message

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()

    assert budget.summary()["upload_attempts"] == 1


def test_download_sanitizes_unexpected_provider_error(
    config,
    prepared,
    uploaded_budget,
    mock_client,
    authorized_environment,
):
    sensitive_message = f"Unexpected error: {TEST_ACCESS_KEY} " f"{TEST_SECRET_KEY}"

    mock_client.get_object.side_effect = RuntimeError(sensitive_message)

    with pytest.raises(ingestion.IngestionProviderError) as error:
        ingestion.download_pilot_object(
            config=config,
            client=mock_client,
            prepared=prepared,
            budget=uploaded_budget,
            execute_cloud_ingestion=True,
        )

    error_message = str(error.value)

    assert TEST_ACCESS_KEY not in error_message
    assert TEST_SECRET_KEY not in error_message
    assert sensitive_message not in error_message

    mock_client.get_object.assert_called_once()
    mock_client.delete_object.assert_not_called()

    assert uploaded_budget.summary()["download_attempts"] == 1


# ============================================================
# CONTROLLED INGESTION RUNNER TESTS
# ============================================================


@pytest.fixture
def runner_environment(
    config,
    pilot_source,
    monkeypatch,
):
    """Provide deterministic local runner configuration."""

    config_loader = Mock(return_value=config)

    run_id_generator = Mock(return_value=TEST_RUN_ID)

    monkeypatch.setattr(
        "supabase_integration.s3_config.load_supabase_config",
        config_loader,
    )

    monkeypatch.setattr(
        "supabase_integration.s3_keys.generate_run_id",
        run_id_generator,
    )

    return {
        "config_loader": config_loader,
        "run_id_generator": run_id_generator,
    }


@pytest.fixture
def runner_client(
    runner_environment,
    mock_client,
    provider_download_response,
    monkeypatch,
):
    """Provide a mock client for runner integration tests."""

    mock_client.get_object.return_value = provider_download_response

    client_factory = Mock(return_value=mock_client)

    monkeypatch.setattr(
        ingestion,
        "build_controlled_s3_client",
        client_factory,
    )

    return client_factory


def test_runner_local_dry_run(
    runner_environment,
    prepared,
    pilot_source,
    monkeypatch,
    block_real_boto3_client,
):
    original_body = pilot_source.read_bytes()

    client_factory = Mock(
        side_effect=AssertionError("Dry run must not initialize a cloud client.")
    )

    monkeypatch.setattr(
        ingestion,
        "build_controlled_s3_client",
        client_factory,
    )

    report = ingestion.run_controlled_ingestion()

    assert report["status"] == "dry_run"
    assert report["mode"] == "local"
    assert report["provider"] == "supabase"
    assert report["run_id"] == TEST_RUN_ID

    assert report["bucket"] == TEST_BUCKET
    assert report["key"] == prepared.key

    assert report["validation_status"] == "passed"
    assert report["cloud_authorized"] is False
    assert report["local_integrity_verified"] is True
    assert report["cloud_integrity_verified"] is False

    assert report["production_enabled"] is False
    assert report["allow_overwrite"] is False

    assert report["cloud_requests"] == 0
    assert report["bytes_uploaded"] == 0
    assert report["objects_created"] == 0

    assert report["measurement_count"] == (TEST_MEASUREMENT_COUNT)

    assert report["original_size_bytes"] == (prepared.original_size_bytes)

    assert report["compressed_size_bytes"] == (prepared.size_bytes)

    assert report["budget"]["upload_attempts"] == 0
    assert report["budget"]["download_attempts"] == 0
    assert report["budget"]["cloud_requests_reserved"] == 0

    assert pilot_source.read_bytes() == original_body

    client_factory.assert_not_called()
    block_real_boto3_client.assert_not_called()

    runner_environment["config_loader"].assert_called_once()

    runner_environment["run_id_generator"].assert_called_once()

    json.dumps(report)


def test_runner_successful_mock_cloud_ingestion(
    config,
    prepared,
    runner_client,
    mock_client,
    provider_download_response,
    authorized_environment,
    pilot_source,
    block_real_boto3_client,
):
    original_body = pilot_source.read_bytes()

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "success"
    assert report["mode"] == "controlled_cloud"
    assert report["provider"] == "supabase"

    assert report["run_id"] == TEST_RUN_ID
    assert report["bucket"] == TEST_BUCKET
    assert report["key"] == prepared.key

    assert report["cloud_authorized"] is True
    assert report["local_integrity_verified"] is True
    assert report["cloud_integrity_verified"] is True

    assert report["production_enabled"] is False
    assert report["allow_overwrite"] is False

    assert report["bytes_uploaded"] == prepared.size_bytes
    assert report["bytes_downloaded"] == prepared.size_bytes
    assert report["objects_created"] == 1

    assert report["verification_result"]["integrity_verified"] is True

    assert report["verification_result"]["measurement_count"] == TEST_MEASUREMENT_COUNT

    summary = report["budget"]

    assert summary["upload_attempts"] == 1
    assert summary["download_attempts"] == 1
    assert summary["cloud_requests_reserved"] == 2
    assert summary["delete_requests"] == 0

    assert summary["upload_bytes_reserved"] == prepared.size_bytes

    assert summary["download_bytes_reserved"] == prepared.size_bytes + 1

    runner_client.assert_called_once_with(
        config=config,
        execute_cloud_ingestion=True,
    )

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()
    mock_client.close.assert_called_once()
    mock_client.delete_object.assert_not_called()

    operation_names = [call[0] for call in mock_client.method_calls]

    assert operation_names == [
        "put_object",
        "get_object",
        "close",
    ]

    assert provider_download_response["Body"].closed

    assert pilot_source.read_bytes() == original_body

    block_real_boto3_client.assert_not_called()

    json.dumps(report)


def test_runner_client_initialization_failure(
    runner_client,
    mock_client,
    authorized_environment,
):
    runner_client.side_effect = ingestion.IngestionProviderError(
        "Client initialization failed."
    )

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "client_initialization"

    assert report["cloud_integrity_verified"] is False
    assert report["upload_outcome"] == "not_attempted"
    assert report["automatic_retry_performed"] is False

    assert report["budget"]["upload_attempts"] == 0
    assert report["budget"]["download_attempts"] == 0
    assert report["budget"]["cloud_requests_reserved"] == 0

    runner_client.assert_called_once()

    mock_client.put_object.assert_not_called()
    mock_client.get_object.assert_not_called()
    mock_client.close.assert_not_called()


def test_runner_stops_after_upload_failure(
    runner_client,
    mock_client,
    authorized_environment,
):
    mock_client.put_object.side_effect = ReadTimeoutError(
        endpoint_url=TEST_ENDPOINT,
    )

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "conditional_upload"

    assert report["cloud_integrity_verified"] is False

    assert report["upload_outcome"] == "unknown_or_unverified"

    assert report["automatic_retry_performed"] is False

    assert report["budget"]["upload_attempts"] == 1
    assert report["budget"]["download_attempts"] == 0
    assert report["budget"]["cloud_requests_reserved"] == 1

    runner_client.assert_called_once()

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()
    mock_client.delete_object.assert_not_called()
    mock_client.close.assert_called_once()


def test_runner_stops_after_download_failure(
    runner_client,
    mock_client,
    authorized_environment,
    monkeypatch,
):
    mock_client.get_object.side_effect = ReadTimeoutError(
        endpoint_url=TEST_ENDPOINT,
    )

    verifier = Mock(
        side_effect=AssertionError("Verification must not run after download failure.")
    )

    monkeypatch.setattr(
        ingestion,
        "verify_pilot_download",
        verifier,
    )

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "bounded_download"

    assert report["cloud_integrity_verified"] is False
    assert report["automatic_retry_performed"] is False

    assert report["budget"]["upload_attempts"] == 1
    assert report["budget"]["download_attempts"] == 1
    assert report["budget"]["cloud_requests_reserved"] == 2

    verifier.assert_not_called()

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()
    mock_client.delete_object.assert_not_called()
    mock_client.close.assert_called_once()


def test_runner_detects_corrupted_download(
    prepared,
    runner_client,
    mock_client,
    provider_download_response,
    authorized_environment,
):
    corrupted_body = bytearray(prepared.body)

    corrupted_body[len(corrupted_body) // 2] ^= 1

    provider_download_response["Body"].close()

    corrupted_stream = io.BytesIO(bytes(corrupted_body))

    provider_download_response["Body"] = corrupted_stream

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "integrity_verification"

    assert report["error_type"] == "IngestionIntegrityError"
    assert report["cloud_integrity_verified"] is False
    assert report["automatic_retry_performed"] is False

    assert report["budget"]["cloud_requests_reserved"] == 2

    assert corrupted_stream.closed is True

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()
    mock_client.delete_object.assert_not_called()
    mock_client.close.assert_called_once()


def test_runner_rejects_unconfirmed_verification(
    runner_client,
    mock_client,
    authorized_environment,
    monkeypatch,
):
    verifier = Mock(
        return_value={
            "integrity_verified": False,
        }
    )

    monkeypatch.setattr(
        ingestion,
        "verify_pilot_download",
        verifier,
    )

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "integrity_verification"
    assert report["cloud_integrity_verified"] is False

    assert report["error_type"] == "IngestionIntegrityError"

    verifier.assert_called_once()

    mock_client.close.assert_called_once()
    mock_client.delete_object.assert_not_called()


def test_runner_handles_client_cleanup_failure(
    runner_client,
    mock_client,
    authorized_environment,
):
    mock_client.close.side_effect = RuntimeError("Synthetic cleanup failure.")

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "client_cleanup"
    assert report["client_cleanup_failed"] is True

    # Integrity was verified before cleanup failed.
    assert report["cloud_integrity_verified"] is True

    assert report["budget"]["cloud_requests_reserved"] == 2

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()
    mock_client.close.assert_called_once()
    mock_client.delete_object.assert_not_called()


def test_runner_preserves_primary_failure_during_cleanup(
    runner_client,
    mock_client,
    authorized_environment,
):
    mock_client.put_object.side_effect = ReadTimeoutError(
        endpoint_url=TEST_ENDPOINT,
    )

    mock_client.close.side_effect = RuntimeError("Synthetic cleanup failure.")

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["failed_stage"] == "conditional_upload"

    assert report["error_type"] == "IngestionProviderError"
    assert report["client_cleanup_failed"] is True
    assert report["cloud_integrity_verified"] is False

    assert report["automatic_retry_performed"] is False

    assert report["budget"]["cloud_requests_reserved"] == 1

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()
    mock_client.close.assert_called_once()


def test_runner_report_does_not_expose_credentials(
    runner_client,
    mock_client,
    authorized_environment,
):
    sensitive_message = f"Provider failure: {TEST_ACCESS_KEY} " f"{TEST_SECRET_KEY}"

    mock_client.put_object.side_effect = RuntimeError(sensitive_message)

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    serialized_report = json.dumps(report)

    assert report["status"] == "failed"

    assert TEST_ACCESS_KEY not in serialized_report
    assert TEST_SECRET_KEY not in serialized_report
    assert sensitive_message not in serialized_report

    mock_client.put_object.assert_called_once()
    mock_client.close.assert_called_once()


# ============================================================
# CONTROLLED INGESTION CLI TESTS
# ============================================================


def test_cli_defaults_to_local_dry_run():
    arguments = ingestion.parse_arguments([])

    assert arguments.execute_cloud_ingestion is False


def test_cli_accepts_explicit_cloud_execution_flag():
    arguments = ingestion.parse_arguments(["--execute-cloud-ingestion"])

    assert arguments.execute_cloud_ingestion is True


@pytest.mark.parametrize(
    "invalid_arguments",
    [
        ["--unknown-option"],
        ["--execute-cloud"],
        ["--execute-cloud-ingest"],
        ["--execute-cloud-ingestion=true"],
        ["--execute-cloud-ingestion", "false"],
        ["unexpected-positional-argument"],
    ],
)
def test_cli_rejects_invalid_arguments(
    invalid_arguments,
    capsys,
):
    with pytest.raises(SystemExit) as error:
        ingestion.parse_arguments(invalid_arguments)

    assert error.value.code == 2

    captured = capsys.readouterr()

    assert "error:" in captured.err.lower()


def test_cli_help_output(capsys):
    with pytest.raises(SystemExit) as error:
        ingestion.parse_arguments(["--help"])

    assert error.value.code == 0

    captured = capsys.readouterr()

    assert "--execute-cloud-ingestion" in captured.out
    assert "usage:" in captured.out.lower()


def test_cli_successful_local_dry_run(
    runner_environment,
    capsys,
    block_real_boto3_client,
):
    exit_code = ingestion.main([])

    captured = capsys.readouterr()

    assert exit_code == 0

    assert "CONTROLLED INGESTION DRY RUN: PASSED" in captured.out

    assert "Cloud requests made: 0" in captured.out
    assert "Cloud objects created: 0" in captured.out

    assert '"status": "dry_run"' in captured.out
    assert '"cloud_authorized": false' in captured.out

    assert captured.err == ""

    block_real_boto3_client.assert_not_called()


def test_cli_successful_mock_cloud_ingestion(
    runner_client,
    mock_client,
    authorized_environment,
    capsys,
    block_real_boto3_client,
):
    exit_code = ingestion.main(["--execute-cloud-ingestion"])

    captured = capsys.readouterr()

    assert exit_code == 0

    assert "CONTROLLED CLOUD INGESTION: PASSED" in captured.out

    assert "End-to-end integrity verified: True" in captured.out

    assert '"status": "success"' in captured.out

    assert '"cloud_integrity_verified": true' in captured.out

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()
    mock_client.close.assert_called_once()
    mock_client.delete_object.assert_not_called()

    block_real_boto3_client.assert_not_called()


def test_cli_blocks_unauthorized_cloud_execution(
    runner_environment,
    capsys,
    block_real_boto3_client,
):
    exit_code = ingestion.main(["--execute-cloud-ingestion"])

    captured = capsys.readouterr()

    assert exit_code == 1

    assert '"status": "blocked"' in captured.out

    assert '"error_type": "IngestionAuthorizationError"' in captured.out

    assert '"automatic_retry_performed": false' in captured.out

    block_real_boto3_client.assert_not_called()


def test_cli_reports_cloud_ingestion_failure(
    runner_client,
    mock_client,
    authorized_environment,
    capsys,
):
    mock_client.put_object.side_effect = ReadTimeoutError(
        endpoint_url=TEST_ENDPOINT,
    )

    exit_code = ingestion.main(["--execute-cloud-ingestion"])

    captured = capsys.readouterr()

    assert exit_code == 1

    assert "CONTROLLED INGESTION: FAILED" in captured.out

    assert "Automatic retry performed: False" in captured.out

    assert '"status": "failed"' in captured.out

    assert '"failed_stage": "conditional_upload"' in captured.out

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()
    mock_client.close.assert_called_once()


@pytest.mark.parametrize(
    "error_class, expected_status",
    [
        (
            ingestion.IngestionSafetyError,
            "blocked",
        ),
        (
            ingestion.IngestionIntegrityError,
            "blocked",
        ),
        (
            ingestion.IngestionBudgetError,
            "blocked",
        ),
        (
            ingestion.IngestionProviderError,
            "blocked",
        ),
        (
            RuntimeError,
            "failed",
        ),
    ],
)
def test_cli_sanitizes_exception_output(
    monkeypatch,
    capsys,
    error_class,
    expected_status,
):
    sensitive_message = f"Sensitive failure: {TEST_ACCESS_KEY} " f"{TEST_SECRET_KEY}"

    runner = Mock(side_effect=error_class(sensitive_message))

    monkeypatch.setattr(
        ingestion,
        "run_controlled_ingestion",
        runner,
    )

    exit_code = ingestion.main([])

    captured = capsys.readouterr()

    assert exit_code == 1

    assert f'"status": "{expected_status}"' in captured.out

    assert f'"error_type": "{error_class.__name__}"' in captured.out

    assert TEST_ACCESS_KEY not in captured.out
    assert TEST_SECRET_KEY not in captured.out
    assert sensitive_message not in captured.out

    assert TEST_ACCESS_KEY not in captured.err
    assert TEST_SECRET_KEY not in captured.err

    runner.assert_called_once_with(
        execute_cloud_ingestion=False,
    )


@pytest.mark.parametrize(
    "arguments, expected_execution_flag",
    [
        ([], False),
        (["--execute-cloud-ingestion"], True),
    ],
)
def test_cli_forwards_execution_flag(
    monkeypatch,
    capsys,
    arguments,
    expected_execution_flag,
):
    runner = Mock(
        return_value={
            "status": "dry_run",
        }
    )

    monkeypatch.setattr(
        ingestion,
        "run_controlled_ingestion",
        runner,
    )

    exit_code = ingestion.main(arguments)

    assert exit_code == 0

    runner.assert_called_once_with(
        execute_cloud_ingestion=expected_execution_flag,
    )

    capsys.readouterr()


def test_cli_rejects_unknown_runner_status(
    monkeypatch,
    capsys,
):
    runner = Mock(
        return_value={
            "status": "unexpected_status",
        }
    )

    monkeypatch.setattr(
        ingestion,
        "run_controlled_ingestion",
        runner,
    )

    exit_code = ingestion.main([])

    captured = capsys.readouterr()

    assert exit_code == 1

    assert "CONTROLLED INGESTION: FAILED" in captured.out


# ============================================================
# PERSISTENT LEDGER TEST ISOLATION
# ============================================================


@pytest.fixture(autouse=True)
def isolate_persistent_ingestion_storage(
    tmp_path,
    monkeypatch,
):
    """Prevent tests from modifying real persistent pilot state."""

    from supabase_integration import ingestion_ledger

    ledger_directory = tmp_path / "supabase_ingestion_ledger"

    report_directory = tmp_path / "supabase_ingestion_reports"

    monkeypatch.setattr(
        ingestion_ledger,
        "LEDGER_DIRECTORY",
        ledger_directory,
    )

    monkeypatch.setattr(
        ingestion_ledger,
        "REPORT_DIRECTORY",
        report_directory,
    )

    return {
        "ledger_directory": ledger_directory,
        "report_directory": report_directory,
        "reservation_path": (ledger_directory / ingestion_ledger.RESERVATION_FILENAME),
    }


# ============================================================
# PERSISTENT LEDGER RUNNER INTEGRATION TESTS
# ============================================================

from supabase_integration import ingestion_ledger as ledger


def test_runner_dry_run_does_not_consume_persistent_quota(
    runner_environment,
    isolate_persistent_ingestion_storage,
):
    """Local dry runs must not consume persistent cloud quota."""

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=False,
    )

    assert report["status"] == "dry_run"
    assert report["persistent_quota_protection"] is False

    storage = isolate_persistent_ingestion_storage

    assert not storage["reservation_path"].exists()
    assert not storage["ledger_directory"].exists()
    assert not storage["report_directory"].exists()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 1


def test_runner_reserves_quota_before_client_initialization(
    runner_client,
    mock_client,
    authorized_environment,
    isolate_persistent_ingestion_storage,
):
    """The reservation must exist before creating a cloud client."""

    def initialize_client(*args, **kwargs):
        path = isolate_persistent_ingestion_storage["reservation_path"]

        assert path.is_file()

        reservation = json.loads(path.read_text(encoding="utf-8"))

        assert reservation["run_id"] == TEST_RUN_ID
        assert reservation["status"] == "reserved"

        return mock_client

    runner_client.side_effect = initialize_client

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "success"
    assert report["persistent_quota_protection"] is True

    runner_client.assert_called_once()


def test_runner_persists_successful_execution_report(
    runner_client,
    authorized_environment,
    isolate_persistent_ingestion_storage,
):
    """Successful cloud execution must produce an audit report."""

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "success"
    assert report["report_persisted"] is True

    path = (
        isolate_persistent_ingestion_storage["report_directory"] / f"{TEST_RUN_ID}.json"
    )

    assert path.is_file()
    assert report["report_path"] == str(path)

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored["status"] == "success"
    assert stored["run_id"] == TEST_RUN_ID
    assert stored["cloud_integrity_verified"] is True
    assert stored["persistent_quota_protection"] is True
    assert stored["automatic_reservation_release"] is False


def test_runner_blocks_preexisting_reservation(
    runner_client,
    mock_client,
    authorized_environment,
):
    """An existing reservation must block all cloud operations."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.run_controlled_ingestion(
            execute_cloud_ingestion=True,
        )

    runner_client.assert_not_called()
    mock_client.put_object.assert_not_called()
    mock_client.get_object.assert_not_called()


def test_runner_blocks_reservation_persistence_failure(
    runner_client,
    mock_client,
    authorized_environment,
    monkeypatch,
):
    """Failed reservation persistence must block cloud execution."""

    monkeypatch.setattr(
        ledger,
        "reserve_pilot_execution",
        Mock(
            side_effect=ledger.LedgerPersistenceError("Synthetic persistence failure")
        ),
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.run_controlled_ingestion(
            execute_cloud_ingestion=True,
        )

    runner_client.assert_not_called()
    mock_client.put_object.assert_not_called()
    mock_client.get_object.assert_not_called()


def test_runner_blocks_inconsistent_persistent_budget(
    runner_client,
    mock_client,
    authorized_environment,
    monkeypatch,
    isolate_persistent_ingestion_storage,
):
    """Inconsistent budgets must block execution before reservation."""

    monkeypatch.setattr(
        ledger,
        "MAX_RESERVED_CLOUD_REQUESTS",
        3,
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.run_controlled_ingestion(
            execute_cloud_ingestion=True,
        )

    runner_client.assert_not_called()
    mock_client.put_object.assert_not_called()
    mock_client.get_object.assert_not_called()

    assert not isolate_persistent_ingestion_storage["reservation_path"].exists()


def test_runner_retains_reservation_after_client_failure(
    runner_client,
    authorized_environment,
    isolate_persistent_ingestion_storage,
):
    """Client initialization failure must not release quota."""

    runner_client.side_effect = ingestion.IngestionProviderError(
        "Synthetic client failure"
    )

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"
    assert report["report_persisted"] is True

    assert isolate_persistent_ingestion_storage["reservation_path"].exists()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.run_controlled_ingestion(
            execute_cloud_ingestion=True,
        )

    runner_client.assert_called_once()


def test_runner_handles_report_persistence_failure(
    runner_client,
    mock_client,
    authorized_environment,
    monkeypatch,
):
    """Report failure must not trigger another cloud execution."""

    monkeypatch.setattr(
        ledger,
        "save_ingestion_report",
        Mock(
            side_effect=ledger.IngestionReportError(
                "Synthetic report persistence failure"
            )
        ),
    )

    report = ingestion.run_controlled_ingestion(
        execute_cloud_ingestion=True,
    )

    assert report["status"] == "failed"

    assert report["execution_status_before_persistence"] == "success"

    assert report["failed_stage"] == "report_persistence"
    assert report["report_persisted"] is False
    assert report["cloud_integrity_verified"] is True
    assert report["automatic_retry_performed"] is False
    assert report["automatic_reservation_release"] is False

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0

    with pytest.raises(ingestion.IngestionBudgetError):
        ingestion.run_controlled_ingestion(
            execute_cloud_ingestion=True,
        )

    runner_client.assert_called_once()

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()
