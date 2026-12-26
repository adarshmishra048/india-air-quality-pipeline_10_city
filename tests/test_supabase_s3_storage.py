"""Automated tests for the development-only Supabase storage adapter."""

import base64
import hashlib
import io
import json

from dataclasses import replace
from pathlib import Path
from unittest.mock import Mock

import pytest

from botocore.exceptions import (
    ClientError,
    ReadTimeoutError,
    EndpointConnectionError,
)

from supabase_integration.s3_config import (
    SupabaseS3Config,
    MAX_OBJECT_SIZE_BYTES,
)

from supabase_integration.s3_keys import (
    build_measurement_key,
    build_sensor_metadata_key,
    build_extraction_manifest_key,
    build_daily_pipeline_run_key,
    build_registry_snapshot_key,
)

from supabase_integration.compression import (
    MAX_UNCOMPRESSED_SIZE_BYTES,
    calculate_sha256,
    serialize_json,
    decompress_json_bytes,
)

from supabase_integration.s3_storage import (
    SupabaseS3StorageAdapter,
    PreparedUpload,
    SupabaseStorageError,
    StorageSafetyError,
    StorageIntegrityError,
    DuplicateObjectError,
    ConcurrentWriteError,
    UploadOutcomeUnknownError,
    DownloadVerificationError,
    PostUploadVerificationError,
    JSON_CONTENT_TYPE,
    GZIP_CONTENT_TYPE,
)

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

TEST_RUN_ID = "20261226T120000123456Z_abcdef123456"


# ============================================================
# GLOBAL CLOUD EXECUTION GUARD
# ============================================================


@pytest.fixture(autouse=True)
def block_real_boto3_client(monkeypatch):
    """Prevent accidental real boto3 client creation."""

    blocked_client = Mock(
        side_effect=AssertionError(
            "Real boto3 client creation is forbidden " "during storage adapter tests."
        )
    )

    monkeypatch.setattr(
        "supabase_integration.s3_storage.boto3.client",
        blocked_client,
    )

    yield blocked_client


# ============================================================
# CONFIGURATION AND CLIENT FIXTURES
# ============================================================


@pytest.fixture
def config():
    """Return a fresh synthetic storage configuration."""

    return SupabaseS3Config(
        endpoint=TEST_ENDPOINT,
        region=TEST_REGION,
        bucket=TEST_BUCKET,
        access_key_id=TEST_ACCESS_KEY,
        secret_access_key=TEST_SECRET_KEY,
    )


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
def adapter(config, mock_client):
    """Return a development-only storage adapter."""

    return SupabaseS3StorageAdapter(
        config=config,
        client=mock_client,
    )


@pytest.fixture
def adapter_without_mock(config):
    """Return an adapter without an injected client."""

    return SupabaseS3StorageAdapter(
        config=config,
    )


# ============================================================
# OBJECT KEY FIXTURES
# ============================================================


@pytest.fixture
def measurement_key():

    return build_measurement_key(
        parameter=TEST_PARAMETER,
        measurement_date=TEST_DATE,
        city=TEST_CITY,
        sensor_id=TEST_SENSOR_ID,
        run_id=TEST_RUN_ID,
        page_number=1,
    )


@pytest.fixture
def sensor_metadata_key():

    return build_sensor_metadata_key(
        snapshot_date=TEST_DATE,
        city=TEST_CITY,
        sensor_id=TEST_SENSOR_ID,
        run_id=TEST_RUN_ID,
    )


@pytest.fixture
def manifest_key():

    return build_extraction_manifest_key(
        extraction_date=TEST_DATE,
        run_id=TEST_RUN_ID,
    )


@pytest.fixture
def pipeline_run_key():

    return build_daily_pipeline_run_key(
        pipeline_date=TEST_DATE,
        run_id=TEST_RUN_ID,
    )


@pytest.fixture
def registry_key():

    return build_registry_snapshot_key(
        snapshot_date=TEST_DATE,
        run_id=TEST_RUN_ID,
        filename="sensors.json",
    )


# ============================================================
# SYNTHETIC PAYLOAD FIXTURES
# ============================================================


@pytest.fixture
def measurement_payload():

    return {
        "source": "openaq",
        "city": TEST_CITY,
        "parameter": TEST_PARAMETER,
        "unit": "µg/m³",
        "synthetic_test": True,
        "measurements": [
            {
                "sensor_id": TEST_SENSOR_ID,
                "value": 155.59,
            }
            for _ in range(100)
        ],
    }


@pytest.fixture
def manifest_payload():

    return {
        "run_id": TEST_RUN_ID,
        "source": "openaq",
        "measurement_count": 100,
        "status": "success",
        "synthetic_test": True,
    }


@pytest.fixture
def prepared_measurement(
    adapter,
    measurement_key,
    measurement_payload,
):

    return adapter.prepare_json(
        key=measurement_key,
        payload=measurement_payload,
    )


@pytest.fixture
def prepared_manifest(
    adapter,
    manifest_key,
    manifest_payload,
):

    return adapter.prepare_json(
        key=manifest_key,
        payload=manifest_payload,
    )


# ============================================================
# REUSABLE TEST HELPERS
# ============================================================


def make_client_error(
    code,
    status,
    operation="PutObject",
):
    """Construct a synthetic S3 provider error."""

    return ClientError(
        {
            "Error": {
                "Code": code,
                "Message": "Synthetic provider error.",
            },
            "ResponseMetadata": {
                "HTTPStatusCode": status,
            },
        },
        operation,
    )


def calculate_base64_sha256(data):
    """Calculate an independent Base64 SHA-256 checksum."""

    return base64.b64encode(hashlib.sha256(data).digest()).decode("ascii")


def make_download_response(
    prepared,
    *,
    body=None,
    include_checksum=True,
):
    """Construct a synthetic S3 GetObject response."""

    if body is None:
        body = prepared.body

    stream = io.BytesIO(body)

    response = {
        "ResponseMetadata": {
            "HTTPStatusCode": 200,
        },
        "Body": stream,
        "ContentLength": prepared.size_bytes,
        "ContentType": prepared.content_type,
        "Metadata": {
            "sha256": prepared.sha256_hex,
            "original-sha256": (prepared.original_sha256_hex),
            "original-size-bytes": str(prepared.original_size_bytes),
            "stored-size-bytes": str(prepared.size_bytes),
            "compression": prepared.compression,
        },
    }

    if include_checksum:

        response["ChecksumSHA256"] = calculate_base64_sha256(prepared.body)

    return response, stream


def assert_no_storage_requests(client):
    """Verify that no mocked storage calls occurred."""

    assert client.mock_calls == []


def assert_no_destructive_requests(client):
    """Verify that no destructive storage calls occurred."""

    client.delete_object.assert_not_called()
    client.delete_objects.assert_not_called()
    client.delete_bucket.assert_not_called()


# ============================================================
# TRACKING STREAM FOR BOUNDED DOWNLOAD TESTS
# ============================================================


class TrackingStream(io.BytesIO):
    """In-memory stream that records read and close calls."""

    def __init__(self, data):

        super().__init__(data)

        self.read_sizes = []
        self.close_calls = 0

    def read(self, size=-1):

        self.read_sizes.append(size)

        return super().read(size)

    def close(self):

        self.close_calls += 1

        super().close()


# ============================================================
# TEST SECTIONS WILL BE ADDED BELOW
# ============================================================


# ============================================================
# ADAPTER INITIALIZATION TESTS
# ============================================================


def test_adapter_initialization_with_mock(
    adapter,
    config,
    mock_client,
):
    assert isinstance(
        adapter,
        SupabaseS3StorageAdapter,
    )

    assert adapter.config is config
    assert adapter._client is mock_client

    assert_no_storage_requests(mock_client)


def test_adapter_initialization_without_mock(
    adapter_without_mock,
    config,
):
    assert adapter_without_mock.config is config
    assert adapter_without_mock._client is None


def test_adapter_initialization_from_environment(
    monkeypatch,
    mock_client,
):
    environment = {
        "SUPABASE_S3_ENDPOINT": TEST_ENDPOINT,
        "SUPABASE_S3_REGION": TEST_REGION,
        "SUPABASE_S3_BUCKET": TEST_BUCKET,
        "SUPABASE_S3_ACCESS_KEY_ID": TEST_ACCESS_KEY,
        "SUPABASE_S3_SECRET_ACCESS_KEY": TEST_SECRET_KEY,
    }

    for name, value in environment.items():
        monkeypatch.setenv(name, value)

    adapter = SupabaseS3StorageAdapter(
        client=mock_client,
    )

    assert adapter.config.endpoint == TEST_ENDPOINT
    assert adapter.config.region == TEST_REGION
    assert adapter.config.bucket == TEST_BUCKET

    assert adapter.config.access_key_id == TEST_ACCESS_KEY

    assert adapter.config.secret_access_key == TEST_SECRET_KEY

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_config",
    [
        {},
        [],
        "invalid-config",
        123,
        True,
        object(),
    ],
)
def test_adapter_rejects_invalid_configuration(
    invalid_config,
    mock_client,
):
    with pytest.raises(
        StorageSafetyError,
        match="Invalid Supabase storage configuration",
    ):
        SupabaseS3StorageAdapter(
            config=invalid_config,
            client=mock_client,
        )

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_client",
    [
        {},
        [],
        "invalid-client",
        123,
        True,
        object(),
    ],
)
def test_adapter_rejects_non_mock_client(
    config,
    invalid_client,
):
    with pytest.raises(
        StorageSafetyError,
        match="Only mocked clients",
    ):
        SupabaseS3StorageAdapter(
            config=config,
            client=invalid_client,
        )


def test_adapter_initialization_creates_no_real_client(
    adapter,
    block_real_boto3_client,
):
    assert adapter.config.bucket == TEST_BUCKET

    block_real_boto3_client.assert_not_called()


# ============================================================
# CONFIGURATION SAFETY TESTS
# ============================================================

SAFETY_FLAGS = [
    "allow_overwrite",
    "production_enabled",
    "cloud_read_enabled",
    "cloud_write_enabled",
]


@pytest.mark.parametrize(
    "flag_name",
    SAFETY_FLAGS,
)
def test_configuration_safety_flags_disabled(
    config,
    flag_name,
):
    assert getattr(config, flag_name) is False


@pytest.mark.parametrize(
    "flag_name",
    SAFETY_FLAGS,
)
@pytest.mark.parametrize(
    "unsafe_value",
    [
        True,
        1,
        0,
        None,
        "false",
    ],
)
def test_adapter_rejects_unsafe_configuration(
    config,
    mock_client,
    flag_name,
    unsafe_value,
):
    # Deliberately bypass frozen dataclass protection
    # to simulate configuration tampering.

    object.__setattr__(
        config,
        flag_name,
        unsafe_value,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        SupabaseS3StorageAdapter(
            config=config,
            client=mock_client,
        )

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "flag_name",
    SAFETY_FLAGS,
)
def test_adapter_detects_configuration_tampering(
    adapter,
    config,
    mock_client,
    prepared_measurement,
    flag_name,
):
    # Tamper with configuration after initialization.

    object.__setattr__(
        config,
        flag_name,
        True,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        adapter.dry_run(prepared_measurement)

    assert_no_storage_requests(mock_client)


def test_configuration_property_is_read_only(
    adapter,
    config,
):
    with pytest.raises(AttributeError):
        adapter.config = config


def test_configuration_credentials_hidden_from_repr(
    config,
):
    representation = repr(config)

    assert TEST_ACCESS_KEY not in representation
    assert TEST_SECRET_KEY not in representation


def test_configuration_credentials_hidden_from_summary(
    config,
):
    summary = config.summary()

    serialized_summary = json.dumps(summary)

    assert TEST_ACCESS_KEY not in serialized_summary
    assert TEST_SECRET_KEY not in serialized_summary

    assert "access_key_id" not in summary
    assert "secret_access_key" not in summary


# ============================================================
# CLOUD EXECUTION PREVENTION TESTS
# ============================================================


def test_real_upload_is_blocked(
    adapter,
    prepared_measurement,
    mock_client,
    block_real_boto3_client,
):
    with pytest.raises(
        StorageSafetyError,
        match="Real Supabase uploads are disabled",
    ):
        adapter.upload(prepared_measurement)

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


def test_real_download_is_blocked(
    adapter,
    measurement_key,
    mock_client,
    block_real_boto3_client,
):
    with pytest.raises(
        StorageSafetyError,
        match="Real Supabase downloads are disabled",
    ):
        adapter.download(measurement_key)

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


@pytest.mark.parametrize(
    "method_name",
    [
        "simulate_upload",
        "simulate_download",
        "simulate_upload_and_verify",
    ],
)
def test_simulation_requires_mock_client(
    adapter_without_mock,
    prepared_measurement,
    block_real_boto3_client,
    method_name,
):
    method = getattr(
        adapter_without_mock,
        method_name,
    )

    with pytest.raises(
        StorageSafetyError,
        match="A mocked S3 client is required",
    ):
        method(prepared_measurement)

    block_real_boto3_client.assert_not_called()


def test_real_client_creation_guard(
    adapter,
    block_real_boto3_client,
):
    with pytest.raises(
        SupabaseStorageError,
        match="Unable to initialize Supabase S3 client",
    ):
        adapter._build_s3_client()

    block_real_boto3_client.assert_called_once()


# ============================================================
# APPROVED STORAGE NAMESPACE TESTS
# ============================================================


@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "sensor_metadata_key",
        "manifest_key",
        "pipeline_run_key",
        "registry_key",
    ],
)
def test_adapter_accepts_approved_storage_keys(
    adapter,
    mock_client,
    request,
    key_fixture,
):
    key = request.getfixturevalue(key_fixture)

    assert adapter._validate_storage_key(key) == key

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "sensor_metadata_key",
        "manifest_key",
        "pipeline_run_key",
        "registry_key",
    ],
)
def test_payload_preparation_accepts_approved_keys(
    adapter,
    mock_client,
    request,
    key_fixture,
):
    key = request.getfixturevalue(key_fixture)

    prepared = adapter.prepare_json(
        key=key,
        payload={"synthetic_test": True},
    )

    assert isinstance(prepared, PreparedUpload)
    assert prepared.key == key
    assert prepared.bucket == TEST_BUCKET

    assert_no_storage_requests(mock_client)


# ============================================================
# INVALID OBJECT KEY TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_key",
    [
        None,
        True,
        False,
        123,
        12.5,
        [],
        {},
        b"metadata/test.json",
        "",
        " ",
        "/metadata/test.json",
        "metadata/test.json/",
        "metadata//test.json",
        "metadata/./test.json",
        "metadata/../test.json",
        "metadata\\test.json",
        "metadata/test file.json",
        "metadata/test\nfile.json",
        "metadata/test\tfile.json",
        "metadata/test\x00file.json",
        "metadata/test?.json",
        "metadata/test#.json",
        "metadata/test%20file.json",
        "metadata/परीक्षण.json",
        "metadata/" + ("a" * 1024) + ".json",
    ],
)
def test_adapter_rejects_invalid_object_keys(
    adapter,
    mock_client,
    invalid_key,
):
    with pytest.raises(
        StorageSafetyError,
        match="Invalid storage object key",
    ):
        adapter._validate_storage_key(invalid_key)

    assert_no_storage_requests(mock_client)


# ============================================================
# UNAPPROVED STORAGE NAMESPACE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_key",
    [
        "test.json",
        "uploads/test.json",
        "raw/test.json",
        "raw/openaq/test.json",
        "raw/openaq/unknown/test.json",
        "raw/openaq/measurements_backup/test.json.gz",
        "raw/openaq/sensor_metadata_backup/test.json",
        "metadata/test.json",
        "metadata/connectivity_tests/test.json",
        "metadata/unknown/test.json",
        "metadata/extraction_manifests_backup/test.json",
        "metadata/daily_pipeline_runs_backup/test.json",
        "metadata/registry_snapshots_backup/test.json",
        "silver/openaq/test.json",
        "gold/openaq/test.json",
        "RAW/openaq/measurements/test.json.gz",
        "Metadata/extraction_manifests/test.json",
    ],
)
def test_adapter_rejects_unapproved_namespaces(
    adapter,
    mock_client,
    invalid_key,
):
    with pytest.raises(
        StorageSafetyError,
        match="outside approved storage namespaces",
    ):
        adapter._validate_storage_key(invalid_key)

    assert_no_storage_requests(mock_client)


# ============================================================
# MEASUREMENT FILE EXTENSION TESTS
# ============================================================


@pytest.mark.parametrize(
    "extension",
    [
        "",
        ".json",
        ".gz",
        ".csv",
        ".parquet",
        ".txt",
        ".JSON.GZ",
        ".json.GZ",
        ".json.gz.bak",
        ".json.gz.exe",
    ],
)
def test_measurements_require_json_gzip_extension(
    adapter,
    mock_client,
    measurement_key,
    extension,
):
    invalid_key = measurement_key.removesuffix(".json.gz") + extension

    with pytest.raises(
        StorageSafetyError,
        match="Measurement objects must use",
    ):
        adapter._validate_storage_key(invalid_key)

    assert_no_storage_requests(mock_client)


# ============================================================
# METADATA FILE EXTENSION TESTS
# ============================================================


@pytest.mark.parametrize(
    "key_fixture",
    [
        "sensor_metadata_key",
        "manifest_key",
        "pipeline_run_key",
        "registry_key",
    ],
)
@pytest.mark.parametrize(
    "extension",
    [
        "",
        ".json.gz",
        ".gz",
        ".csv",
        ".parquet",
        ".txt",
        ".JSON",
        ".json.bak",
        ".json.exe",
    ],
)
def test_metadata_requires_json_extension(
    adapter,
    mock_client,
    request,
    key_fixture,
    extension,
):
    key = request.getfixturevalue(key_fixture)

    invalid_key = key.removesuffix(".json") + extension

    with pytest.raises(
        StorageSafetyError,
        match="Metadata objects must use",
    ):
        adapter._validate_storage_key(invalid_key)

    assert_no_storage_requests(mock_client)


# ============================================================
# PAYLOAD PREPARATION KEY SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_key",
    [
        "uploads/test.json",
        "raw/openaq/measurements/test.json",
        "metadata/extraction_manifests/test.json.gz",
        "metadata/../test.json",
        "metadata//test.json",
        "",
        None,
    ],
)
@pytest.mark.parametrize(
    "method_name",
    [
        "prepare_json",
        "prepare_json_bytes",
        "prepare_json_file",
    ],
)
def test_preparation_rejects_unsafe_keys(
    adapter,
    mock_client,
    tmp_path,
    invalid_key,
    method_name,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"synthetic_test":true}')

    arguments = {
        "prepare_json": {
            "payload": {"synthetic_test": True},
        },
        "prepare_json_bytes": {
            "data": b'{"synthetic_test":true}',
        },
        "prepare_json_file": {
            "file_path": source_file,
        },
    }

    method = getattr(adapter, method_name)

    with pytest.raises(StorageSafetyError):
        method(
            key=invalid_key,
            **arguments[method_name],
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# TAMPERED PREPARED OBJECT KEY TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_key",
    [
        "uploads/test.json",
        "raw/openaq/measurements/test.json",
        "metadata/extraction_manifests/test.json.gz",
        "metadata/../test.json",
    ],
)
@pytest.mark.parametrize(
    "method_name",
    [
        "validate_prepared_upload",
        "dry_run",
        "simulate_upload",
        "simulate_download",
        "simulate_upload_and_verify",
    ],
)
def test_tampered_object_key_rejected_before_execution(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_key,
    method_name,
):
    tampered = replace(
        prepared_measurement,
        key=invalid_key,
    )

    method = getattr(adapter, method_name)

    with pytest.raises(StorageSafetyError):
        method(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# GZIP MEASUREMENT PREPARATION TESTS
# ============================================================


def test_prepare_measurement_returns_prepared_upload(
    prepared_measurement,
):
    assert isinstance(
        prepared_measurement,
        PreparedUpload,
    )


def test_prepare_measurement_uses_correct_bucket(
    prepared_measurement,
):
    assert prepared_measurement.bucket == TEST_BUCKET


def test_prepare_measurement_preserves_key(
    prepared_measurement,
    measurement_key,
):
    assert prepared_measurement.key == measurement_key


def test_prepare_measurement_uses_gzip_content_type(
    prepared_measurement,
):
    assert prepared_measurement.content_type == GZIP_CONTENT_TYPE


def test_prepare_measurement_uses_gzip_compression(
    prepared_measurement,
):
    assert prepared_measurement.compression == "gzip"


def test_prepare_measurement_contains_gzip_magic_bytes(
    prepared_measurement,
):
    assert prepared_measurement.body.startswith(b"\x1f\x8b")


def test_prepare_measurement_preserves_original_payload(
    prepared_measurement,
    measurement_payload,
):
    original = decompress_json_bytes(prepared_measurement.body)

    assert json.loads(original) == measurement_payload


def test_prepare_measurement_stored_size_is_correct(
    prepared_measurement,
):
    assert prepared_measurement.size_bytes == len(prepared_measurement.body)


def test_prepare_measurement_original_size_is_correct(
    prepared_measurement,
    measurement_payload,
):
    original = serialize_json(measurement_payload)

    assert prepared_measurement.original_size_bytes == len(original)


def test_prepare_measurement_stored_checksum_is_correct(
    prepared_measurement,
):
    expected = hashlib.sha256(prepared_measurement.body).hexdigest()

    assert prepared_measurement.sha256_hex == expected


def test_prepare_measurement_original_checksum_is_correct(
    prepared_measurement,
    measurement_payload,
):
    original = serialize_json(measurement_payload)

    expected = hashlib.sha256(original).hexdigest()

    assert prepared_measurement.original_sha256_hex == expected


def test_repetitive_measurement_payload_is_compressed(
    prepared_measurement,
):
    assert prepared_measurement.size_bytes < prepared_measurement.original_size_bytes


def test_measurement_preparation_is_deterministic(
    adapter,
    measurement_key,
    measurement_payload,
):
    first = adapter.prepare_json(
        key=measurement_key,
        payload=measurement_payload,
    )

    second = adapter.prepare_json(
        key=measurement_key,
        payload=measurement_payload,
    )

    assert first == second
    assert first.body == second.body
    assert first.sha256_hex == second.sha256_hex


def test_measurement_preparation_makes_no_storage_calls(
    prepared_measurement,
    mock_client,
    block_real_boto3_client,
):
    assert prepared_measurement.size_bytes > 0

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


# ============================================================
# UNCOMPRESSED JSON METADATA PREPARATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "key_fixture",
    [
        "sensor_metadata_key",
        "manifest_key",
        "pipeline_run_key",
        "registry_key",
    ],
)
def test_metadata_remains_uncompressed(
    adapter,
    request,
    key_fixture,
    manifest_payload,
):
    key = request.getfixturevalue(key_fixture)

    prepared = adapter.prepare_json(
        key=key,
        payload=manifest_payload,
    )

    expected = serialize_json(manifest_payload)

    assert prepared.body == expected
    assert prepared.compression == "none"
    assert prepared.content_type == JSON_CONTENT_TYPE

    assert prepared.size_bytes == prepared.original_size_bytes == len(expected)

    assert (
        prepared.sha256_hex
        == prepared.original_sha256_hex
        == hashlib.sha256(expected).hexdigest()
    )


def test_metadata_preparation_is_deterministic(
    adapter,
    manifest_key,
    manifest_payload,
):
    first = adapter.prepare_json(
        key=manifest_key,
        payload=manifest_payload,
    )

    second = adapter.prepare_json(
        key=manifest_key,
        payload=manifest_payload,
    )

    assert first == second


def test_metadata_preparation_makes_no_storage_calls(
    prepared_manifest,
    mock_client,
    block_real_boto3_client,
):
    assert prepared_manifest.size_bytes > 0

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


# ============================================================
# ORIGINAL JSON BYTE PRESERVATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "original",
    [
        b'{"value":155.59}',
        b'{ "value" : 155.59 }',
        b'{\n    "value": 155.59\n}\n',
        b'{"z":1,"a":2}',
        b'{"a":2,"z":1}',
        b'  {"value":155.59}  \n',
        '{"unit":"µg/m³"}'.encode("utf-8"),
        '{"city":"दिल्ली"}'.encode("utf-8"),
    ],
)
@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
def test_prepare_json_bytes_preserves_exact_original(
    adapter,
    request,
    key_fixture,
    original,
):
    key = request.getfixturevalue(key_fixture)

    prepared = adapter.prepare_json_bytes(
        key=key,
        data=original,
    )

    if key.endswith(".json.gz"):

        recovered = decompress_json_bytes(prepared.body)

    else:

        recovered = prepared.body

    assert recovered == original

    assert prepared.original_size_bytes == len(original)

    assert prepared.original_sha256_hex == hashlib.sha256(original).hexdigest()


# ============================================================
# VALID JSON PAYLOAD TYPE TESTS
# ============================================================


@pytest.mark.parametrize(
    "payload",
    [
        {},
        [],
        {"value": 155.59},
        [1, 2, 3],
        "synthetic text",
        "",
        0,
        42,
        -42,
        155.59,
        True,
        False,
        None,
        {
            "city": "दिल्ली",
            "unit": "µg/m³",
        },
        {
            "nested": {
                "measurements": [
                    {"value": 155.59},
                    {"value": 120.0},
                ],
            },
        },
    ],
)
@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
def test_prepare_json_accepts_valid_json_values(
    adapter,
    request,
    key_fixture,
    payload,
):
    key = request.getfixturevalue(key_fixture)

    prepared = adapter.prepare_json(
        key=key,
        payload=payload,
    )

    if prepared.compression == "gzip":

        original = decompress_json_bytes(prepared.body)

    else:

        original = prepared.body

    assert json.loads(original) == payload


# ============================================================
# INVALID PYTHON PAYLOAD TESTS
# ============================================================


@pytest.mark.parametrize(
    "payload",
    [
        object(),
        {1, 2, 3},
        frozenset([1, 2, 3]),
        b"not-json-serializable",
        bytearray(b"not-json-serializable"),
        complex(1, 2),
        float("nan"),
        float("inf"),
        float("-inf"),
        {"value": float("nan")},
        {"value": float("inf")},
        {"value": float("-inf")},
        [1, float("nan")],
        {"value": object()},
    ],
)
def test_prepare_json_rejects_invalid_payloads(
    adapter,
    measurement_key,
    mock_client,
    payload,
):
    with pytest.raises(
        SupabaseStorageError,
        match="Unable to serialize",
    ):
        adapter.prepare_json(
            key=measurement_key,
            payload=payload,
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# INVALID JSON BYTE PAYLOAD TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_data",
    [
        None,
        True,
        123,
        155.59,
        {},
        [],
        "not-bytes",
        bytearray(b'{"value":1}'),
        memoryview(b'{"value":1}'),
        b"",
        b" ",
        b"\n\t",
        b"not-json",
        b"{",
        b"[1,2,",
        b'{"value":}',
        b'{"value":1,}',
        b'{"value":1} trailing-data',
        b"\xff\xfe",
        b'{"value":NaN}',
        b'{"value":Infinity}',
        b'{"value":-Infinity}',
        b"NaN",
        b"Infinity",
        b"-Infinity",
    ],
)
@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
def test_prepare_json_bytes_rejects_invalid_data(
    adapter,
    mock_client,
    request,
    key_fixture,
    invalid_data,
):
    key = request.getfixturevalue(key_fixture)

    with pytest.raises(
        SupabaseStorageError,
        match="Unable to prepare",
    ):
        adapter.prepare_json_bytes(
            key=key,
            data=invalid_data,
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# DETERMINISTIC JSON SERIALIZATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
def test_dictionary_order_does_not_change_prepared_payload(
    adapter,
    request,
    key_fixture,
):
    key = request.getfixturevalue(key_fixture)

    first = adapter.prepare_json(
        key=key,
        payload={
            "z": 1,
            "a": 2,
        },
    )

    second = adapter.prepare_json(
        key=key,
        payload={
            "a": 2,
            "z": 1,
        },
    )

    assert first.body == second.body
    assert first.sha256_hex == second.sha256_hex

    assert first.original_sha256_hex == second.original_sha256_hex


# ============================================================
# PAYLOAD SIZE VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_body",
    [
        None,
        True,
        123,
        "",
        "not-bytes",
        bytearray(b"abc"),
        memoryview(b"abc"),
        [],
        {},
    ],
)
def test_payload_size_validator_requires_bytes(
    adapter,
    invalid_body,
):
    with pytest.raises(
        StorageSafetyError,
        match="Upload body must be bytes",
    ):
        adapter._validate_payload_size(invalid_body)


def test_payload_size_validator_rejects_empty_body(
    adapter,
):
    with pytest.raises(
        StorageSafetyError,
        match="Upload body cannot be empty",
    ):
        adapter._validate_payload_size(b"")


def test_payload_size_validator_accepts_exact_limit(
    adapter,
):
    body = b"x" * MAX_OBJECT_SIZE_BYTES

    assert adapter._validate_payload_size(body) == MAX_OBJECT_SIZE_BYTES


def test_payload_size_validator_rejects_above_limit(
    adapter,
):
    body = b"x" * (MAX_OBJECT_SIZE_BYTES + 1)

    with pytest.raises(
        StorageSafetyError,
        match="exceeds the storage object limit",
    ):
        adapter._validate_payload_size(body)


def test_metadata_preparation_rejects_oversized_payload(
    adapter,
    manifest_key,
    mock_client,
):
    original = b'"' + b"x" * MAX_OBJECT_SIZE_BYTES + b'"'

    with pytest.raises(
        StorageSafetyError,
        match="exceeds the storage object limit",
    ):
        adapter.prepare_json_bytes(
            key=manifest_key,
            data=original,
        )

    assert_no_storage_requests(mock_client)


def test_preparation_rejects_oversized_original_payload(
    adapter,
    measurement_key,
    mock_client,
):
    original = b'"' + b"x" * MAX_UNCOMPRESSED_SIZE_BYTES + b'"'

    with pytest.raises(
        SupabaseStorageError,
        match="Unable to prepare",
    ):
        adapter.prepare_json_bytes(
            key=measurement_key,
            data=original,
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# PREPARED UPLOAD IMMUTABILITY AND SUMMARY TESTS
# ============================================================


def test_prepared_upload_is_immutable(
    prepared_measurement,
):
    with pytest.raises(AttributeError):

        prepared_measurement.key = "modified.json"


def test_prepared_upload_repr_excludes_body(
    prepared_manifest,
):
    representation = repr(prepared_manifest)

    assert repr(prepared_manifest.body) not in representation


def test_prepared_upload_summary_excludes_body(
    prepared_measurement,
):
    summary = prepared_measurement.summary()

    assert "body" not in summary

    json.dumps(summary)


def test_prepared_upload_summary_excludes_credentials(
    prepared_measurement,
):
    summary = json.dumps(prepared_measurement.summary())

    assert TEST_ACCESS_KEY not in summary
    assert TEST_SECRET_KEY not in summary


def test_prepared_upload_summary_contains_correct_metadata(
    prepared_measurement,
):
    prepared = prepared_measurement

    assert prepared.summary() == {
        "provider": "supabase",
        "bucket": prepared.bucket,
        "key": prepared.key,
        "content_type": prepared.content_type,
        "size_bytes": prepared.size_bytes,
        "original_size_bytes": (prepared.original_size_bytes),
        "sha256_hex": prepared.sha256_hex,
        "original_sha256_hex": (prepared.original_sha256_hex),
        "compression": prepared.compression,
    }


# ============================================================
# LOCAL JSON FILE PREPARATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
@pytest.mark.parametrize(
    "path_type",
    [
        str,
        Path,
    ],
)
def test_prepare_json_file_accepts_valid_paths(
    adapter,
    mock_client,
    tmp_path,
    request,
    key_fixture,
    path_type,
):
    source_file = tmp_path / "source.json"

    original = b'{"value":155.59}'

    source_file.write_bytes(original)

    key = request.getfixturevalue(key_fixture)

    prepared = adapter.prepare_json_file(
        key=key,
        file_path=path_type(source_file),
    )

    assert isinstance(prepared, PreparedUpload)
    assert prepared.key == key
    assert prepared.bucket == TEST_BUCKET

    if prepared.compression == "gzip":

        recovered = decompress_json_bytes(prepared.body)

    else:

        recovered = prepared.body

    assert recovered == original

    assert_no_storage_requests(mock_client)


# ============================================================
# ORIGINAL FILE BYTE PRESERVATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "original",
    [
        b'{"value":155.59}',
        b'{ "value" : 155.59 }',
        b'{\n    "value": 155.59\n}\n',
        b'{\r\n    "value": 155.59\r\n}\r\n',
        b'{"z":1,"a":2}',
        b'  {"value":155.59}  \n',
        '{"unit":"µg/m³"}'.encode("utf-8"),
        '{"city":"दिल्ली"}'.encode("utf-8"),
    ],
)
@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
def test_prepare_json_file_preserves_original_bytes(
    adapter,
    mock_client,
    tmp_path,
    request,
    original,
    key_fixture,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(original)

    key = request.getfixturevalue(key_fixture)

    prepared = adapter.prepare_json_file(
        key=key,
        file_path=source_file,
    )

    if prepared.compression == "gzip":

        recovered = decompress_json_bytes(prepared.body)

    else:

        recovered = prepared.body

    assert recovered == original

    assert prepared.original_size_bytes == len(original)

    assert prepared.original_sha256_hex == hashlib.sha256(original).hexdigest()

    assert prepared.sha256_hex == hashlib.sha256(prepared.body).hexdigest()

    assert source_file.read_bytes() == original

    assert_no_storage_requests(mock_client)


# ============================================================
# SOURCE FILE PRESERVATION TESTS
# ============================================================


def test_prepare_json_file_does_not_modify_source(
    adapter,
    measurement_key,
    tmp_path,
):
    source_file = tmp_path / "source.json"

    original = b'{ "value": 155.59 }\n'

    source_file.write_bytes(original)

    before = source_file.stat()

    adapter.prepare_json_file(
        key=measurement_key,
        file_path=source_file,
    )

    after = source_file.stat()

    assert source_file.exists()
    assert source_file.read_bytes() == original
    assert before.st_size == after.st_size
    assert before.st_mtime_ns == after.st_mtime_ns


def test_prepare_json_file_creates_no_additional_files(
    adapter,
    measurement_key,
    tmp_path,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"value":155.59}')

    before = set(tmp_path.iterdir())

    adapter.prepare_json_file(
        key=measurement_key,
        file_path=source_file,
    )

    after = set(tmp_path.iterdir())

    assert before == after


def test_prepare_json_file_is_deterministic(
    adapter,
    measurement_key,
    tmp_path,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"value":155.59}')

    first = adapter.prepare_json_file(
        key=measurement_key,
        file_path=source_file,
    )

    second = adapter.prepare_json_file(
        key=measurement_key,
        file_path=source_file,
    )

    assert first == second


def test_prepare_json_file_matches_byte_preparation(
    adapter,
    measurement_key,
    tmp_path,
):
    source_file = tmp_path / "source.json"

    original = b'{ "value": 155.59 }\n'

    source_file.write_bytes(original)

    from_file = adapter.prepare_json_file(
        key=measurement_key,
        file_path=source_file,
    )

    from_bytes = adapter.prepare_json_bytes(
        key=measurement_key,
        data=original,
    )

    assert from_file == from_bytes


# ============================================================
# INVALID FILE PATH TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_path",
    [
        None,
        True,
        False,
        123,
        155.59,
        [],
        {},
        b"source.json",
        object(),
    ],
)
def test_prepare_json_file_rejects_invalid_path_types(
    adapter,
    measurement_key,
    mock_client,
    invalid_path,
):
    with pytest.raises(
        StorageSafetyError,
        match="Invalid local file path",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=invalid_path,
        )

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_path",
    [
        "",
        " ",
        "\t",
        "\n",
        "   \t\n",
    ],
)
def test_prepare_json_file_rejects_blank_paths(
    adapter,
    measurement_key,
    mock_client,
    invalid_path,
):
    with pytest.raises(
        StorageSafetyError,
        match="Local file path cannot be empty",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=invalid_path,
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# FILE EXTENSION VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "filename",
    [
        "source",
        "source.txt",
        "source.csv",
        "source.gz",
        "source.json.gz",
        "source.parquet",
        "source.JSON",
        "source.Json",
        "source.json.bak",
        "source.json.exe",
    ],
)
def test_prepare_json_file_requires_json_extension(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
    filename,
):
    source_file = tmp_path / filename

    source_file.write_bytes(b'{"value":155.59}')

    with pytest.raises(
        StorageSafetyError,
        match="Source file must use the .json extension",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=source_file,
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# FILE EXISTENCE AND TYPE VALIDATION TESTS
# ============================================================


def test_prepare_json_file_rejects_missing_file(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
):
    source_file = tmp_path / "missing.json"

    with pytest.raises(
        StorageSafetyError,
        match="does not exist or is not a regular file",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=source_file,
        )

    assert_no_storage_requests(mock_client)


def test_prepare_json_file_rejects_directory(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
):
    directory = tmp_path / "directory.json"

    directory.mkdir()

    with pytest.raises(
        StorageSafetyError,
        match="does not exist or is not a regular file",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=directory,
        )

    assert_no_storage_requests(mock_client)


def test_prepare_json_file_rejects_symbolic_link(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"value":155.59}')

    symbolic_link = tmp_path / "link.json"

    symbolic_link.symlink_to(source_file)

    with pytest.raises(
        StorageSafetyError,
        match="Symbolic links are not permitted",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=symbolic_link,
        )

    assert_no_storage_requests(mock_client)


def test_prepare_json_file_rejects_broken_symbolic_link(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
):
    missing_file = tmp_path / "missing.json"

    symbolic_link = tmp_path / "broken.json"

    symbolic_link.symlink_to(missing_file)

    with pytest.raises(
        StorageSafetyError,
        match="Symbolic links are not permitted",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=symbolic_link,
        )

    assert_no_storage_requests(mock_client)


# ============================================================
# INVALID FILE CONTENT TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_content",
    [
        b"",
        b" ",
        b"\n\t",
        b"not-json",
        b"{",
        b"[1,2,",
        b'{"value":}',
        b'{"value":1,}',
        b'{"value":1} trailing-data',
        b"\xff\xfe",
        b'{"value":NaN}',
        b'{"value":Infinity}',
        b'{"value":-Infinity}',
    ],
)
@pytest.mark.parametrize(
    "key_fixture",
    [
        "measurement_key",
        "manifest_key",
    ],
)
def test_prepare_json_file_rejects_invalid_content(
    adapter,
    mock_client,
    tmp_path,
    request,
    key_fixture,
    invalid_content,
):
    source_file = tmp_path / "invalid.json"

    source_file.write_bytes(invalid_content)

    key = request.getfixturevalue(key_fixture)

    with pytest.raises(
        SupabaseStorageError,
        match="Unable to prepare",
    ):
        adapter.prepare_json_file(
            key=key,
            file_path=source_file,
        )

    assert source_file.read_bytes() == invalid_content

    assert_no_storage_requests(mock_client)


# ============================================================
# LOCAL FILE SIZE LIMIT TESTS
# ============================================================


def test_prepare_json_file_rejects_oversized_source(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
):
    source_file = tmp_path / "oversized.json"

    # Create a logically large file without constructing
    # a large Python bytes object.

    with source_file.open("wb") as stream:

        stream.truncate(MAX_UNCOMPRESSED_SIZE_BYTES + 1)

    assert source_file.stat().st_size > MAX_UNCOMPRESSED_SIZE_BYTES

    with pytest.raises(
        StorageSafetyError,
        match="Source file exceeds",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=source_file,
        )

    assert_no_storage_requests(mock_client)


def test_prepare_json_file_detects_growth_after_stat(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
    monkeypatch,
):
    source_file = tmp_path / "growing.json"

    source_file.write_bytes(b'{"value":155.59}')

    # Simulate a file that grows after its initial
    # filesystem size validation.

    oversized_data = b"x" * (MAX_UNCOMPRESSED_SIZE_BYTES + 1)

    fake_stream = io.BytesIO(oversized_data)

    open_mock = Mock(return_value=fake_stream)

    monkeypatch.setattr(
        Path,
        "open",
        open_mock,
    )

    with pytest.raises(
        StorageSafetyError,
        match="Source file exceeds",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=source_file,
        )

    open_mock.assert_called_once_with("rb")

    assert fake_stream.closed

    assert_no_storage_requests(mock_client)


# ============================================================
# FILESYSTEM ERROR HANDLING TESTS
# ============================================================


@pytest.mark.parametrize(
    "filesystem_error",
    [
        PermissionError("Synthetic permission failure"),
        OSError("Synthetic filesystem failure"),
        ValueError("Synthetic invalid path failure"),
    ],
)
def test_prepare_json_file_handles_open_errors(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
    monkeypatch,
    filesystem_error,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"value":155.59}')

    monkeypatch.setattr(
        Path,
        "open",
        Mock(side_effect=filesystem_error),
    )

    with pytest.raises(
        SupabaseStorageError,
        match="Unable to read the local JSON file",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=source_file,
        )

    assert_no_storage_requests(mock_client)


def test_prepare_json_file_handles_read_failure(
    adapter,
    measurement_key,
    mock_client,
    tmp_path,
    monkeypatch,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"value":155.59}')

    failing_stream = Mock()

    failing_stream.read.side_effect = OSError("Synthetic read failure")

    context_manager = Mock()

    context_manager.__enter__ = Mock(return_value=failing_stream)

    context_manager.__exit__ = Mock(return_value=False)

    monkeypatch.setattr(
        Path,
        "open",
        Mock(return_value=context_manager),
    )

    with pytest.raises(
        SupabaseStorageError,
        match="Unable to read the local JSON file",
    ):
        adapter.prepare_json_file(
            key=measurement_key,
            file_path=source_file,
        )

    failing_stream.read.assert_called_once_with(MAX_UNCOMPRESSED_SIZE_BYTES + 1)

    context_manager.__exit__.assert_called_once()

    assert_no_storage_requests(mock_client)


# ============================================================
# LOCAL FILE CLOUD EXECUTION SAFETY TEST
# ============================================================


def test_prepare_json_file_makes_no_cloud_requests(
    adapter,
    measurement_key,
    mock_client,
    block_real_boto3_client,
    tmp_path,
):
    source_file = tmp_path / "source.json"

    source_file.write_bytes(b'{"value":155.59}')

    prepared = adapter.prepare_json_file(
        key=measurement_key,
        file_path=source_file,
    )

    assert prepared.size_bytes > 0

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


# ============================================================
# VALID PREPARED UPLOAD TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_validate_prepared_upload_accepts_valid_payload(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    validated = adapter.validate_prepared_upload(prepared)

    assert validated is prepared

    assert_no_storage_requests(mock_client)


# ============================================================
# INVALID PREPARED UPLOAD TYPE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_upload",
    [
        None,
        True,
        False,
        123,
        155.59,
        "",
        "invalid-upload",
        b"invalid-upload",
        [],
        {},
        object(),
    ],
)
def test_validate_prepared_upload_rejects_invalid_type(
    adapter,
    mock_client,
    invalid_upload,
):
    with pytest.raises(
        StorageSafetyError,
        match="Invalid prepared upload object",
    ):
        adapter.validate_prepared_upload(invalid_upload)

    assert_no_storage_requests(mock_client)


# ============================================================
# DESTINATION BUCKET TAMPERING TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_bucket",
    [
        None,
        True,
        123,
        "",
        "another-bucket",
        "AIR-QUALITY-RAW",
        "air-quality-raw ",
        " air-quality-raw",
    ],
)
def test_validate_prepared_upload_rejects_wrong_bucket(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_bucket,
):
    tampered = replace(
        prepared_measurement,
        bucket=invalid_bucket,
    )

    with pytest.raises(
        StorageSafetyError,
        match="Prepared upload bucket mismatch",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# INVALID PREPARED BODY TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_body",
    [
        None,
        True,
        123,
        "not-bytes",
        bytearray(b"abc"),
        memoryview(b"abc"),
        [],
        {},
    ],
)
def test_validate_prepared_upload_requires_bytes(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_body,
):
    tampered = replace(
        prepared_measurement,
        body=invalid_body,
    )

    with pytest.raises(
        StorageSafetyError,
        match="Upload body must be bytes",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


def test_validate_prepared_upload_rejects_empty_body(
    adapter,
    mock_client,
    prepared_measurement,
):
    tampered = replace(
        prepared_measurement,
        body=b"",
    )

    with pytest.raises(
        StorageSafetyError,
        match="Upload body cannot be empty",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


def test_validate_prepared_upload_rejects_oversized_body(
    adapter,
    mock_client,
    prepared_measurement,
):
    tampered = replace(
        prepared_measurement,
        body=b"x" * (MAX_OBJECT_SIZE_BYTES + 1),
    )

    with pytest.raises(
        StorageSafetyError,
        match="exceeds the storage object limit",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# STORED SIZE METADATA VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_size",
    [
        None,
        True,
        False,
        0,
        -1,
        1.5,
        "100",
        [],
        {},
    ],
)
def test_validate_prepared_upload_rejects_invalid_size(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_size,
):
    tampered = replace(
        prepared_measurement,
        size_bytes=invalid_size,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid upload size metadata",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "difference",
    [
        -1,
        1,
        100,
    ],
)
def test_validate_prepared_upload_detects_size_mismatch(
    adapter,
    mock_client,
    prepared_measurement,
    difference,
):
    tampered = replace(
        prepared_measurement,
        size_bytes=(prepared_measurement.size_bytes + difference),
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Prepared upload size mismatch",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# ORIGINAL SIZE METADATA VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_size",
    [
        None,
        True,
        False,
        0,
        -1,
        1.5,
        "100",
        [],
        {},
        MAX_UNCOMPRESSED_SIZE_BYTES + 1,
    ],
)
def test_validate_prepared_upload_rejects_invalid_original_size(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_size,
):
    tampered = replace(
        prepared_measurement,
        original_size_bytes=invalid_size,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid original size metadata",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "difference",
    [
        -1,
        1,
        100,
    ],
)
def test_validate_prepared_upload_detects_original_size_mismatch(
    adapter,
    mock_client,
    prepared_measurement,
    difference,
):
    tampered = replace(
        prepared_measurement,
        original_size_bytes=(prepared_measurement.original_size_bytes + difference),
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Original payload size mismatch",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# SHA-256 DIGEST FORMAT VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name",
    [
        "sha256_hex",
        "original_sha256_hex",
    ],
)
@pytest.mark.parametrize(
    "invalid_digest",
    [
        None,
        True,
        123,
        [],
        {},
        b"a" * 64,
        "",
        "a" * 63,
        "a" * 65,
        "A" * 64,
        "g" * 64,
        " " * 64,
        ("a" * 64) + "\n",
    ],
)
def test_validate_prepared_upload_rejects_invalid_digest(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_digest,
):
    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_digest,
        },
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid SHA-256 digest",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# CHECKSUM MISMATCH DETECTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_validate_prepared_upload_detects_stored_checksum_mismatch(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    tampered = replace(
        prepared,
        sha256_hex="0" * 64,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Prepared upload SHA-256 mismatch",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_validate_prepared_upload_detects_original_checksum_mismatch(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    tampered = replace(
        prepared,
        original_sha256_hex="0" * 64,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Original payload SHA-256 mismatch",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# SAME-SIZE BODY CORRUPTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_validate_prepared_upload_detects_same_size_corruption(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    corrupted = bytearray(prepared.body)

    corrupted[-1] ^= 1

    corrupted = bytes(corrupted)

    assert len(corrupted) == prepared.size_bytes
    assert corrupted != prepared.body

    tampered = replace(
        prepared,
        body=corrupted,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Prepared upload SHA-256 mismatch",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# MEASUREMENT COMPRESSION METADATA TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_compression",
    [
        None,
        True,
        "",
        "none",
        "zip",
        "GZIP",
        "zstd",
    ],
)
def test_measurement_requires_gzip_compression_metadata(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_compression,
):
    tampered = replace(
        prepared_measurement,
        compression=invalid_compression,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid measurement compression metadata",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_content_type",
    [
        None,
        True,
        "",
        "application/json",
        "application/octet-stream",
        "text/plain",
        "application/x-gzip",
    ],
)
def test_measurement_requires_gzip_content_type(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_content_type,
):
    tampered = replace(
        prepared_measurement,
        content_type=invalid_content_type,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid GZIP content type",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# JSON METADATA COMPRESSION VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_compression",
    [
        None,
        True,
        "",
        "gzip",
        "zip",
        "NONE",
        "zstd",
    ],
)
def test_metadata_requires_no_compression(
    adapter,
    mock_client,
    prepared_manifest,
    invalid_compression,
):
    tampered = replace(
        prepared_manifest,
        compression=invalid_compression,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Metadata objects must be uncompressed",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_content_type",
    [
        None,
        True,
        "",
        "application/gzip",
        "application/octet-stream",
        "text/plain",
        "application/json; charset=utf-8",
    ],
)
def test_metadata_requires_json_content_type(
    adapter,
    mock_client,
    prepared_manifest,
    invalid_content_type,
):
    tampered = replace(
        prepared_manifest,
        content_type=invalid_content_type,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid JSON content type",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# INVALID CONTENT WITH RECALCULATED CHECKSUM TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_body",
    [
        b"not-gzip",
        b"\x1f\x8b",
        b"\x1f\x8b\x08\x00",
        b'{"value":155.59}',
    ],
)
def test_invalid_gzip_rejected_even_with_matching_checksum(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_body,
):
    tampered = replace(
        prepared_measurement,
        body=invalid_body,
        size_bytes=len(invalid_body),
        sha256_hex=hashlib.sha256(invalid_body).hexdigest(),
    )

    with pytest.raises(
        StorageIntegrityError,
        match="invalid JSON or GZIP data",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_body",
    [
        b"not-json",
        b"{",
        b'{"value":}',
        b"\xff\xfe",
        b'{"value":NaN}',
        b'{"value":Infinity}',
    ],
)
def test_invalid_json_rejected_even_with_matching_checksums(
    adapter,
    mock_client,
    prepared_manifest,
    invalid_body,
):
    digest = hashlib.sha256(invalid_body).hexdigest()

    tampered = replace(
        prepared_manifest,
        body=invalid_body,
        size_bytes=len(invalid_body),
        original_size_bytes=len(invalid_body),
        sha256_hex=digest,
        original_sha256_hex=digest,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="invalid JSON or GZIP data",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


def test_recalculated_stored_checksum_does_not_hide_corruption(
    adapter,
    mock_client,
    prepared_measurement,
):
    corrupted = bytearray(prepared_measurement.body)

    # Corrupt the GZIP CRC32 trailer.

    corrupted[-8] ^= 1

    corrupted = bytes(corrupted)

    tampered = replace(
        prepared_measurement,
        body=corrupted,
        sha256_hex=hashlib.sha256(corrupted).hexdigest(),
    )

    with pytest.raises(
        StorageIntegrityError,
        match="invalid JSON or GZIP data",
    ):
        adapter.validate_prepared_upload(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# INTEGRITY VALIDATION CLOUD SAFETY TEST
# ============================================================


def test_integrity_validation_makes_no_cloud_requests(
    adapter,
    mock_client,
    prepared_measurement,
    prepared_manifest,
    block_real_boto3_client,
):
    adapter.validate_prepared_upload(prepared_measurement)

    adapter.validate_prepared_upload(prepared_manifest)

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


# ============================================================
# SUCCESSFUL DRY-RUN EXECUTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_returns_successful_status(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.dry_run(prepared)

    assert isinstance(result, dict)
    assert result["status"] == "dry_run"
    assert result["validation_status"] == "passed"
    assert result["integrity_verified"] is True


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_preserves_prepared_upload_summary(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.dry_run(prepared)

    for field, expected in prepared.summary().items():

        assert result[field] == expected


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_returns_complete_expected_summary(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.dry_run(prepared)

    assert result == {
        **prepared.summary(),
        "status": "dry_run",
        "validation_status": "passed",
        "integrity_verified": True,
        "allow_overwrite": False,
        "cloud_execution_enabled": False,
        "cloud_requests": 0,
        "bytes_uploaded": 0,
    }


# ============================================================
# DRY-RUN SAFETY STATUS TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, expected",
    [
        ("allow_overwrite", False),
        ("cloud_execution_enabled", False),
        ("cloud_requests", 0),
        ("bytes_uploaded", 0),
    ],
)
def test_dry_run_reports_correct_safety_status(
    adapter,
    prepared_measurement,
    field_name,
    expected,
):
    result = adapter.dry_run(prepared_measurement)

    assert type(result[field_name]) is type(expected)
    assert result[field_name] == expected


def test_dry_run_makes_no_mocked_storage_requests(
    adapter,
    mock_client,
    prepared_measurement,
):
    adapter.dry_run(prepared_measurement)

    assert_no_storage_requests(mock_client)


def test_dry_run_creates_no_real_boto3_client(
    adapter,
    prepared_measurement,
    block_real_boto3_client,
):
    adapter.dry_run(prepared_measurement)

    block_real_boto3_client.assert_not_called()


def test_dry_run_requires_no_injected_client(
    adapter_without_mock,
    prepared_measurement,
    block_real_boto3_client,
):
    result = adapter_without_mock.dry_run(prepared_measurement)

    assert result["status"] == "dry_run"
    assert result["integrity_verified"] is True
    assert result["cloud_requests"] == 0

    block_real_boto3_client.assert_not_called()


def test_dry_run_performs_no_destructive_operations(
    adapter,
    mock_client,
    prepared_measurement,
):
    adapter.dry_run(prepared_measurement)

    assert_no_destructive_requests(mock_client)

    mock_client.put_object.assert_not_called()
    mock_client.get_object.assert_not_called()
    mock_client.head_object.assert_not_called()
    mock_client.list_objects_v2.assert_not_called()


# ============================================================
# DRY-RUN SUMMARY SECURITY TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_summary_is_json_serializable(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.dry_run(prepared)

    serialized = json.dumps(result)

    assert json.loads(serialized) == result


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_summary_excludes_raw_body(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.dry_run(prepared)

    assert "body" not in result

    assert not any(isinstance(value, bytes) for value in result.values())


def test_dry_run_summary_excludes_credentials(
    adapter,
    prepared_measurement,
):
    result = adapter.dry_run(prepared_measurement)

    serialized = json.dumps(result)

    assert TEST_ACCESS_KEY not in serialized
    assert TEST_SECRET_KEY not in serialized

    assert "access_key_id" not in result
    assert "secret_access_key" not in result


def test_dry_run_does_not_claim_remote_verification(
    adapter,
    prepared_measurement,
):
    result = adapter.dry_run(prepared_measurement)

    assert result["integrity_verified"] is True

    assert (
        result.get(
            "remote_integrity_verified",
            False,
        )
        is False
    )

    assert result["cloud_requests"] == 0


# ============================================================
# DRY-RUN REPEATABILITY AND IMMUTABILITY TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_is_deterministic(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    first = adapter.dry_run(prepared)
    second = adapter.dry_run(prepared)

    assert first == second

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_dry_run_does_not_modify_prepared_upload(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    snapshot = replace(prepared)

    adapter.dry_run(prepared)

    assert prepared == snapshot
    assert prepared.body == snapshot.body


def test_dry_run_returns_independent_summary_objects(
    adapter,
    prepared_measurement,
):
    first = adapter.dry_run(prepared_measurement)

    first["status"] = "modified"
    first["cloud_requests"] = 999

    second = adapter.dry_run(prepared_measurement)

    assert second["status"] == "dry_run"
    assert second["cloud_requests"] == 0

    assert first is not second


# ============================================================
# DRY-RUN INVALID INPUT TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_upload",
    [
        None,
        True,
        123,
        "invalid-upload",
        [],
        {},
    ],
)
def test_dry_run_rejects_invalid_prepared_upload(
    adapter,
    mock_client,
    invalid_upload,
):
    with pytest.raises(
        StorageSafetyError,
        match="Invalid prepared upload object",
    ):
        adapter.dry_run(invalid_upload)

    assert_no_storage_requests(mock_client)


# ============================================================
# DRY-RUN TAMPERING DETECTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, invalid_value, expected_error",
    [
        (
            "bucket",
            "another-bucket",
            StorageSafetyError,
        ),
        (
            "key",
            "uploads/test.json",
            StorageSafetyError,
        ),
        (
            "body",
            b"",
            StorageSafetyError,
        ),
        (
            "body",
            "not-bytes",
            StorageSafetyError,
        ),
        (
            "size_bytes",
            0,
            StorageIntegrityError,
        ),
        (
            "original_size_bytes",
            -1,
            StorageIntegrityError,
        ),
        (
            "sha256_hex",
            "0" * 64,
            StorageIntegrityError,
        ),
        (
            "original_sha256_hex",
            "0" * 64,
            StorageIntegrityError,
        ),
        (
            "compression",
            "none",
            StorageIntegrityError,
        ),
        (
            "content_type",
            "text/plain",
            StorageIntegrityError,
        ),
    ],
)
def test_dry_run_rejects_tampered_payload(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_value,
    expected_error,
):
    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_value,
        },
    )

    with pytest.raises(expected_error):
        adapter.dry_run(tampered)

    assert_no_storage_requests(mock_client)


# ============================================================
# DRY-RUN CONFIGURATION TAMPERING TESTS
# ============================================================


@pytest.mark.parametrize(
    "flag_name",
    SAFETY_FLAGS,
)
def test_dry_run_rejects_unsafe_configuration(
    adapter,
    config,
    mock_client,
    prepared_measurement,
    flag_name,
):
    object.__setattr__(
        config,
        flag_name,
        True,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        adapter.dry_run(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# DRY-RUN INTEGRITY VALIDATION DELEGATION TEST
# ============================================================


def test_dry_run_invokes_integrity_validation(
    adapter,
    prepared_measurement,
    monkeypatch,
):
    validator = Mock(wraps=adapter.validate_prepared_upload)

    monkeypatch.setattr(
        adapter,
        "validate_prepared_upload",
        validator,
    )

    result = adapter.dry_run(prepared_measurement)

    validator.assert_called_once_with(prepared_measurement)

    assert result["integrity_verified"] is True


def test_dry_run_propagates_integrity_validation_failure(
    adapter,
    mock_client,
    prepared_measurement,
    monkeypatch,
):
    validator = Mock(side_effect=StorageIntegrityError("Synthetic integrity failure"))

    monkeypatch.setattr(
        adapter,
        "validate_prepared_upload",
        validator,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Synthetic integrity failure",
    ):
        adapter.dry_run(prepared_measurement)

    validator.assert_called_once_with(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# PUT OBJECT REQUEST CONSTRUCTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_contains_exact_expected_fields(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    assert set(put_request) == {
        "Bucket",
        "Key",
        "Body",
        "ContentType",
        "ContentLength",
        "IfNoneMatch",
        "ChecksumAlgorithm",
        "ChecksumSHA256",
        "Metadata",
    }


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_uses_correct_destination(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    assert put_request["Bucket"] == TEST_BUCKET
    assert put_request["Key"] == prepared.key


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_preserves_exact_body(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    assert put_request["Body"] == prepared.body

    assert put_request["ContentLength"] == len(prepared.body) == prepared.size_bytes


def test_measurement_put_request_uses_gzip_content_type(
    adapter,
    prepared_measurement,
):
    put_request = adapter._build_put_object_request(prepared_measurement)

    assert put_request["ContentType"] == GZIP_CONTENT_TYPE


def test_manifest_put_request_uses_json_content_type(
    adapter,
    prepared_manifest,
):
    put_request = adapter._build_put_object_request(prepared_manifest)

    assert put_request["ContentType"] == JSON_CONTENT_TYPE


# ============================================================
# CONDITIONAL WRITE SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_requires_object_not_to_exist(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    assert put_request["IfNoneMatch"] == "*"

    assert "IfMatch" not in put_request


def test_put_request_rejects_overwrite_configuration(
    adapter,
    config,
    mock_client,
    prepared_measurement,
):
    object.__setattr__(
        config,
        "allow_overwrite",
        True,
    )

    with pytest.raises(
        StorageSafetyError,
        match="allow_overwrite",
    ):
        adapter._build_put_object_request(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# PROVIDER CHECKSUM REQUEST TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_uses_sha256_algorithm(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    assert put_request["ChecksumAlgorithm"] == "SHA256"


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_uses_correct_base64_checksum(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    expected = calculate_base64_sha256(prepared.body)

    assert put_request["ChecksumSHA256"] == expected


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_checksum_decodes_to_sha256_digest(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    decoded = base64.b64decode(
        put_request["ChecksumSHA256"],
        validate=True,
    )

    assert len(decoded) == 32

    assert decoded.hex() == prepared.sha256_hex

    assert decoded == hashlib.sha256(prepared.body).digest()


# ============================================================
# CUSTOM OBJECT METADATA TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_contains_exact_custom_metadata(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    assert put_request["Metadata"] == {
        "sha256": prepared.sha256_hex,
        "original-sha256": (prepared.original_sha256_hex),
        "original-size-bytes": str(prepared.original_size_bytes),
        "stored-size-bytes": str(prepared.size_bytes),
        "compression": prepared.compression,
    }


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_put_request_metadata_values_are_strings(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    put_request = adapter._build_put_object_request(prepared)

    metadata = put_request["Metadata"]

    assert all(
        isinstance(key, str) and isinstance(value, str)
        for key, value in metadata.items()
    )


def test_measurement_request_metadata_identifies_gzip(
    adapter,
    prepared_measurement,
):
    put_request = adapter._build_put_object_request(prepared_measurement)

    assert put_request["Metadata"]["compression"] == "gzip"


def test_manifest_request_metadata_identifies_no_compression(
    adapter,
    prepared_manifest,
):
    put_request = adapter._build_put_object_request(prepared_manifest)

    assert put_request["Metadata"]["compression"] == "none"


# ============================================================
# PROVIDER COMPATIBILITY REQUEST TESTS
# ============================================================


@pytest.mark.parametrize(
    "unsupported_field",
    [
        "StorageClass",
        "ServerSideEncryption",
        "SSEKMSKeyId",
        "SSECustomerAlgorithm",
        "SSECustomerKey",
        "ACL",
        "GrantRead",
        "GrantWriteACP",
        "ObjectLockMode",
        "ObjectLockRetainUntilDate",
        "ObjectLockLegalHoldStatus",
        "Tagging",
        "ContentEncoding",
        "WebsiteRedirectLocation",
    ],
)
def test_put_request_excludes_unconfigured_fields(
    adapter,
    prepared_measurement,
    unsupported_field,
):
    put_request = adapter._build_put_object_request(prepared_measurement)

    assert unsupported_field not in put_request


# ============================================================
# PUT REQUEST REPEATABILITY TESTS
# ============================================================


def test_put_request_construction_is_deterministic(
    adapter,
    prepared_measurement,
):
    first = adapter._build_put_object_request(prepared_measurement)

    second = adapter._build_put_object_request(prepared_measurement)

    assert first == second


def test_put_request_returns_independent_dictionaries(
    adapter,
    prepared_measurement,
):
    first = adapter._build_put_object_request(prepared_measurement)

    first["Bucket"] = "modified-bucket"
    first["Metadata"]["sha256"] = "modified"

    second = adapter._build_put_object_request(prepared_measurement)

    assert second["Bucket"] == TEST_BUCKET

    assert second["Metadata"]["sha256"] == prepared_measurement.sha256_hex

    assert first is not second

    assert first["Metadata"] is not second["Metadata"]


def test_put_request_does_not_modify_prepared_upload(
    adapter,
    prepared_measurement,
):
    snapshot = replace(prepared_measurement)

    adapter._build_put_object_request(prepared_measurement)

    assert prepared_measurement == snapshot


# ============================================================
# GET OBJECT REQUEST CONSTRUCTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_get_request_contains_exact_expected_fields(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    get_request = adapter._build_get_object_request(prepared)

    assert get_request == {
        "Bucket": prepared.bucket,
        "Key": prepared.key,
    }


@pytest.mark.parametrize(
    "excluded_field",
    [
        "Body",
        "ContentType",
        "ContentLength",
        "ChecksumAlgorithm",
        "ChecksumSHA256",
        "ChecksumMode",
        "Metadata",
        "Range",
        "VersionId",
        "IfNoneMatch",
        "IfMatch",
    ],
)
def test_get_request_excludes_unconfigured_fields(
    adapter,
    prepared_measurement,
    excluded_field,
):
    get_request = adapter._build_get_object_request(prepared_measurement)

    assert excluded_field not in get_request


def test_get_request_construction_is_deterministic(
    adapter,
    prepared_measurement,
):
    first = adapter._build_get_object_request(prepared_measurement)

    second = adapter._build_get_object_request(prepared_measurement)

    assert first == second


def test_get_request_returns_independent_dictionaries(
    adapter,
    prepared_measurement,
):
    first = adapter._build_get_object_request(prepared_measurement)

    first["Bucket"] = "modified-bucket"

    second = adapter._build_get_object_request(prepared_measurement)

    assert second["Bucket"] == TEST_BUCKET
    assert first is not second


def test_put_and_get_requests_target_same_object(
    adapter,
    prepared_measurement,
):
    put_request = adapter._build_put_object_request(prepared_measurement)

    get_request = adapter._build_get_object_request(prepared_measurement)

    assert put_request["Bucket"] == get_request["Bucket"]

    assert put_request["Key"] == get_request["Key"]


# ============================================================
# REQUEST CONSTRUCTION INTEGRITY SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "method_name",
    [
        "_build_put_object_request",
        "_build_get_object_request",
    ],
)
@pytest.mark.parametrize(
    "field_name, invalid_value, expected_error",
    [
        (
            "bucket",
            "another-bucket",
            StorageSafetyError,
        ),
        (
            "key",
            "uploads/test.json",
            StorageSafetyError,
        ),
        (
            "body",
            b"",
            StorageSafetyError,
        ),
        (
            "size_bytes",
            0,
            StorageIntegrityError,
        ),
        (
            "original_size_bytes",
            -1,
            StorageIntegrityError,
        ),
        (
            "sha256_hex",
            "0" * 64,
            StorageIntegrityError,
        ),
        (
            "original_sha256_hex",
            "0" * 64,
            StorageIntegrityError,
        ),
        (
            "compression",
            "none",
            StorageIntegrityError,
        ),
        (
            "content_type",
            "text/plain",
            StorageIntegrityError,
        ),
    ],
)
def test_request_construction_rejects_tampered_payload(
    adapter,
    mock_client,
    prepared_measurement,
    method_name,
    field_name,
    invalid_value,
    expected_error,
):
    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_value,
        },
    )

    method = getattr(
        adapter,
        method_name,
    )

    with pytest.raises(expected_error):

        method(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "method_name",
    [
        "_build_put_object_request",
        "_build_get_object_request",
    ],
)
@pytest.mark.parametrize(
    "flag_name",
    SAFETY_FLAGS,
)
def test_request_construction_rejects_unsafe_configuration(
    adapter,
    config,
    mock_client,
    prepared_measurement,
    method_name,
    flag_name,
):
    object.__setattr__(
        config,
        flag_name,
        True,
    )

    method = getattr(
        adapter,
        method_name,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        method(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# REQUEST CONSTRUCTION CLOUD SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "method_name",
    [
        "_build_put_object_request",
        "_build_get_object_request",
    ],
)
def test_request_construction_makes_no_cloud_requests(
    adapter,
    mock_client,
    prepared_measurement,
    block_real_boto3_client,
    method_name,
):
    method = getattr(
        adapter,
        method_name,
    )

    result = method(prepared_measurement)

    assert isinstance(result, dict)

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


@pytest.mark.parametrize(
    "method_name",
    [
        "_build_put_object_request",
        "_build_get_object_request",
    ],
)
def test_request_construction_requires_no_mock_client(
    adapter_without_mock,
    prepared_measurement,
    block_real_boto3_client,
    method_name,
):
    method = getattr(
        adapter_without_mock,
        method_name,
    )

    result = method(prepared_measurement)

    assert result["Bucket"] == TEST_BUCKET

    assert result["Key"] == prepared_measurement.key

    block_real_boto3_client.assert_not_called()


# ============================================================
# SUCCESSFUL MOCKED UPLOAD TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_simulated_upload_succeeds(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.simulate_upload(prepared)

    assert result["status"] == "simulated_upload"
    assert result["http_status_code"] == 200

    mock_client.put_object.assert_called_once()


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_simulated_upload_returns_exact_summary(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    result = adapter.simulate_upload(prepared)

    assert result == {
        **prepared.summary(),
        "status": "simulated_upload",
        "http_status_code": 200,
        "conditional_write_requested": True,
        "overwrite_allowed": False,
        "remote_integrity_verified": False,
        "simulated_bytes_uploaded": (prepared.size_bytes),
        "bytes_uploaded": 0,
        "mocked_s3_requests": 1,
        "cloud_requests": 0,
        "cloud_execution_enabled": False,
    }


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_simulated_upload_sends_exact_request(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    expected = adapter._build_put_object_request(prepared)

    adapter.simulate_upload(prepared)

    mock_client.put_object.assert_called_once_with(**expected)


def test_simulated_upload_requests_conditional_write(
    adapter,
    mock_client,
    prepared_measurement,
):
    result = adapter.simulate_upload(prepared_measurement)

    arguments = mock_client.put_object.call_args.kwargs

    assert arguments["IfNoneMatch"] == "*"

    assert result["conditional_write_requested"] is True
    assert result["overwrite_allowed"] is False


def test_simulated_upload_preserves_prepared_payload(
    adapter,
    prepared_measurement,
):
    snapshot = replace(prepared_measurement)

    adapter.simulate_upload(prepared_measurement)

    assert prepared_measurement == snapshot


def test_simulated_upload_summary_is_json_serializable(
    adapter,
    prepared_measurement,
):
    result = adapter.simulate_upload(prepared_measurement)

    assert json.loads(json.dumps(result)) == result


def test_simulated_upload_summary_excludes_sensitive_data(
    adapter,
    prepared_measurement,
):
    result = adapter.simulate_upload(prepared_measurement)

    serialized = json.dumps(result)

    assert "body" not in result
    assert TEST_ACCESS_KEY not in serialized
    assert TEST_SECRET_KEY not in serialized


# ============================================================
# MOCKED UPLOAD SAFETY STATUS TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, expected",
    [
        ("conditional_write_requested", True),
        ("overwrite_allowed", False),
        ("remote_integrity_verified", False),
        ("bytes_uploaded", 0),
        ("mocked_s3_requests", 1),
        ("cloud_requests", 0),
        ("cloud_execution_enabled", False),
    ],
)
def test_simulated_upload_reports_correct_safety_status(
    adapter,
    prepared_measurement,
    field_name,
    expected,
):
    result = adapter.simulate_upload(prepared_measurement)

    assert type(result[field_name]) is type(expected)
    assert result[field_name] == expected


def test_simulated_upload_performs_only_one_put(
    adapter,
    mock_client,
    prepared_measurement,
):
    adapter.simulate_upload(prepared_measurement)

    assert len(mock_client.mock_calls) == 1

    mock_client.put_object.assert_called_once()


def test_simulated_upload_performs_no_preflight_head(
    adapter,
    mock_client,
    prepared_measurement,
):
    adapter.simulate_upload(prepared_measurement)

    mock_client.head_object.assert_not_called()
    mock_client.list_objects_v2.assert_not_called()


def test_simulated_upload_performs_no_download(
    adapter,
    mock_client,
    prepared_measurement,
):
    adapter.simulate_upload(prepared_measurement)

    mock_client.get_object.assert_not_called()


def test_simulated_upload_performs_no_destructive_operations(
    adapter,
    mock_client,
    prepared_measurement,
):
    adapter.simulate_upload(prepared_measurement)

    assert_no_destructive_requests(mock_client)


def test_simulated_upload_creates_no_real_client(
    adapter,
    prepared_measurement,
    block_real_boto3_client,
):
    adapter.simulate_upload(prepared_measurement)

    block_real_boto3_client.assert_not_called()


# ============================================================
# DUPLICATE OBJECT ERROR TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status",
    [
        ("PreconditionFailed", 412),
        ("412", 412),
        ("UnknownError", 412),
        ("PreconditionFailed", 400),
        ("412", 400),
    ],
)
def test_simulated_upload_rejects_duplicate_objects(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
):
    mock_client.put_object.side_effect = make_client_error(code, status)

    with pytest.raises(
        DuplicateObjectError,
        match="Object already exists",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    mock_client.get_object.assert_not_called()
    mock_client.head_object.assert_not_called()

    assert_no_destructive_requests(mock_client)


# ============================================================
# CONCURRENT WRITE CONFLICT TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status",
    [
        ("ConditionalRequestConflict", 409),
        ("409", 409),
        ("UnknownError", 409),
        ("ConditionalRequestConflict", 400),
        ("409", 400),
    ],
)
def test_simulated_upload_rejects_concurrent_conflicts(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
):
    mock_client.put_object.side_effect = make_client_error(code, status)

    with pytest.raises(
        ConcurrentWriteError,
        match="Concurrent storage write conflict",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    mock_client.get_object.assert_not_called()

    assert_no_destructive_requests(mock_client)


# ============================================================
# AUTHENTICATION AND AUTHORIZATION ERROR TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status",
    [
        ("AccessDenied", 403),
        ("InvalidAccessKeyId", 403),
        ("SignatureDoesNotMatch", 403),
        ("ExpiredToken", 403),
        ("UnknownError", 401),
        ("UnknownError", 403),
        ("AccessDenied", 400),
        ("InvalidAccessKeyId", 400),
        ("SignatureDoesNotMatch", 400),
        ("ExpiredToken", 400),
    ],
)
def test_simulated_upload_handles_authentication_errors(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
):
    mock_client.put_object.side_effect = make_client_error(code, status)

    with pytest.raises(
        SupabaseStorageError,
        match="authentication or authorization failed",
    ) as error:
        adapter.simulate_upload(prepared_measurement)

    assert type(error.value) is SupabaseStorageError

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# MISSING DESTINATION BUCKET TESTS
# ============================================================


def test_simulated_upload_handles_missing_bucket(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.put_object.side_effect = make_client_error("NoSuchBucket", 404)

    with pytest.raises(
        SupabaseStorageError,
        match="Destination storage bucket is unavailable",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# PROVIDER CHECKSUM REJECTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "code",
    [
        "BadDigest",
        "InvalidDigest",
        "ChecksumMismatch",
    ],
)
def test_simulated_upload_handles_checksum_rejection(
    adapter,
    mock_client,
    prepared_measurement,
    code,
):
    mock_client.put_object.side_effect = make_client_error(code, 400)

    with pytest.raises(
        StorageIntegrityError,
        match="Storage rejected the upload checksum",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# SERVER FAILURE AND UNCERTAIN OUTCOME TESTS
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        500,
        501,
        502,
        503,
        504,
        599,
    ],
)
def test_simulated_upload_handles_server_failures(
    adapter,
    mock_client,
    prepared_measurement,
    status,
):
    mock_client.put_object.side_effect = make_client_error("ServerError", status)

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Upload outcome could not be confirmed",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    mock_client.get_object.assert_not_called()

    assert_no_destructive_requests(mock_client)


# ============================================================
# OTHER PROVIDER REJECTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        400,
        404,
        405,
        413,
        415,
        422,
        429,
        499,
    ],
)
def test_simulated_upload_handles_other_client_errors(
    adapter,
    mock_client,
    prepared_measurement,
    status,
):
    mock_client.put_object.side_effect = make_client_error("RequestRejected", status)

    with pytest.raises(
        SupabaseStorageError,
        match="Storage rejected the upload request",
    ) as error:
        adapter.simulate_upload(prepared_measurement)

    assert type(error.value) is SupabaseStorageError

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# AMBIGUOUS PROVIDER ERROR STATUS TESTS
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        None,
        True,
        False,
        "500",
        200,
        302,
        408,
        600,
    ],
)
def test_simulated_upload_handles_ambiguous_error_status(
    adapter,
    mock_client,
    prepared_measurement,
    status,
):
    mock_client.put_object.side_effect = make_client_error("UnknownError", status)

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Upload outcome could not be confirmed",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# NETWORK AND UNEXPECTED FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "network_error",
    [
        EndpointConnectionError(endpoint_url=TEST_ENDPOINT),
        ReadTimeoutError(endpoint_url=TEST_ENDPOINT),
        TimeoutError("Synthetic timeout"),
        ConnectionError("Synthetic connection failure"),
        OSError("Synthetic communication failure"),
    ],
)
def test_simulated_upload_handles_network_failures(
    adapter,
    mock_client,
    prepared_measurement,
    network_error,
):
    mock_client.put_object.side_effect = network_error

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Storage communication failed",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "unexpected_error",
    [
        RuntimeError("Synthetic unexpected failure"),
        ValueError("Synthetic unexpected failure"),
        TypeError("Synthetic unexpected failure"),
    ],
)
def test_simulated_upload_handles_unexpected_failures(
    adapter,
    mock_client,
    prepared_measurement,
    unexpected_error,
):
    mock_client.put_object.side_effect = unexpected_error

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Unexpected storage operation failure",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# MALFORMED UPLOAD RESPONSE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        True,
        False,
        200,
        "success",
        b"success",
        [],
        object(),
    ],
)
def test_simulated_upload_rejects_invalid_response_type(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_response,
):
    mock_client.put_object.return_value = invalid_response

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Invalid upload response",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()


@pytest.mark.parametrize(
    "invalid_metadata",
    [
        None,
        True,
        200,
        "success",
        [],
    ],
)
def test_simulated_upload_rejects_invalid_response_metadata(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_metadata,
):
    mock_client.put_object.return_value = {
        "ResponseMetadata": invalid_metadata,
    }

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Upload response metadata is missing or invalid",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()


def test_simulated_upload_rejects_missing_response_metadata(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.put_object.return_value = {}

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Upload response metadata is missing or invalid",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()


@pytest.mark.parametrize(
    "invalid_status",
    [
        None,
        True,
        False,
        "200",
        200.0,
        201,
        204,
        302,
        400,
        409,
        412,
        500,
    ],
)
def test_simulated_upload_rejects_unconfirmed_success_status(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_status,
):
    mock_client.put_object.return_value = {
        "ResponseMetadata": {
            "HTTPStatusCode": invalid_status,
        },
    }

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Successful upload response was not confirmed",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


def test_simulated_upload_rejects_missing_status_code(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.put_object.return_value = {
        "ResponseMetadata": {},
    }

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Successful upload response was not confirmed",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()


# ============================================================
# MALFORMED PROVIDER ERROR RESPONSE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        [],
        "invalid-response",
        123,
    ],
)
def test_simulated_upload_handles_invalid_error_response(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_response,
):
    error = make_client_error(
        "UnknownError",
        500,
    )

    error.response = invalid_response

    mock_client.put_object.side_effect = error

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Unable to determine upload failure details",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()


@pytest.mark.parametrize(
    "field_name, invalid_value",
    [
        ("Error", None),
        ("Error", []),
        ("Error", "invalid"),
        ("ResponseMetadata", None),
        ("ResponseMetadata", []),
        ("ResponseMetadata", "invalid"),
    ],
)
def test_simulated_upload_handles_invalid_error_details(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_value,
):
    error = make_client_error(
        "UnknownError",
        500,
    )

    error.response[field_name] = invalid_value

    mock_client.put_object.side_effect = error

    with pytest.raises(
        UploadOutcomeUnknownError,
        match="Invalid storage error response",
    ):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()


# ============================================================
# UPLOAD ERROR SANITIZATION TESTS
# ============================================================


def test_simulated_upload_does_not_expose_provider_secrets(
    adapter,
    mock_client,
    prepared_measurement,
):
    error = make_client_error(
        "AccessDenied",
        403,
    )

    error.response["Error"]["Message"] = (
        f"Access key: {TEST_ACCESS_KEY}; " f"Secret key: {TEST_SECRET_KEY}"
    )

    mock_client.put_object.side_effect = error

    with pytest.raises(SupabaseStorageError) as captured:
        adapter.simulate_upload(prepared_measurement)

    message = str(captured.value)

    assert TEST_ACCESS_KEY not in message
    assert TEST_SECRET_KEY not in message

    assert captured.value.__suppress_context__ is True


def test_simulated_upload_does_not_expose_unexpected_secrets(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.put_object.side_effect = RuntimeError(
        f"Sensitive value: {TEST_SECRET_KEY}"
    )

    with pytest.raises(UploadOutcomeUnknownError) as captured:
        adapter.simulate_upload(prepared_measurement)

    assert TEST_SECRET_KEY not in str(captured.value)

    assert captured.value.__suppress_context__ is True


# ============================================================
# PRE-EXECUTION UPLOAD SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, invalid_value, expected_error",
    [
        ("bucket", "another-bucket", StorageSafetyError),
        ("key", "uploads/test.json", StorageSafetyError),
        ("body", b"", StorageSafetyError),
        ("size_bytes", 0, StorageIntegrityError),
        ("original_size_bytes", -1, StorageIntegrityError),
        ("sha256_hex", "0" * 64, StorageIntegrityError),
        ("original_sha256_hex", "0" * 64, StorageIntegrityError),
        ("compression", "none", StorageIntegrityError),
        ("content_type", "text/plain", StorageIntegrityError),
    ],
)
def test_simulated_upload_rejects_tampered_payload(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_value,
    expected_error,
):
    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_value,
        },
    )

    with pytest.raises(expected_error):
        adapter.simulate_upload(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "flag_name",
    SAFETY_FLAGS,
)
def test_simulated_upload_rejects_unsafe_configuration(
    adapter,
    config,
    mock_client,
    prepared_measurement,
    flag_name,
):
    object.__setattr__(
        config,
        flag_name,
        True,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        adapter.simulate_upload(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# NO AUTOMATIC RETRY OR FALLBACK TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status, expected_error",
    [
        (
            "PreconditionFailed",
            412,
            DuplicateObjectError,
        ),
        (
            "ConditionalRequestConflict",
            409,
            ConcurrentWriteError,
        ),
        (
            "AccessDenied",
            403,
            SupabaseStorageError,
        ),
        (
            "BadDigest",
            400,
            StorageIntegrityError,
        ),
        (
            "InternalError",
            500,
            UploadOutcomeUnknownError,
        ),
        (
            "RequestTimeout",
            408,
            UploadOutcomeUnknownError,
        ),
    ],
)
def test_simulated_upload_never_retries_failed_requests(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
    expected_error,
):
    mock_client.put_object.side_effect = [
        make_client_error(code, status),
        {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        },
    ]

    with pytest.raises(expected_error):
        adapter.simulate_upload(prepared_measurement)

    mock_client.put_object.assert_called_once()

    assert len(mock_client.mock_calls) == 1

    arguments = mock_client.put_object.call_args.kwargs

    assert arguments["IfNoneMatch"] == "*"

    assert_no_destructive_requests(mock_client)


# ============================================================
# SUCCESSFUL DOWNLOAD BODY READING TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_read_download_body_returns_exact_bytes(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    body = adapter._read_download_body(
        response,
        prepared,
    )

    assert isinstance(body, bytes)
    assert body == prepared.body
    assert len(body) == prepared.size_bytes
    assert stream.closed


# ============================================================
# BOUNDED STREAM READING TESTS
# ============================================================


def test_download_reads_in_bounded_chunks(
    adapter,
    manifest_key,
):
    original = b'{"data":"' + b"x" * 200_000 + b'"}'

    prepared = adapter.prepare_json_bytes(
        key=manifest_key,
        data=original,
    )

    response, old_stream = make_download_response(prepared)

    old_stream.close()

    stream = TrackingStream(prepared.body)

    response["Body"] = stream

    downloaded = adapter._read_download_body(
        response,
        prepared,
    )

    assert downloaded == original

    assert len(stream.read_sizes) > 1

    assert all(0 < size <= 65_536 for size in stream.read_sizes)

    assert stream.read_sizes == [
        65_536,
        65_536,
        65_536,
        3_404,
        1,
    ]

    assert len(downloaded) == prepared.size_bytes

    assert stream.read_sizes[-1] == 1

    assert stream.closed
    assert stream.close_calls == 1


@pytest.mark.parametrize(
    "target_size",
    [
        65_535,
        65_536,
        65_537,
        131_072,
        131_073,
    ],
)
def test_download_handles_chunk_boundaries(
    adapter,
    manifest_key,
    target_size,
):
    original = b'"' + b"x" * (target_size - 2) + b'"'

    prepared = adapter.prepare_json_bytes(
        key=manifest_key,
        data=original,
    )

    assert prepared.size_bytes == target_size

    response, old_stream = make_download_response(prepared)

    old_stream.close()

    stream = TrackingStream(prepared.body)

    response["Body"] = stream

    downloaded = adapter._read_download_body(
        response,
        prepared,
    )

    assert downloaded == original

    assert all(0 < size <= 65_536 for size in stream.read_sizes)

    assert stream.closed
    assert stream.close_calls == 1


def test_download_handles_short_partial_reads(
    adapter,
    prepared_manifest,
):
    class PartialReadStream(TrackingStream):

        def read(self, size=-1):

            return super().read(min(size, 7))

    response, old_stream = make_download_response(prepared_manifest)

    old_stream.close()

    stream = PartialReadStream(prepared_manifest.body)

    response["Body"] = stream

    downloaded = adapter._read_download_body(
        response,
        prepared_manifest,
    )

    assert downloaded == prepared_manifest.body
    assert len(stream.read_sizes) > 1
    assert stream.closed
    assert stream.close_calls == 1


def test_download_checks_for_unexpected_trailing_bytes(
    adapter,
    prepared_manifest,
):
    response, old_stream = make_download_response(prepared_manifest)

    old_stream.close()

    stream = TrackingStream(prepared_manifest.body)

    response["Body"] = stream

    adapter._read_download_body(
        response,
        prepared_manifest,
    )

    assert stream.read_sizes[-1] == 1

    assert stream.closed


# ============================================================
# INVALID DOWNLOAD RESPONSE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        True,
        False,
        200,
        "invalid-response",
        b"invalid-response",
        [],
        object(),
    ],
)
def test_download_body_rejects_invalid_response(
    adapter,
    prepared_measurement,
    invalid_response,
):
    with pytest.raises(
        DownloadVerificationError,
        match="Invalid download response",
    ):
        adapter._read_download_body(
            invalid_response,
            prepared_measurement,
        )


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"Body": None},
    ],
)
def test_download_body_requires_response_stream(
    adapter,
    prepared_measurement,
    response,
):
    with pytest.raises(
        DownloadVerificationError,
        match="Download response body is missing",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )


@pytest.mark.parametrize(
    "invalid_stream",
    [
        True,
        123,
        "invalid-stream",
        b"invalid-stream",
        [],
        {},
        object(),
    ],
)
def test_download_body_requires_closable_stream(
    adapter,
    prepared_measurement,
    invalid_stream,
):
    with pytest.raises(
        DownloadVerificationError,
        match="Invalid download response stream",
    ):
        adapter._read_download_body(
            {"Body": invalid_stream},
            prepared_measurement,
        )


def test_download_body_requires_readable_stream(
    adapter,
    prepared_measurement,
):
    stream = Mock()

    stream.read = None

    response = {
        "Body": stream,
    }

    with pytest.raises(
        DownloadVerificationError,
        match="Download stream is not readable",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    stream.close.assert_called_once()


# ============================================================
# DOWNLOAD RESPONSE METADATA VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_metadata",
    [
        None,
        True,
        200,
        "invalid-metadata",
        [],
    ],
)
def test_download_rejects_invalid_response_metadata(
    adapter,
    prepared_measurement,
    invalid_metadata,
):
    response, stream = make_download_response(prepared_measurement)

    response["ResponseMetadata"] = invalid_metadata

    with pytest.raises(
        DownloadVerificationError,
        match="Invalid download response metadata",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


def test_download_rejects_missing_response_metadata(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    del response["ResponseMetadata"]

    with pytest.raises(
        DownloadVerificationError,
        match="Invalid download response metadata",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


# ============================================================
# DOWNLOAD HTTP STATUS VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_status",
    [
        None,
        True,
        False,
        "200",
        200.0,
        201,
        204,
        206,
        302,
        400,
        403,
        404,
        500,
    ],
)
def test_download_requires_http_200(
    adapter,
    prepared_measurement,
    invalid_status,
):
    response, stream = make_download_response(prepared_measurement)

    response["ResponseMetadata"]["HTTPStatusCode"] = invalid_status

    with pytest.raises(
        DownloadVerificationError,
        match="Successful download response was not confirmed",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


# ============================================================
# DOWNLOAD CONTENT LENGTH VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_length",
    [
        None,
        True,
        False,
        0,
        -1,
        1.5,
        "100",
        [],
        {},
    ],
)
def test_download_rejects_invalid_content_length(
    adapter,
    prepared_measurement,
    invalid_length,
):
    response, stream = make_download_response(prepared_measurement)

    response["ContentLength"] = invalid_length

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid download content length",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


def test_download_rejects_missing_content_length(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    del response["ContentLength"]

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid download content length",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


@pytest.mark.parametrize(
    "difference",
    [
        -1,
        1,
        100,
    ],
)
def test_download_rejects_content_length_mismatch(
    adapter,
    prepared_measurement,
    difference,
):
    response, stream = make_download_response(prepared_measurement)

    response["ContentLength"] = prepared_measurement.size_bytes + difference

    with pytest.raises(
        StorageIntegrityError,
        match="Download content length mismatch",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


def test_download_rejects_oversized_content_length(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    response["ContentLength"] = MAX_OBJECT_SIZE_BYTES + 1

    with pytest.raises(
        StorageSafetyError,
        match="Download exceeds the storage object limit",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


# ============================================================
# DOWNLOAD CONTENT TYPE VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_content_type",
    [
        None,
        True,
        "",
        "application/json",
        "application/octet-stream",
        "text/plain",
        "application/x-gzip",
    ],
)
def test_download_rejects_content_type_mismatch(
    adapter,
    prepared_measurement,
    invalid_content_type,
):
    response, stream = make_download_response(prepared_measurement)

    response["ContentType"] = invalid_content_type

    with pytest.raises(
        StorageIntegrityError,
        match="Download content type mismatch",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


# ============================================================
# TRUNCATED DOWNLOAD BODY TESTS
# ============================================================


@pytest.mark.parametrize(
    "missing_bytes",
    [
        1,
        5,
        10,
    ],
)
def test_download_detects_truncated_body(
    adapter,
    prepared_measurement,
    missing_bytes,
):
    truncated = prepared_measurement.body[:-missing_bytes]

    response, stream = make_download_response(
        prepared_measurement,
        body=truncated,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded body size mismatch",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


def test_download_detects_empty_body(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(
        prepared_measurement,
        body=b"",
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded body size mismatch",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


# ============================================================
# OVERSIZED DOWNLOAD BODY TESTS
# ============================================================


@pytest.mark.parametrize(
    "extra_bytes",
    [
        b"x",
        b"extra-data",
        b"x" * 100_000,
    ],
)
def test_download_detects_unexpected_extra_bytes(
    adapter,
    prepared_measurement,
    extra_bytes,
):
    oversized = prepared_measurement.body + extra_bytes

    response, stream = make_download_response(
        prepared_measurement,
        body=oversized,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded body exceeds the expected size",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.closed


# ============================================================
# INVALID STREAM READ RESULT TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_chunk",
    [
        None,
        True,
        123,
        "not-bytes",
        bytearray(b"abc"),
        memoryview(b"abc"),
        [],
        {},
    ],
)
def test_download_rejects_non_bytes_stream_results(
    adapter,
    prepared_measurement,
    invalid_chunk,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = Mock()

    stream.read.return_value = invalid_chunk

    response["Body"] = stream

    with pytest.raises(
        DownloadVerificationError,
        match="Download stream returned invalid data",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    stream.read.assert_called_once()
    stream.close.assert_called_once()


def test_download_rejects_stream_overread(
    adapter,
    prepared_measurement,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = Mock()

    stream.read.side_effect = lambda size: b"x" * (size + 1)

    response["Body"] = stream

    with pytest.raises(
        StorageIntegrityError,
        match="Download stream exceeded the requested size",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    stream.close.assert_called_once()


# ============================================================
# STREAM READ FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "read_error",
    [
        OSError("Synthetic read failure"),
        TimeoutError("Synthetic read timeout"),
        ConnectionError("Synthetic connection failure"),
        RuntimeError("Synthetic unexpected failure"),
        ValueError("Synthetic invalid stream"),
    ],
)
def test_download_handles_stream_read_failures(
    adapter,
    prepared_measurement,
    read_error,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = Mock()

    stream.read.side_effect = read_error

    response["Body"] = stream

    with pytest.raises(
        DownloadVerificationError,
        match="Unable to read the download stream",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    stream.read.assert_called_once()
    stream.close.assert_called_once()


def test_download_handles_failure_after_partial_read(
    adapter,
    prepared_measurement,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = Mock()

    stream.read.side_effect = [
        prepared_measurement.body[:5],
        OSError("Synthetic interrupted download"),
    ]

    response["Body"] = stream

    with pytest.raises(
        DownloadVerificationError,
        match="Unable to read the download stream",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.read.call_count == 2

    stream.close.assert_called_once()


# ============================================================
# STREAM CLEANUP FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "close_error",
    [
        OSError("Synthetic close failure"),
        RuntimeError("Synthetic cleanup failure"),
        ValueError("Synthetic invalid stream state"),
    ],
)
def test_download_handles_stream_close_failure(
    adapter,
    prepared_measurement,
    close_error,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = Mock()

    stream.read.side_effect = [
        prepared_measurement.body,
        b"",
    ]

    stream.close.side_effect = close_error

    response["Body"] = stream

    with pytest.raises(
        DownloadVerificationError,
        match="Unable to close the download stream",
    ):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    stream.close.assert_called_once()


# ============================================================
# EARLY VALIDATION FAILURE CLEANUP TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, invalid_value, expected_error",
    [
        (
            "ResponseMetadata",
            None,
            DownloadVerificationError,
        ),
        (
            "ContentLength",
            0,
            StorageIntegrityError,
        ),
        (
            "ContentLength",
            MAX_OBJECT_SIZE_BYTES + 1,
            StorageSafetyError,
        ),
        (
            "ContentType",
            "text/plain",
            StorageIntegrityError,
        ),
    ],
)
def test_download_closes_stream_without_reading_invalid_response(
    adapter,
    prepared_measurement,
    field_name,
    invalid_value,
    expected_error,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = TrackingStream(prepared_measurement.body)

    response["Body"] = stream

    response[field_name] = invalid_value

    with pytest.raises(expected_error):
        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert stream.read_sizes == []
    assert stream.closed
    assert stream.close_calls == 1


def test_download_closes_stream_for_tampered_prepared_upload(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    tampered = replace(
        prepared_measurement,
        sha256_hex="0" * 64,
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Prepared upload SHA-256 mismatch",
    ):
        adapter._read_download_body(
            response,
            tampered,
        )

    assert stream.closed


# ============================================================
# DOWNLOAD STREAM CLOUD SAFETY TEST
# ============================================================


def test_download_body_reading_makes_no_cloud_requests(
    adapter,
    mock_client,
    prepared_measurement,
    block_real_boto3_client,
):
    response, stream = make_download_response(prepared_measurement)

    downloaded = adapter._read_download_body(
        response,
        prepared_measurement,
    )

    assert downloaded == prepared_measurement.body
    assert stream.closed

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


# ============================================================
# SUCCESSFUL DOWNLOAD INTEGRITY VERIFICATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
@pytest.mark.parametrize(
    "include_checksum",
    [True, False],
)
def test_download_integrity_verification_succeeds(
    adapter,
    request,
    prepared_fixture,
    include_checksum,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(
        prepared,
        include_checksum=include_checksum,
    )

    body = adapter._read_download_body(
        response,
        prepared,
    )

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared,
        response=response,
        body=body,
    )

    assert result == {
        "bucket": prepared.bucket,
        "key": prepared.key,
        "stored_size_bytes": prepared.size_bytes,
        "original_size_bytes": (prepared.original_size_bytes),
        "stored_sha256": prepared.sha256_hex,
        "original_sha256": (prepared.original_sha256_hex),
        "compression": prepared.compression,
        "stored_size_verified": True,
        "stored_checksum_verified": True,
        "metadata_verified": True,
        "original_size_verified": True,
        "original_checksum_verified": True,
        "provider_checksum_available": (include_checksum),
        "provider_checksum_verified": (include_checksum),
        "integrity_verified": True,
    }

    assert stream.closed


# ============================================================
# DOWNLOADED BODY TYPE VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_body",
    [
        None,
        True,
        False,
        123,
        "not-bytes",
        bytearray(b"abc"),
        memoryview(b"abc"),
        [],
        {},
    ],
)
def test_download_verification_requires_bytes(
    adapter,
    prepared_measurement,
    invalid_body,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded body must be bytes",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=invalid_body,
        )


# ============================================================
# DOWNLOADED BODY SIZE VERIFICATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "body_modifier",
    [
        lambda body: b"",
        lambda body: body[:-1],
        lambda body: body[:-5],
        lambda body: body + b"x",
        lambda body: body + b"extra-data",
    ],
)
def test_download_verification_detects_size_mismatch(
    adapter,
    prepared_measurement,
    body_modifier,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    modified = body_modifier(prepared_measurement.body)

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded object size mismatch",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=modified,
        )


# ============================================================
# SAME-SIZE DOWNLOAD CORRUPTION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
@pytest.mark.parametrize(
    "position",
    [
        "first",
        "middle",
        "last",
    ],
)
def test_download_verification_detects_byte_corruption(
    adapter,
    request,
    prepared_fixture,
    position,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    stream.close()

    corrupted = bytearray(prepared.body)

    positions = {
        "first": 0,
        "middle": len(corrupted) // 2,
        "last": len(corrupted) - 1,
    }

    corrupted[positions[position]] ^= 1

    corrupted = bytes(corrupted)

    assert len(corrupted) == prepared.size_bytes

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded object SHA-256 mismatch",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared,
            response=response,
            body=corrupted,
        )


def test_provider_checksum_cannot_hide_corrupted_body(
    adapter,
    prepared_measurement,
):
    corrupted = bytearray(prepared_measurement.body)

    corrupted[-1] ^= 1

    corrupted = bytes(corrupted)

    response, stream = make_download_response(
        prepared_measurement,
        body=corrupted,
    )

    stream.close()

    # Simulate a provider returning a checksum
    # that matches the corrupted downloaded body.

    response["ChecksumSHA256"] = calculate_base64_sha256(corrupted)

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded object SHA-256 mismatch",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=corrupted,
        )


# ============================================================
# INVALID DOWNLOAD VERIFICATION RESPONSE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        True,
        123,
        "invalid-response",
        [],
        object(),
    ],
)
def test_download_verification_requires_dictionary_response(
    adapter,
    prepared_measurement,
    invalid_response,
):
    with pytest.raises(
        DownloadVerificationError,
        match="Invalid download response",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=invalid_response,
            body=prepared_measurement.body,
        )


# ============================================================
# CUSTOM OBJECT METADATA VALIDATION TESTS
# ============================================================

EXPECTED_OBJECT_METADATA_FIELDS = [
    "sha256",
    "original-sha256",
    "original-size-bytes",
    "stored-size-bytes",
    "compression",
]


@pytest.mark.parametrize(
    "invalid_metadata",
    [
        None,
        True,
        123,
        "invalid-metadata",
        [],
    ],
)
def test_download_verification_requires_valid_metadata(
    adapter,
    prepared_measurement,
    invalid_metadata,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["Metadata"] = invalid_metadata

    with pytest.raises(
        StorageIntegrityError,
        match="Object metadata is missing or invalid",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


def test_download_verification_rejects_missing_metadata(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    del response["Metadata"]

    with pytest.raises(
        StorageIntegrityError,
        match="Object metadata is missing or invalid",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


@pytest.mark.parametrize(
    "field_name",
    EXPECTED_OBJECT_METADATA_FIELDS,
)
def test_download_verification_requires_all_metadata_fields(
    adapter,
    prepared_measurement,
    field_name,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    del response["Metadata"][field_name]

    with pytest.raises(
        StorageIntegrityError,
        match=f"Missing or invalid object metadata: {field_name}",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


@pytest.mark.parametrize(
    "field_name",
    EXPECTED_OBJECT_METADATA_FIELDS,
)
@pytest.mark.parametrize(
    "invalid_value",
    [
        None,
        True,
        123,
        [],
        {},
        b"invalid",
    ],
)
def test_download_verification_requires_string_metadata(
    adapter,
    prepared_measurement,
    field_name,
    invalid_value,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["Metadata"][field_name] = invalid_value

    with pytest.raises(
        StorageIntegrityError,
        match=f"Missing or invalid object metadata: {field_name}",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


@pytest.mark.parametrize(
    "field_name, invalid_value",
    [
        ("sha256", "0" * 64),
        ("original-sha256", "0" * 64),
        ("original-size-bytes", "0"),
        ("stored-size-bytes", "0"),
        ("compression", "none"),
    ],
)
def test_download_verification_detects_metadata_mismatch(
    adapter,
    prepared_measurement,
    field_name,
    invalid_value,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["Metadata"][field_name] = invalid_value

    with pytest.raises(
        StorageIntegrityError,
        match=f"Object metadata mismatch: {field_name}",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


@pytest.mark.parametrize(
    "field_name",
    EXPECTED_OBJECT_METADATA_FIELDS,
)
def test_download_verification_rejects_empty_metadata_values(
    adapter,
    prepared_measurement,
    field_name,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["Metadata"][field_name] = ""

    with pytest.raises(
        StorageIntegrityError,
        match=f"Object metadata mismatch: {field_name}",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


def test_download_verification_accepts_additional_metadata(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["Metadata"]["additional-field"] = "synthetic-value"

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert result["metadata_verified"] is True
    assert result["integrity_verified"] is True


# ============================================================
# OPTIONAL PROVIDER CHECKSUM TESTS
# ============================================================


def test_download_verifies_available_provider_checksum(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(
        prepared_measurement,
        include_checksum=True,
    )

    stream.close()

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert result["provider_checksum_available"] is True
    assert result["provider_checksum_verified"] is True


def test_download_accepts_missing_provider_checksum(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(
        prepared_measurement,
        include_checksum=False,
    )

    stream.close()

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert result["provider_checksum_available"] is False
    assert result["provider_checksum_verified"] is False

    assert result["stored_checksum_verified"] is True
    assert result["original_checksum_verified"] is True
    assert result["integrity_verified"] is True


def test_download_treats_null_provider_checksum_as_unavailable(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["ChecksumSHA256"] = None

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert result["provider_checksum_available"] is False
    assert result["provider_checksum_verified"] is False
    assert result["integrity_verified"] is True


# ============================================================
# INVALID PROVIDER CHECKSUM TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_checksum",
    [
        True,
        False,
        123,
        [],
        {},
        b"invalid-checksum",
        "µg/m³",
        "परीक्षण",
    ],
)
def test_download_rejects_invalid_provider_checksum_type(
    adapter,
    prepared_measurement,
    invalid_checksum,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["ChecksumSHA256"] = invalid_checksum

    with pytest.raises(
        StorageIntegrityError,
        match="Invalid provider SHA-256 checksum",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


@pytest.mark.parametrize(
    "invalid_checksum",
    [
        "",
        "invalid-checksum",
        "0" * 64,
        "A" * 44,
        " ",
        calculate_base64_sha256(b"different-data"),
    ],
)
def test_download_rejects_provider_checksum_mismatch(
    adapter,
    prepared_measurement,
    invalid_checksum,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["ChecksumSHA256"] = invalid_checksum

    with pytest.raises(
        StorageIntegrityError,
        match="Provider SHA-256 checksum mismatch",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


def test_download_rejects_provider_checksum_with_whitespace(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    response["ChecksumSHA256"] += "\n"

    with pytest.raises(
        StorageIntegrityError,
        match="Provider SHA-256 checksum mismatch",
    ):
        adapter._verify_downloaded_object(
            prepared_upload=prepared_measurement,
            response=response,
            body=prepared_measurement.body,
        )


# ============================================================
# ORIGINAL PAYLOAD VERIFICATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_download_verifies_original_payload_checksum(
    adapter,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    stream.close()

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared,
        response=response,
        body=prepared.body,
    )

    if prepared.compression == "gzip":

        original = decompress_json_bytes(prepared.body)

    else:

        original = prepared.body

    assert result["original_sha256"] == (hashlib.sha256(original).hexdigest())

    assert result["original_size_bytes"] == len(original)

    assert result["original_checksum_verified"] is True
    assert result["original_size_verified"] is True


@pytest.mark.parametrize(
    "field_name, invalid_value, expected_message",
    [
        (
            "original_sha256_hex",
            "0" * 64,
            "Original payload SHA-256 mismatch",
        ),
        (
            "original_size_bytes",
            1,
            "Original payload size mismatch",
        ),
    ],
)
def test_download_verification_rejects_tampered_original_metadata(
    adapter,
    prepared_measurement,
    field_name,
    invalid_value,
    expected_message,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_value,
        },
    )

    with pytest.raises(
        StorageIntegrityError,
        match=expected_message,
    ):
        adapter._verify_downloaded_object(
            prepared_upload=tampered,
            response=response,
            body=prepared_measurement.body,
        )


# ============================================================
# VERIFICATION SUMMARY SAFETY TESTS
# ============================================================


def test_download_verification_summary_is_json_serializable(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert json.loads(json.dumps(result)) == result


def test_download_verification_summary_excludes_sensitive_data(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    serialized = json.dumps(result)

    assert "body" not in result
    assert "Body" not in result

    assert TEST_ACCESS_KEY not in serialized
    assert TEST_SECRET_KEY not in serialized


def test_download_verification_is_deterministic(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    first = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    second = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert first == second
    assert first is not second


def test_download_verification_preserves_prepared_upload(
    adapter,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    snapshot = replace(prepared_measurement)

    adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert prepared_measurement == snapshot


def test_download_verification_makes_no_cloud_requests(
    adapter,
    mock_client,
    prepared_measurement,
    block_real_boto3_client,
):
    response, stream = make_download_response(prepared_measurement)

    stream.close()

    result = adapter._verify_downloaded_object(
        prepared_upload=prepared_measurement,
        response=response,
        body=prepared_measurement.body,
    )

    assert result["integrity_verified"] is True

    assert_no_storage_requests(mock_client)

    block_real_boto3_client.assert_not_called()


# ============================================================
# SUCCESSFUL MOCKED DOWNLOAD TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
@pytest.mark.parametrize(
    "include_checksum",
    [True, False],
)
def test_simulated_download_succeeds(
    adapter,
    mock_client,
    request,
    prepared_fixture,
    include_checksum,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(
        prepared,
        include_checksum=include_checksum,
    )

    mock_client.get_object.return_value = response

    result = adapter.simulate_download(prepared)

    assert result["provider"] == "supabase"
    assert result["status"] == "simulated_download"
    assert result["http_status_code"] == 200

    assert result["integrity_verified"] is True
    assert result["simulated_integrity_verified"] is True
    assert result["remote_integrity_verified"] is False

    assert result["provider_checksum_available"] is include_checksum

    assert result["provider_checksum_verified"] is include_checksum

    assert stream.closed

    mock_client.get_object.assert_called_once()


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_simulated_download_returns_exact_summary(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    mock_client.get_object.return_value = response

    result = adapter.simulate_download(prepared)

    assert result == {
        "bucket": prepared.bucket,
        "key": prepared.key,
        "stored_size_bytes": prepared.size_bytes,
        "original_size_bytes": (prepared.original_size_bytes),
        "stored_sha256": prepared.sha256_hex,
        "original_sha256": (prepared.original_sha256_hex),
        "compression": prepared.compression,
        "stored_size_verified": True,
        "stored_checksum_verified": True,
        "metadata_verified": True,
        "original_size_verified": True,
        "original_checksum_verified": True,
        "provider_checksum_available": True,
        "provider_checksum_verified": True,
        "integrity_verified": True,
        "provider": "supabase",
        "status": "simulated_download",
        "http_status_code": 200,
        "simulated_integrity_verified": True,
        "remote_integrity_verified": False,
        "simulated_bytes_downloaded": (prepared.size_bytes),
        "bytes_downloaded": 0,
        "mocked_s3_requests": 1,
        "cloud_requests": 0,
        "cloud_execution_enabled": False,
    }

    assert stream.closed


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_simulated_download_sends_exact_request(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    mock_client.get_object.return_value = response

    adapter.simulate_download(prepared)

    mock_client.get_object.assert_called_once_with(
        Bucket=prepared.bucket,
        Key=prepared.key,
    )

    assert stream.closed


# ============================================================
# DOWNLOAD EXECUTION SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, expected",
    [
        ("integrity_verified", True),
        ("simulated_integrity_verified", True),
        ("remote_integrity_verified", False),
        ("bytes_downloaded", 0),
        ("mocked_s3_requests", 1),
        ("cloud_requests", 0),
        ("cloud_execution_enabled", False),
    ],
)
def test_simulated_download_reports_correct_safety_status(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    expected,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    result = adapter.simulate_download(prepared_measurement)

    assert type(result[field_name]) is type(expected)
    assert result[field_name] == expected

    assert stream.closed


def test_simulated_download_performs_only_one_get(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()

    assert len(mock_client.mock_calls) == 1
    assert stream.closed


def test_simulated_download_performs_no_write_operations(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_download(prepared_measurement)

    mock_client.put_object.assert_not_called()
    mock_client.copy_object.assert_not_called()
    mock_client.head_object.assert_not_called()
    mock_client.list_objects_v2.assert_not_called()

    assert_no_destructive_requests(mock_client)

    assert stream.closed


def test_simulated_download_creates_no_real_client(
    adapter,
    mock_client,
    prepared_measurement,
    block_real_boto3_client,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_download(prepared_measurement)

    block_real_boto3_client.assert_not_called()

    assert stream.closed


# ============================================================
# DOWNLOAD AUTHENTICATION ERROR TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status",
    [
        ("AccessDenied", 403),
        ("InvalidAccessKeyId", 403),
        ("SignatureDoesNotMatch", 403),
        ("ExpiredToken", 403),
        ("UnknownError", 401),
        ("UnknownError", 403),
        ("AccessDenied", 400),
        ("InvalidAccessKeyId", 400),
        ("SignatureDoesNotMatch", 400),
        ("ExpiredToken", 400),
    ],
)
def test_simulated_download_handles_authorization_errors(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
):
    mock_client.get_object.side_effect = make_client_error(
        code,
        status,
        operation="GetObject",
    )

    with pytest.raises(
        DownloadVerificationError,
        match="Storage download authorization failed",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# MISSING BUCKET AND OBJECT TESTS
# ============================================================


def test_simulated_download_handles_missing_bucket(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.get_object.side_effect = make_client_error(
        "NoSuchBucket",
        404,
        operation="GetObject",
    )

    with pytest.raises(
        DownloadVerificationError,
        match="Destination storage bucket is unavailable",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


@pytest.mark.parametrize(
    "code, status",
    [
        ("NoSuchKey", 404),
        ("NotFound", 404),
        ("404", 404),
        ("UnknownError", 404),
        ("NoSuchKey", 400),
        ("NotFound", 400),
        ("404", 400),
    ],
)
def test_simulated_download_handles_missing_object(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
):
    mock_client.get_object.side_effect = make_client_error(
        code,
        status,
        operation="GetObject",
    )

    with pytest.raises(
        DownloadVerificationError,
        match="Expected storage object was not found",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()

    mock_client.put_object.assert_not_called()

    assert_no_destructive_requests(mock_client)


# ============================================================
# PROVIDER CHECKSUM FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "code",
    [
        "BadDigest",
        "InvalidDigest",
        "ChecksumMismatch",
    ],
)
def test_simulated_download_handles_provider_checksum_failure(
    adapter,
    mock_client,
    prepared_measurement,
    code,
):
    mock_client.get_object.side_effect = make_client_error(
        code,
        400,
        operation="GetObject",
    )

    with pytest.raises(
        StorageIntegrityError,
        match="Storage reported a checksum failure",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# DOWNLOAD SERVER FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        500,
        501,
        502,
        503,
        504,
        599,
    ],
)
def test_simulated_download_handles_server_failures(
    adapter,
    mock_client,
    prepared_measurement,
    status,
):
    mock_client.get_object.side_effect = make_client_error(
        "ServerError",
        status,
        operation="GetObject",
    )

    with pytest.raises(
        DownloadVerificationError,
        match="Storage server failed during download",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


# ============================================================
# DOWNLOAD REQUEST TIMEOUT TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status",
    [
        ("RequestTimeout", 408),
        ("UnknownError", 408),
        ("RequestTimeout", 400),
    ],
)
def test_simulated_download_handles_request_timeout(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
):
    mock_client.get_object.side_effect = make_client_error(
        code,
        status,
        operation="GetObject",
    )

    with pytest.raises(
        DownloadVerificationError,
        match="Storage download request timed out",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


# ============================================================
# OTHER DOWNLOAD PROVIDER ERROR TESTS
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        None,
        True,
        False,
        "500",
        200,
        302,
        400,
        405,
        409,
        412,
        429,
        499,
        600,
    ],
)
def test_simulated_download_handles_other_provider_errors(
    adapter,
    mock_client,
    prepared_measurement,
    status,
):
    mock_client.get_object.side_effect = make_client_error(
        "UnknownError",
        status,
        operation="GetObject",
    )

    with pytest.raises(
        DownloadVerificationError,
        match="Storage download request failed",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


# ============================================================
# DOWNLOAD NETWORK FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "network_error",
    [
        EndpointConnectionError(endpoint_url=TEST_ENDPOINT),
        ReadTimeoutError(endpoint_url=TEST_ENDPOINT),
        TimeoutError("Synthetic timeout"),
        ConnectionError("Synthetic connection failure"),
        OSError("Synthetic communication failure"),
    ],
)
def test_simulated_download_handles_network_failures(
    adapter,
    mock_client,
    prepared_measurement,
    network_error,
):
    mock_client.get_object.side_effect = network_error

    with pytest.raises(
        DownloadVerificationError,
        match="Storage communication failed during download",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "unexpected_error",
    [
        RuntimeError("Synthetic unexpected failure"),
        ValueError("Synthetic unexpected failure"),
        TypeError("Synthetic unexpected failure"),
    ],
)
def test_simulated_download_handles_unexpected_failures(
    adapter,
    mock_client,
    prepared_measurement,
    unexpected_error,
):
    mock_client.get_object.side_effect = unexpected_error

    with pytest.raises(
        DownloadVerificationError,
        match="Unexpected storage download failure",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


# ============================================================
# MALFORMED PROVIDER ERROR RESPONSE TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        [],
        "invalid-response",
        123,
    ],
)
def test_simulated_download_handles_invalid_error_response(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_response,
):
    error = make_client_error(
        "UnknownError",
        500,
        operation="GetObject",
    )

    error.response = invalid_response

    mock_client.get_object.side_effect = error

    with pytest.raises(
        DownloadVerificationError,
        match="Invalid storage error response",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


@pytest.mark.parametrize(
    "field_name, invalid_value",
    [
        ("Error", None),
        ("Error", []),
        ("Error", "invalid"),
        ("ResponseMetadata", None),
        ("ResponseMetadata", []),
        ("ResponseMetadata", "invalid"),
    ],
)
def test_simulated_download_handles_invalid_error_details(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_value,
):
    error = make_client_error(
        "UnknownError",
        500,
        operation="GetObject",
    )

    error.response[field_name] = invalid_value

    mock_client.get_object.side_effect = error

    with pytest.raises(
        DownloadVerificationError,
        match="Invalid storage error details",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


# ============================================================
# DOWNLOAD INTEGRITY FAILURE PROPAGATION TESTS
# ============================================================


def test_simulated_download_rejects_corrupted_body(
    adapter,
    mock_client,
    prepared_measurement,
):
    corrupted = bytearray(prepared_measurement.body)

    corrupted[-1] ^= 1

    response, stream = make_download_response(
        prepared_measurement,
        body=bytes(corrupted),
    )

    mock_client.get_object.return_value = response

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded object SHA-256 mismatch",
    ):
        adapter.simulate_download(prepared_measurement)

    assert stream.closed

    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


def test_simulated_download_rejects_truncated_body(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(
        prepared_measurement,
        body=prepared_measurement.body[:-1],
    )

    # Preserve the expected response header so the
    # actual body-reading stage detects truncation.

    response["ContentLength"] = prepared_measurement.size_bytes

    mock_client.get_object.return_value = response

    with pytest.raises(
        StorageIntegrityError,
        match="Downloaded body size mismatch",
    ):
        adapter.simulate_download(prepared_measurement)

    assert stream.closed

    mock_client.get_object.assert_called_once()


def test_simulated_download_rejects_metadata_mismatch(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    response["Metadata"]["sha256"] = "0" * 64

    mock_client.get_object.return_value = response

    with pytest.raises(
        StorageIntegrityError,
        match="Object metadata mismatch: sha256",
    ):
        adapter.simulate_download(prepared_measurement)

    assert stream.closed

    mock_client.get_object.assert_called_once()


def test_simulated_download_rejects_provider_checksum_mismatch(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    response["ChecksumSHA256"] = calculate_base64_sha256(b"different-data")

    mock_client.get_object.return_value = response

    with pytest.raises(
        StorageIntegrityError,
        match="Provider SHA-256 checksum mismatch",
    ):
        adapter.simulate_download(prepared_measurement)

    assert stream.closed

    mock_client.get_object.assert_called_once()


def test_simulated_download_rejects_invalid_response(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.get_object.return_value = None

    with pytest.raises(
        DownloadVerificationError,
        match="Invalid download response",
    ):
        adapter.simulate_download(prepared_measurement)

    mock_client.get_object.assert_called_once()


# ============================================================
# DOWNLOAD ERROR SANITIZATION TESTS
# ============================================================


def test_simulated_download_sanitizes_provider_errors(
    adapter,
    mock_client,
    prepared_measurement,
):
    error = make_client_error(
        "AccessDenied",
        403,
        operation="GetObject",
    )

    error.response["Error"]["Message"] = (
        f"Access key: {TEST_ACCESS_KEY}; " f"Secret key: {TEST_SECRET_KEY}"
    )

    mock_client.get_object.side_effect = error

    with pytest.raises(DownloadVerificationError) as captured:
        adapter.simulate_download(prepared_measurement)

    message = str(captured.value)

    assert TEST_ACCESS_KEY not in message
    assert TEST_SECRET_KEY not in message

    assert captured.value.__suppress_context__ is True


def test_simulated_download_sanitizes_unexpected_errors(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.get_object.side_effect = RuntimeError(
        f"Sensitive value: {TEST_SECRET_KEY}"
    )

    with pytest.raises(DownloadVerificationError) as captured:
        adapter.simulate_download(prepared_measurement)

    assert TEST_SECRET_KEY not in str(captured.value)

    assert captured.value.__suppress_context__ is True


# ============================================================
# PRE-EXECUTION DOWNLOAD SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, invalid_value, expected_error",
    [
        ("bucket", "another-bucket", StorageSafetyError),
        ("key", "uploads/test.json", StorageSafetyError),
        ("body", b"", StorageSafetyError),
        ("size_bytes", 0, StorageIntegrityError),
        ("original_size_bytes", -1, StorageIntegrityError),
        ("sha256_hex", "0" * 64, StorageIntegrityError),
        ("original_sha256_hex", "0" * 64, StorageIntegrityError),
        ("compression", "none", StorageIntegrityError),
        ("content_type", "text/plain", StorageIntegrityError),
    ],
)
def test_simulated_download_rejects_tampered_payload(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_value,
    expected_error,
):
    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_value,
        },
    )

    with pytest.raises(expected_error):
        adapter.simulate_download(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "flag_name",
    [
        "allow_overwrite",
        "production_enabled",
        "cloud_read_enabled",
        "cloud_write_enabled",
    ],
)
def test_simulated_download_rejects_unsafe_configuration(
    adapter,
    config,
    mock_client,
    prepared_measurement,
    flag_name,
):
    object.__setattr__(
        config,
        flag_name,
        True,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        adapter.simulate_download(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# DOWNLOAD NO-RETRY SAFETY TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status, expected_error",
    [
        (
            "AccessDenied",
            403,
            DownloadVerificationError,
        ),
        (
            "NoSuchKey",
            404,
            DownloadVerificationError,
        ),
        (
            "BadDigest",
            400,
            StorageIntegrityError,
        ),
        (
            "InternalError",
            500,
            DownloadVerificationError,
        ),
        (
            "RequestTimeout",
            408,
            DownloadVerificationError,
        ),
    ],
)
def test_simulated_download_never_retries_failed_requests(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
    expected_error,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.side_effect = [
        make_client_error(
            code,
            status,
            operation="GetObject",
        ),
        response,
    ]

    try:

        with pytest.raises(expected_error):
            adapter.simulate_download(prepared_measurement)

        mock_client.get_object.assert_called_once()

        assert len(mock_client.mock_calls) == 1

        assert_no_destructive_requests(mock_client)

    finally:

        # The second response was never consumed.
        stream.close()


# ============================================================
# DOWNLOAD SUMMARY AND IMMUTABILITY TESTS
# ============================================================


def test_simulated_download_summary_is_json_serializable(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    result = adapter.simulate_download(prepared_measurement)

    assert json.loads(json.dumps(result)) == result

    assert stream.closed


def test_simulated_download_summary_excludes_sensitive_data(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    result = adapter.simulate_download(prepared_measurement)

    serialized = json.dumps(result)

    assert "body" not in result
    assert "Body" not in result

    assert TEST_ACCESS_KEY not in serialized
    assert TEST_SECRET_KEY not in serialized

    assert stream.closed


def test_simulated_download_preserves_prepared_upload(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    snapshot = replace(prepared_measurement)

    adapter.simulate_download(prepared_measurement)

    assert prepared_measurement == snapshot

    assert stream.closed


# ============================================================
# SUCCESSFUL COMBINED UPLOAD AND VERIFICATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
@pytest.mark.parametrize(
    "include_checksum",
    [True, False],
)
def test_combined_upload_and_verification_succeeds(
    adapter,
    mock_client,
    request,
    prepared_fixture,
    include_checksum,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(
        prepared,
        include_checksum=include_checksum,
    )

    mock_client.get_object.return_value = response

    result = adapter.simulate_upload_and_verify(prepared)

    assert result["status"] == "simulated_upload_verified"

    assert result["upload_acknowledged"] is True
    assert result["upload_http_status_code"] == 200
    assert result["download_http_status_code"] == 200

    assert result["simulated_integrity_verified"] is True
    assert result["remote_integrity_verified"] is False

    assert result["provider_checksum_available"] is include_checksum

    assert result["provider_checksum_verified"] is include_checksum

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert stream.closed


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_combined_execution_returns_exact_summary(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    mock_client.get_object.return_value = response

    result = adapter.simulate_upload_and_verify(prepared)

    assert result == {
        **prepared.summary(),
        "status": "simulated_upload_verified",
        "upload_acknowledged": True,
        "upload_http_status_code": 200,
        "download_http_status_code": 200,
        "conditional_write_requested": True,
        "overwrite_allowed": False,
        "stored_size_verified": True,
        "stored_checksum_verified": True,
        "metadata_verified": True,
        "original_size_verified": True,
        "original_checksum_verified": True,
        "provider_checksum_available": True,
        "provider_checksum_verified": True,
        "simulated_integrity_verified": True,
        "remote_integrity_verified": False,
        "simulated_bytes_uploaded": prepared.size_bytes,
        "simulated_bytes_downloaded": prepared.size_bytes,
        "bytes_uploaded": 0,
        "bytes_downloaded": 0,
        "mocked_s3_requests": 2,
        "cloud_requests": 0,
        "cloud_execution_enabled": False,
        "automatic_retry_enabled": False,
        "automatic_deletion_enabled": False,
    }

    assert stream.closed


# ============================================================
# COMBINED EXECUTION REQUEST ORDER TESTS
# ============================================================


@pytest.mark.parametrize(
    "prepared_fixture",
    [
        "prepared_measurement",
        "prepared_manifest",
    ],
)
def test_combined_execution_performs_put_before_get(
    adapter,
    mock_client,
    request,
    prepared_fixture,
):
    prepared = request.getfixturevalue(prepared_fixture)

    response, stream = make_download_response(prepared)

    mock_client.get_object.return_value = response

    adapter.simulate_upload_and_verify(prepared)

    operation_names = [entry[0] for entry in mock_client.mock_calls]

    assert operation_names == [
        "put_object",
        "get_object",
    ]

    assert stream.closed


def test_combined_execution_sends_exact_requests(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    expected_put = adapter._build_put_object_request(prepared_measurement)

    adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once_with(**expected_put)

    mock_client.get_object.assert_called_once_with(
        Bucket=prepared_measurement.bucket,
        Key=prepared_measurement.key,
    )

    assert stream.closed


def test_combined_execution_targets_same_object(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_upload_and_verify(prepared_measurement)

    put_arguments = mock_client.put_object.call_args.kwargs

    get_arguments = mock_client.get_object.call_args.kwargs

    assert put_arguments["Bucket"] == get_arguments["Bucket"]

    assert put_arguments["Key"] == get_arguments["Key"]

    assert put_arguments["IfNoneMatch"] == "*"

    assert stream.closed


# ============================================================
# COMBINED EXECUTION SAFETY STATUS TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, expected",
    [
        ("upload_acknowledged", True),
        ("conditional_write_requested", True),
        ("overwrite_allowed", False),
        ("stored_size_verified", True),
        ("stored_checksum_verified", True),
        ("metadata_verified", True),
        ("original_size_verified", True),
        ("original_checksum_verified", True),
        ("simulated_integrity_verified", True),
        ("remote_integrity_verified", False),
        ("bytes_uploaded", 0),
        ("bytes_downloaded", 0),
        ("mocked_s3_requests", 2),
        ("cloud_requests", 0),
        ("cloud_execution_enabled", False),
        ("automatic_retry_enabled", False),
        ("automatic_deletion_enabled", False),
    ],
)
def test_combined_execution_reports_correct_safety_status(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    expected,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    result = adapter.simulate_upload_and_verify(prepared_measurement)

    assert type(result[field_name]) is type(expected)
    assert result[field_name] == expected

    assert stream.closed


def test_combined_execution_performs_exactly_two_requests(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_upload_and_verify(prepared_measurement)

    assert len(mock_client.mock_calls) == 2

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert stream.closed


def test_combined_execution_performs_no_destructive_operations(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_upload_and_verify(prepared_measurement)

    assert_no_destructive_requests(mock_client)

    mock_client.copy_object.assert_not_called()
    mock_client.head_object.assert_not_called()
    mock_client.list_objects_v2.assert_not_called()

    assert stream.closed


def test_combined_execution_creates_no_real_client(
    adapter,
    mock_client,
    prepared_measurement,
    block_real_boto3_client,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    adapter.simulate_upload_and_verify(prepared_measurement)

    block_real_boto3_client.assert_not_called()

    assert stream.closed


# ============================================================
# UPLOAD FAILURE SHORT-CIRCUIT TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status, expected_error",
    [
        (
            "PreconditionFailed",
            412,
            DuplicateObjectError,
        ),
        (
            "ConditionalRequestConflict",
            409,
            ConcurrentWriteError,
        ),
        (
            "AccessDenied",
            403,
            SupabaseStorageError,
        ),
        (
            "NoSuchBucket",
            404,
            SupabaseStorageError,
        ),
        (
            "BadDigest",
            400,
            StorageIntegrityError,
        ),
        (
            "InternalError",
            500,
            UploadOutcomeUnknownError,
        ),
        (
            "RequestTimeout",
            408,
            UploadOutcomeUnknownError,
        ),
    ],
)
def test_combined_execution_skips_download_after_upload_failure(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
    expected_error,
):
    mock_client.put_object.side_effect = make_client_error(
        code,
        status,
        operation="PutObject",
    )

    with pytest.raises(expected_error):
        adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()

    assert len(mock_client.mock_calls) == 1

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "network_error",
    [
        EndpointConnectionError(endpoint_url=TEST_ENDPOINT),
        ReadTimeoutError(endpoint_url=TEST_ENDPOINT),
        TimeoutError("Synthetic timeout"),
        ConnectionError("Synthetic connection failure"),
        OSError("Synthetic communication failure"),
    ],
)
def test_combined_execution_skips_download_after_network_failure(
    adapter,
    mock_client,
    prepared_measurement,
    network_error,
):
    mock_client.put_object.side_effect = network_error

    with pytest.raises(UploadOutcomeUnknownError):
        adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "invalid_response",
    [
        None,
        {},
        {"ResponseMetadata": None},
        {"ResponseMetadata": {}},
        {
            "ResponseMetadata": {
                "HTTPStatusCode": 500,
            },
        },
    ],
)
def test_combined_execution_skips_download_after_unconfirmed_upload(
    adapter,
    mock_client,
    prepared_measurement,
    invalid_response,
):
    mock_client.put_object.return_value = invalid_response

    with pytest.raises(UploadOutcomeUnknownError):
        adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()

    assert_no_destructive_requests(mock_client)


# ============================================================
# POST-UPLOAD PROVIDER FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "code, status, expected_cause",
    [
        (
            "AccessDenied",
            403,
            DownloadVerificationError,
        ),
        (
            "NoSuchBucket",
            404,
            DownloadVerificationError,
        ),
        (
            "NoSuchKey",
            404,
            DownloadVerificationError,
        ),
        (
            "BadDigest",
            400,
            StorageIntegrityError,
        ),
        (
            "InternalError",
            500,
            DownloadVerificationError,
        ),
        (
            "RequestTimeout",
            408,
            DownloadVerificationError,
        ),
    ],
)
def test_combined_execution_handles_post_upload_provider_failure(
    adapter,
    mock_client,
    prepared_measurement,
    code,
    status,
    expected_cause,
):
    mock_client.get_object.side_effect = make_client_error(
        code,
        status,
        operation="GetObject",
    )

    with pytest.raises(
        PostUploadVerificationError,
        match="subsequent object verification failed",
    ) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        expected_cause,
    )

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert len(mock_client.mock_calls) == 2

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "network_error",
    [
        EndpointConnectionError(endpoint_url=TEST_ENDPOINT),
        ReadTimeoutError(endpoint_url=TEST_ENDPOINT),
        TimeoutError("Synthetic timeout"),
        ConnectionError("Synthetic connection failure"),
        OSError("Synthetic communication failure"),
    ],
)
def test_combined_execution_handles_post_upload_network_failure(
    adapter,
    mock_client,
    prepared_measurement,
    network_error,
):
    mock_client.get_object.side_effect = network_error

    with pytest.raises(PostUploadVerificationError) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        DownloadVerificationError,
    )

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# POST-UPLOAD INTEGRITY FAILURE TESTS
# ============================================================


def test_combined_execution_rejects_corrupted_download(
    adapter,
    mock_client,
    prepared_measurement,
):
    corrupted = bytearray(prepared_measurement.body)

    corrupted[-1] ^= 1

    response, stream = make_download_response(
        prepared_measurement,
        body=bytes(corrupted),
    )

    mock_client.get_object.return_value = response

    with pytest.raises(PostUploadVerificationError) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        StorageIntegrityError,
    )

    assert "Downloaded object SHA-256 mismatch" in str(captured.value.__cause__)

    assert stream.closed

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "body_modifier",
    [
        lambda body: b"",
        lambda body: body[:-1],
        lambda body: body + b"x",
    ],
)
def test_combined_execution_rejects_incorrect_download_size(
    adapter,
    mock_client,
    prepared_measurement,
    body_modifier,
):
    modified = body_modifier(prepared_measurement.body)

    response, stream = make_download_response(
        prepared_measurement,
        body=modified,
    )

    response["ContentLength"] = prepared_measurement.size_bytes

    mock_client.get_object.return_value = response

    with pytest.raises(PostUploadVerificationError) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        StorageIntegrityError,
    )

    assert stream.closed

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


@pytest.mark.parametrize(
    "field_name",
    [
        "sha256",
        "original-sha256",
        "original-size-bytes",
        "stored-size-bytes",
        "compression",
    ],
)
def test_combined_execution_rejects_incorrect_object_metadata(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
):
    response, stream = make_download_response(prepared_measurement)

    response["Metadata"][field_name] = "invalid-value"

    mock_client.get_object.return_value = response

    with pytest.raises(PostUploadVerificationError) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        StorageIntegrityError,
    )

    assert stream.closed

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


def test_combined_execution_rejects_provider_checksum_mismatch(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    response["ChecksumSHA256"] = calculate_base64_sha256(b"different-data")

    mock_client.get_object.return_value = response

    with pytest.raises(PostUploadVerificationError) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        StorageIntegrityError,
    )

    assert stream.closed

    assert_no_destructive_requests(mock_client)


# ============================================================
# UNCONFIRMED VERIFICATION STATUS TESTS
# ============================================================


@pytest.mark.parametrize(
    "invalid_result",
    [
        {},
        {"simulated_integrity_verified": None},
        {"simulated_integrity_verified": False},
        {"simulated_integrity_verified": 0},
        {"simulated_integrity_verified": 1},
        {"simulated_integrity_verified": "true"},
    ],
)
def test_combined_execution_requires_confirmed_verification(
    adapter,
    mock_client,
    prepared_measurement,
    monkeypatch,
    invalid_result,
):
    download_mock = Mock(return_value=invalid_result)

    monkeypatch.setattr(
        adapter,
        "simulate_download",
        download_mock,
    )

    with pytest.raises(
        PostUploadVerificationError,
        match="integrity verification was not confirmed",
    ):
        adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once()

    download_mock.assert_called_once_with(prepared_measurement)

    assert_no_destructive_requests(mock_client)


# ============================================================
# POST-UPLOAD STREAM FAILURE TESTS
# ============================================================


@pytest.mark.parametrize(
    "failure_stage",
    [
        "read",
        "close",
    ],
)
def test_combined_execution_handles_stream_failure(
    adapter,
    mock_client,
    prepared_measurement,
    failure_stage,
):
    response, old_stream = make_download_response(prepared_measurement)

    old_stream.close()

    stream = Mock()

    stream.read.side_effect = [
        prepared_measurement.body,
        b"",
    ]

    if failure_stage == "read":

        stream.read.side_effect = OSError("Synthetic read failure")

    else:

        stream.close.side_effect = OSError("Synthetic close failure")

    response["Body"] = stream

    mock_client.get_object.return_value = response

    with pytest.raises(PostUploadVerificationError) as captured:
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert isinstance(
        captured.value.__cause__,
        DownloadVerificationError,
    )

    stream.close.assert_called_once()

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)


# ============================================================
# COMBINED EXECUTION PRE-VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "field_name, invalid_value, expected_error",
    [
        ("bucket", "another-bucket", StorageSafetyError),
        ("key", "uploads/test.json", StorageSafetyError),
        ("body", b"", StorageSafetyError),
        ("size_bytes", 0, StorageIntegrityError),
        ("original_size_bytes", -1, StorageIntegrityError),
        ("sha256_hex", "0" * 64, StorageIntegrityError),
        ("original_sha256_hex", "0" * 64, StorageIntegrityError),
        ("compression", "none", StorageIntegrityError),
        ("content_type", "text/plain", StorageIntegrityError),
    ],
)
def test_combined_execution_rejects_tampered_payload(
    adapter,
    mock_client,
    prepared_measurement,
    field_name,
    invalid_value,
    expected_error,
):
    tampered = replace(
        prepared_measurement,
        **{
            field_name: invalid_value,
        },
    )

    with pytest.raises(expected_error):
        adapter.simulate_upload_and_verify(tampered)

    assert_no_storage_requests(mock_client)


@pytest.mark.parametrize(
    "flag_name",
    [
        "allow_overwrite",
        "production_enabled",
        "cloud_read_enabled",
        "cloud_write_enabled",
    ],
)
def test_combined_execution_rejects_unsafe_configuration(
    adapter,
    config,
    mock_client,
    prepared_measurement,
    flag_name,
):
    object.__setattr__(
        config,
        flag_name,
        True,
    )

    with pytest.raises(
        StorageSafetyError,
        match=flag_name,
    ):
        adapter.simulate_upload_and_verify(prepared_measurement)

    assert_no_storage_requests(mock_client)


# ============================================================
# COMBINED EXECUTION NO-RETRY AND NO-ROLLBACK TESTS
# ============================================================


def test_combined_execution_never_retries_failed_upload(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.put_object.side_effect = [
        make_client_error(
            "InternalError",
            500,
            operation="PutObject",
        ),
        {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        },
    ]

    with pytest.raises(UploadOutcomeUnknownError):
        adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_not_called()

    assert len(mock_client.mock_calls) == 1

    assert_no_destructive_requests(mock_client)


def test_combined_execution_never_retries_failed_verification(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.side_effect = [
        make_client_error(
            "InternalError",
            500,
            operation="GetObject",
        ),
        response,
    ]

    try:

        with pytest.raises(PostUploadVerificationError):
            adapter.simulate_upload_and_verify(prepared_measurement)

        mock_client.put_object.assert_called_once()
        mock_client.get_object.assert_called_once()

        assert len(mock_client.mock_calls) == 2

        assert_no_destructive_requests(mock_client)

    finally:

        stream.close()


def test_combined_execution_never_deletes_unverified_object(
    adapter,
    mock_client,
    prepared_measurement,
):
    mock_client.get_object.side_effect = make_client_error(
        "NoSuchKey",
        404,
        operation="GetObject",
    )

    with pytest.raises(
        PostUploadVerificationError,
        match="Automatic retry and deletion are disabled",
    ):
        adapter.simulate_upload_and_verify(prepared_measurement)

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert_no_destructive_requests(mock_client)

    mock_client.copy_object.assert_not_called()


# ============================================================
# COMBINED SUMMARY AND IMMUTABILITY TESTS
# ============================================================


def test_combined_execution_summary_is_json_serializable(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    result = adapter.simulate_upload_and_verify(prepared_measurement)

    assert json.loads(json.dumps(result)) == result

    assert stream.closed


def test_combined_execution_summary_excludes_sensitive_data(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    result = adapter.simulate_upload_and_verify(prepared_measurement)

    serialized = json.dumps(result)

    assert "body" not in result
    assert "Body" not in result

    assert TEST_ACCESS_KEY not in serialized
    assert TEST_SECRET_KEY not in serialized

    assert stream.closed


def test_combined_execution_preserves_prepared_upload(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    mock_client.get_object.return_value = response

    snapshot = replace(prepared_measurement)

    adapter.simulate_upload_and_verify(prepared_measurement)

    assert prepared_measurement == snapshot

    assert stream.closed


# ============================================================
# STREAM CLEANUP EXCEPTION PRESERVATION REGRESSION TESTS
# ============================================================


@pytest.mark.parametrize(
    "failure_stage, expected_error, expected_message",
    [
        (
            "content_length",
            StorageIntegrityError,
            "Download content length mismatch",
        ),
        (
            "content_type",
            StorageIntegrityError,
            "Download content type mismatch",
        ),
        (
            "http_status",
            DownloadVerificationError,
            "Successful download response was not confirmed",
        ),
        (
            "read",
            DownloadVerificationError,
            "Unable to read the download stream",
        ),
        (
            "truncated_body",
            StorageIntegrityError,
            "Downloaded body size mismatch",
        ),
    ],
)
def test_stream_cleanup_preserves_primary_exception(
    adapter,
    mock_client,
    prepared_measurement,
    failure_stage,
    expected_error,
    expected_message,
):
    response, original_stream = make_download_response(prepared_measurement)

    original_stream.close()

    stream = Mock()

    stream.read.side_effect = [
        prepared_measurement.body,
        b"",
    ]

    stream.close.side_effect = OSError(f"Synthetic cleanup failure: {TEST_SECRET_KEY}")

    response["Body"] = stream

    if failure_stage == "content_length":

        response["ContentLength"] += 1

    elif failure_stage == "content_type":

        response["ContentType"] = "text/plain"

    elif failure_stage == "http_status":

        response["ResponseMetadata"]["HTTPStatusCode"] = 500

    elif failure_stage == "read":

        stream.read.side_effect = OSError("Synthetic read failure")

    elif failure_stage == "truncated_body":

        stream.read.side_effect = [
            prepared_measurement.body[:-1],
            b"",
        ]

    with pytest.raises(
        expected_error,
        match=expected_message,
    ) as captured:

        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert type(captured.value) is expected_error

    assert captured.value.__notes__ == ["Download stream cleanup also failed."]

    assert TEST_SECRET_KEY not in str(captured.value)

    assert TEST_SECRET_KEY not in str(captured.value.__notes__)

    stream.close.assert_called_once()

    assert_no_storage_requests(mock_client)


# ============================================================
# CLEANUP FAILURE WITHOUT PRIMARY FAILURE
# ============================================================


def test_stream_cleanup_failure_without_primary_error(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, original_stream = make_download_response(prepared_measurement)

    original_stream.close()

    stream = Mock()

    stream.read.side_effect = [
        prepared_measurement.body,
        b"",
    ]

    stream.close.side_effect = OSError(f"Synthetic cleanup failure: {TEST_SECRET_KEY}")

    response["Body"] = stream

    with pytest.raises(
        DownloadVerificationError,
        match="Unable to close the download stream",
    ) as captured:

        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert TEST_SECRET_KEY not in str(captured.value)

    stream.close.assert_called_once()

    assert_no_storage_requests(mock_client)


# ============================================================
# PRIMARY FAILURE WITH SUCCESSFUL CLEANUP
# ============================================================


def test_primary_exception_without_cleanup_failure(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, stream = make_download_response(prepared_measurement)

    response["ContentType"] = "text/plain"

    with pytest.raises(
        StorageIntegrityError,
        match="Download content type mismatch",
    ) as captured:

        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert not getattr(
        captured.value,
        "__notes__",
        [],
    )

    assert stream.closed

    assert_no_storage_requests(mock_client)


# ============================================================
# INTERRUPTION AND CLEANUP FAILURE REGRESSION TEST
# ============================================================


def test_stream_cleanup_preserves_keyboard_interrupt(
    adapter,
    mock_client,
    prepared_measurement,
):
    response, original_stream = make_download_response(prepared_measurement)

    original_stream.close()

    stream = Mock()

    interruption = KeyboardInterrupt("Synthetic interruption")

    stream.read.side_effect = interruption

    stream.close.side_effect = OSError("Synthetic cleanup failure")

    response["Body"] = stream

    with pytest.raises(KeyboardInterrupt) as captured:

        adapter._read_download_body(
            response,
            prepared_measurement,
        )

    assert captured.value is interruption

    assert captured.value.__notes__ == ["Download stream cleanup also failed."]

    stream.close.assert_called_once()

    assert_no_storage_requests(mock_client)


# ============================================================
# COMBINED EXECUTION CLEANUP REGRESSION TEST
# ============================================================


def test_combined_execution_preserves_primary_integrity_failure(
    adapter,
    mock_client,
    prepared_measurement,
    block_real_boto3_client,
):
    response, original_stream = make_download_response(prepared_measurement)

    original_stream.close()

    stream = Mock()

    stream.close.side_effect = OSError(f"Synthetic cleanup failure: {TEST_SECRET_KEY}")

    response["Body"] = stream

    response["ContentType"] = "text/plain"

    mock_client.get_object.return_value = response

    with pytest.raises(PostUploadVerificationError) as captured:

        adapter.simulate_upload_and_verify(prepared_measurement)

    primary_error = captured.value.__cause__

    assert isinstance(
        primary_error,
        StorageIntegrityError,
    )

    assert "Download content type mismatch" in str(primary_error)

    assert primary_error.__notes__ == ["Download stream cleanup also failed."]

    assert TEST_SECRET_KEY not in str(primary_error)

    assert TEST_SECRET_KEY not in str(primary_error.__notes__)

    stream.close.assert_called_once()

    mock_client.put_object.assert_called_once()
    mock_client.get_object.assert_called_once()

    assert len(mock_client.mock_calls) == 2

    assert_no_destructive_requests(mock_client)

    block_real_boto3_client.assert_not_called()
