"""Unit tests for Supabase S3 configuration."""

from dataclasses import FrozenInstanceError

import pytest

from supabase_integration.s3_config import (
    SupabaseConfigError,
    SupabaseS3Config,
    load_supabase_config,
    validate_endpoint,
)


@pytest.fixture
def valid_env():
    """Provide synthetic credentials and configuration."""

    return {
        "SUPABASE_S3_ENDPOINT": (
            "https://abcdefghijklmnopqrst" ".storage.supabase.co/storage/v1/s3"
        ),
        "SUPABASE_S3_REGION": "ap-northeast-1",
        "SUPABASE_S3_BUCKET": "air-quality-raw",
        "SUPABASE_S3_ACCESS_KEY_ID": "test-access-key",
        "SUPABASE_S3_SECRET_ACCESS_KEY": "test-secret-key",
    }


def test_valid_configuration(valid_env):
    config = load_supabase_config(valid_env)

    assert isinstance(config, SupabaseS3Config)
    assert config.endpoint == valid_env["SUPABASE_S3_ENDPOINT"]
    assert config.region == "ap-northeast-1"
    assert config.bucket == "air-quality-raw"
    assert config.access_key_id == "test-access-key"
    assert config.secret_access_key == "test-secret-key"


def test_environment_loading(valid_env, monkeypatch):
    for name, value in valid_env.items():
        monkeypatch.setenv(name, value)

    config = load_supabase_config()

    assert config.bucket == "air-quality-raw"
    assert config.access_key_id == "test-access-key"


@pytest.mark.parametrize(
    "name",
    [
        "SUPABASE_S3_ENDPOINT",
        "SUPABASE_S3_REGION",
        "SUPABASE_S3_BUCKET",
        "SUPABASE_S3_ACCESS_KEY_ID",
        "SUPABASE_S3_SECRET_ACCESS_KEY",
    ],
)
def test_missing_environment_variable(valid_env, name):
    del valid_env[name]

    with pytest.raises(SupabaseConfigError, match=name):
        load_supabase_config(valid_env)


@pytest.mark.parametrize(
    "name",
    [
        "SUPABASE_S3_ENDPOINT",
        "SUPABASE_S3_REGION",
        "SUPABASE_S3_BUCKET",
        "SUPABASE_S3_ACCESS_KEY_ID",
        "SUPABASE_S3_SECRET_ACCESS_KEY",
    ],
)
@pytest.mark.parametrize(
    "value",
    ["", " ", "\t", "\n", None, 123, True],
)
def test_invalid_environment_values(valid_env, name, value):
    valid_env[name] = value

    with pytest.raises(SupabaseConfigError, match=name):
        load_supabase_config(valid_env)


@pytest.mark.parametrize(
    "value",
    [
        " test-secret-key",
        "test-secret-key ",
        "test secret key",
        "test\nsecret",
        "test\tsecret",
        "test\x00secret",
    ],
)
def test_invalid_credential_characters(valid_env, value):
    valid_env["SUPABASE_S3_SECRET_ACCESS_KEY"] = value

    with pytest.raises(SupabaseConfigError):
        load_supabase_config(valid_env)


def test_valid_endpoint(valid_env):
    endpoint = valid_env["SUPABASE_S3_ENDPOINT"]

    assert validate_endpoint(endpoint) == endpoint


@pytest.mark.parametrize(
    "endpoint",
    [
        None,
        123,
        "",
        "http://abcdefghijklmnopqrst.storage.supabase.co/storage/v1/s3",
        "https://s3.amazonaws.com",
        "https://example.com/storage/v1/s3",
        "https://localhost/storage/v1/s3",
        "https://abc.storage.supabase.co/storage/v1/s3",
        "https://abcdefghijklmnopqrst.supabase.co/storage/v1/s3",
        "https://abcdefghijklmnopqrst.storage.supabase.co",
        "https://abcdefghijklmnopqrst.storage.supabase.co/storage/v1/s3/",
        "https://abcdefghijklmnopqrst.storage.supabase.co/storage/v1/s3?x=1",
        "https://abcdefghijklmnopqrst.storage.supabase.co/storage/v1/s3#test",
        "https://abcdefghijklmnopqrst.storage.supabase.co:443/storage/v1/s3",
        "https://user@abcdefghijklmnopqrst.storage.supabase.co/storage/v1/s3",
        "https://abcdefghijklmnopqrst.storage.supabase.co.evil.com/storage/v1/s3",
        "https://ABCDEFGHIJKLMNOPQRST.storage.supabase.co/storage/v1/s3",
        "https://abcdefghijklmnopqrst.storage.supabase.co/storage/v1/other",
    ],
)
def test_invalid_endpoints(endpoint):
    with pytest.raises(SupabaseConfigError):
        validate_endpoint(endpoint)


@pytest.mark.parametrize(
    "region",
    [
        "ap-south-1",
        "us-east-1",
        "eu-west-1",
        "AP-NORTHEAST-1",
        "invalid-region",
    ],
)
def test_invalid_region(valid_env, region):
    valid_env["SUPABASE_S3_REGION"] = region

    with pytest.raises(
        SupabaseConfigError,
        match="Unexpected Supabase region",
    ):
        load_supabase_config(valid_env)


@pytest.mark.parametrize(
    "bucket",
    [
        "another-bucket",
        "AIR-QUALITY-RAW",
        "air_quality_raw",
        "air-quality-raw-backup",
        "../air-quality-raw",
        "air-quality-raw/private",
    ],
)
def test_invalid_bucket(valid_env, bucket):
    valid_env["SUPABASE_S3_BUCKET"] = bucket

    with pytest.raises(
        SupabaseConfigError,
        match="Unexpected Supabase bucket",
    ):
        load_supabase_config(valid_env)


def test_storage_defaults(valid_env):
    config = load_supabase_config(valid_env)

    assert config.raw_prefix == "raw/openaq"
    assert config.metadata_prefix == "metadata"
    assert config.max_object_size_bytes == 10_000_000


def test_safety_defaults(valid_env):
    config = load_supabase_config(valid_env)

    assert config.allow_overwrite is False
    assert config.production_enabled is False
    assert config.cloud_read_enabled is False
    assert config.cloud_write_enabled is False


@pytest.mark.parametrize(
    "attribute",
    [
        "allow_overwrite",
        "production_enabled",
        "cloud_read_enabled",
        "cloud_write_enabled",
    ],
)
def test_safety_configuration_is_immutable(valid_env, attribute):
    config = load_supabase_config(valid_env)

    with pytest.raises(FrozenInstanceError):
        setattr(config, attribute, True)


def test_bucket_is_immutable(valid_env):
    config = load_supabase_config(valid_env)

    with pytest.raises(FrozenInstanceError):
        config.bucket = "another-bucket"


def test_credentials_excluded_from_repr(valid_env):
    config = load_supabase_config(valid_env)

    representation = repr(config)

    assert "test-access-key" not in representation
    assert "test-secret-key" not in representation


def test_credentials_excluded_from_summary(valid_env):
    config = load_supabase_config(valid_env)

    summary = config.summary()

    assert "access_key_id" not in summary
    assert "secret_access_key" not in summary
    assert "test-access-key" not in str(summary)
    assert "test-secret-key" not in str(summary)
    assert summary["credentials_configured"] is True


def test_summary_metadata(valid_env):
    config = load_supabase_config(valid_env)

    summary = config.summary()

    assert summary["provider"] == "supabase"
    assert summary["environment"] == "development"
    assert summary["region"] == "ap-northeast-1"
    assert summary["bucket"] == "air-quality-raw"
    assert summary["max_object_size_bytes"] == 10_000_000
    assert summary["allow_overwrite"] is False
    assert summary["production_enabled"] is False
    assert summary["cloud_read_enabled"] is False
    assert summary["cloud_write_enabled"] is False


def test_invalid_credentials_not_exposed_in_error(valid_env):
    secret = "sensitive test secret"

    valid_env["SUPABASE_S3_SECRET_ACCESS_KEY"] = secret

    with pytest.raises(SupabaseConfigError) as error:
        load_supabase_config(valid_env)

    assert secret not in str(error.value)


def test_direct_construction_validation():
    with pytest.raises(SupabaseConfigError):
        SupabaseS3Config(
            endpoint="https://s3.amazonaws.com",
            region="ap-northeast-1",
            bucket="air-quality-raw",
            access_key_id="test-access-key",
            secret_access_key="test-secret-key",
        )


@pytest.mark.parametrize(
    "attribute",
    [
        "allow_overwrite",
        "production_enabled",
        "cloud_read_enabled",
        "cloud_write_enabled",
    ],
)
def test_unsafe_constructor_arguments_rejected(
    valid_env,
    attribute,
):
    arguments = {
        "endpoint": valid_env["SUPABASE_S3_ENDPOINT"],
        "region": valid_env["SUPABASE_S3_REGION"],
        "bucket": valid_env["SUPABASE_S3_BUCKET"],
        "access_key_id": valid_env["SUPABASE_S3_ACCESS_KEY_ID"],
        "secret_access_key": valid_env["SUPABASE_S3_SECRET_ACCESS_KEY"],
        attribute: True,
    }

    with pytest.raises(TypeError):
        SupabaseS3Config(**arguments)
