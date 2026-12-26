"""Load and validate Supabase S3 configuration."""

import os
import re

from dataclasses import dataclass, field
from collections.abc import Mapping

EXPECTED_REGION = "ap-northeast-1"
EXPECTED_BUCKET = "air-quality-raw"

RAW_PREFIX = "raw/openaq"
METADATA_PREFIX = "metadata"

MAX_OBJECT_SIZE_BYTES = 10_000_000

ENDPOINT_PATTERN = re.compile(
    r"https://[a-z0-9]{20}\.storage\.supabase\.co/storage/v1/s3"
)


class SupabaseConfigError(ValueError):
    """Raised when Supabase configuration is invalid."""


def require_env(environ, name):
    """Return a required environment variable."""

    value = environ.get(name)

    if not isinstance(value, str) or not value.strip():
        raise SupabaseConfigError(f"Missing or empty environment variable: {name}")

    if value != value.strip():
        raise SupabaseConfigError(
            f"Unexpected whitespace in environment variable: {name}"
        )

    if any(character.isspace() or not character.isprintable() for character in value):
        raise SupabaseConfigError(f"Invalid characters in environment variable: {name}")

    return value


def validate_endpoint(endpoint):
    """Restrict connections to Supabase S3 endpoints."""

    if not isinstance(endpoint, str):
        raise SupabaseConfigError("Supabase endpoint must be a string.")

    if not ENDPOINT_PATTERN.fullmatch(endpoint):
        raise SupabaseConfigError("Invalid Supabase S3 endpoint.")

    return endpoint


@dataclass(frozen=True, slots=True)
class SupabaseS3Config:
    """Immutable Supabase S3 configuration."""

    endpoint: str
    region: str
    bucket: str

    access_key_id: str = field(repr=False)
    secret_access_key: str = field(repr=False)

    raw_prefix: str = field(
        default=RAW_PREFIX,
        init=False,
    )

    metadata_prefix: str = field(
        default=METADATA_PREFIX,
        init=False,
    )

    max_object_size_bytes: int = field(
        default=MAX_OBJECT_SIZE_BYTES,
        init=False,
    )

    allow_overwrite: bool = field(
        default=False,
        init=False,
    )

    production_enabled: bool = field(
        default=False,
        init=False,
    )

    cloud_read_enabled: bool = field(
        default=False,
        init=False,
    )

    cloud_write_enabled: bool = field(
        default=False,
        init=False,
    )

    def __post_init__(self):
        """Validate configuration even when constructed directly."""

        validate_endpoint(self.endpoint)

        if self.region != EXPECTED_REGION:
            raise SupabaseConfigError("Unexpected Supabase region.")

        if self.bucket != EXPECTED_BUCKET:
            raise SupabaseConfigError("Unexpected Supabase bucket.")

        require_env(
            {"SUPABASE_S3_ACCESS_KEY_ID": self.access_key_id},
            "SUPABASE_S3_ACCESS_KEY_ID",
        )

        require_env(
            {"SUPABASE_S3_SECRET_ACCESS_KEY": self.secret_access_key},
            "SUPABASE_S3_SECRET_ACCESS_KEY",
        )

    def summary(self):
        """Return configuration metadata without credentials."""

        return {
            "provider": "supabase",
            "environment": "development",
            "endpoint": self.endpoint,
            "region": self.region,
            "bucket": self.bucket,
            "raw_prefix": self.raw_prefix,
            "metadata_prefix": self.metadata_prefix,
            "max_object_size_bytes": self.max_object_size_bytes,
            "allow_overwrite": self.allow_overwrite,
            "production_enabled": self.production_enabled,
            "cloud_read_enabled": self.cloud_read_enabled,
            "cloud_write_enabled": self.cloud_write_enabled,
            "credentials_configured": True,
        }


def load_supabase_config(
    environ: Mapping[str, str] | None = None,
):
    """Load and validate Supabase environment variables."""

    if environ is None:
        environ = os.environ

    return SupabaseS3Config(
        endpoint=require_env(
            environ,
            "SUPABASE_S3_ENDPOINT",
        ),
        region=require_env(
            environ,
            "SUPABASE_S3_REGION",
        ),
        bucket=require_env(
            environ,
            "SUPABASE_S3_BUCKET",
        ),
        access_key_id=require_env(
            environ,
            "SUPABASE_S3_ACCESS_KEY_ID",
        ),
        secret_access_key=require_env(
            environ,
            "SUPABASE_S3_SECRET_ACCESS_KEY",
        ),
    )


def main():
    """Inspect configuration without making cloud requests."""

    config = load_supabase_config()

    print("=" * 65)
    print("SUPABASE S3 CONFIGURATION VALIDATION")
    print("=" * 65)

    for key, value in config.summary().items():
        label = key.replace("_", " ").capitalize()
        print(f"{label}: {value}")

    print("-" * 65)
    print("Configuration validation: PASSED")
    print("Development safety: PASSED")
    print("Supabase API requests made: 0")
    print("AWS API requests made: 0")
    print("Cloud resources created: 0")
    print("=" * 65)


if __name__ == "__main__":
    main()
