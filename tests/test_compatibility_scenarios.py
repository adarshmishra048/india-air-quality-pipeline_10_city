"""Automated tests for Supabase compatibility scenarios."""

import base64
import hashlib
import gzip

from unittest.mock import Mock

import pytest

from scripts.integration import (
    compatibility_scenarios as module,
)

from scripts.integration.verify_supabase_s3_compatibility import (
    CompatibilityTestError,
    CompatibilityProviderError,
)

TEST_RUN_ID = "20261226T120000123456Z_abcdef123456"


# ============================================================
# SIMULATED STORAGE PROVIDER
# ============================================================


class FakeStorageOperations:
    """In-memory storage with no network access."""

    def __init__(self):
        self.objects = {}
        self.upload_attempts = 0
        self.head_attempts = 0
        self.get_attempts = 0

        self.ignore_conditional = False
        self.drop_metadata = False
        self.corrupt_download = False
        self.reject_checksum = False
        self.wrong_content_type = False

    def put_object(
        self,
        *,
        key,
        body,
        content_type,
        metadata=None,
        conditional=False,
        checksum_sha256=None,
    ):
        self.upload_attempts += 1

        if conditional and key in self.objects and not self.ignore_conditional:
            raise CompatibilityProviderError(
                operation="PUT",
                category="precondition_failed",
                http_status=412,
            )

        if checksum_sha256 is not None:
            expected = base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")

            if self.reject_checksum or checksum_sha256 != expected:
                raise CompatibilityProviderError(
                    operation="PUT",
                    category="checksum_rejected",
                    http_status=400,
                )

        self.objects[key] = {
            "Body": body,
            "ContentType": content_type,
            "ContentLength": len(body),
            "Metadata": ({} if self.drop_metadata else dict(metadata or {})),
        }

        return {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        }

    def head_object(self, *, key):
        self.head_attempts += 1

        response = self.objects[key].copy()

        response.pop("Body")

        response["ResponseMetadata"] = {
            "HTTPStatusCode": 200,
        }

        if self.wrong_content_type:
            response["ContentType"] = "text/plain"

        return response

    def get_object(self, *, key):
        self.get_attempts += 1

        response = self.objects[key].copy()

        response["ResponseMetadata"] = {
            "HTTPStatusCode": 200,
        }

        if self.corrupt_download:
            body = response["Body"]

            response["Body"] = bytes([body[0] ^ 1]) + body[1:]

        return response


# ============================================================
# FIXTURES
# ============================================================


@pytest.fixture
def operations():
    return FakeStorageOperations()


@pytest.fixture(autouse=True)
def block_real_network(monkeypatch):
    """Prevent accidental cloud and Telegram requests."""

    blocked = Mock(side_effect=AssertionError("Real network access is prohibited."))

    monkeypatch.setattr(
        "boto3.client",
        blocked,
    )

    monkeypatch.setattr(
        "requests.sessions.Session.request",
        blocked,
    )

    yield

    blocked.assert_not_called()


# ============================================================
# SCENARIO REGISTRY
# ============================================================


def test_scenario_registry():
    names = [name for name, _ in module.COMPATIBILITY_SCENARIOS]

    assert names == [
        "metadata",
        "checksum",
        "conditional_write",
        "compression",
        "combined",
    ]


@pytest.mark.parametrize(
    "name,scenario",
    module.COMPATIBILITY_SCENARIOS,
)
def test_successful_scenarios(
    operations,
    name,
    scenario,
):
    result = scenario(
        operations=operations,
        run_id=TEST_RUN_ID,
    )

    assert result == "passed"
    assert len(operations.objects) == 1
    assert operations.head_attempts == 1
    assert operations.get_attempts == 1

    expected_uploads = 2 if name == "conditional_write" else 1

    assert operations.upload_attempts == expected_uploads


def test_all_scenarios_together(operations):
    results = {}

    for name, scenario in module.COMPATIBILITY_SCENARIOS:
        results[name] = scenario(
            operations=operations,
            run_id=TEST_RUN_ID,
        )

    assert len(results) == 5
    assert set(results.values()) == {"passed"}

    assert len(operations.objects) == 5
    assert operations.upload_attempts == 6
    assert operations.head_attempts == 5
    assert operations.get_attempts == 5

    assert (
        operations.upload_attempts + operations.head_attempts + operations.get_attempts
    ) == 16


# ============================================================
# CHECKSUM VALIDATION
# ============================================================


def test_checksum_calculation():
    checksum = module.calculate_checksum(b"abc")

    assert checksum == ("ungWv48Bz+pBQUDeXa4iI7AD" "YaOWF3qctBD/YfIAFa0=")


def test_checksum_rejection(operations):
    operations.reject_checksum = True

    with pytest.raises(CompatibilityProviderError) as error:
        module.test_checksum_compatibility(
            operations=operations,
            run_id=TEST_RUN_ID,
        )

    assert error.value.category == "checksum_rejected"
    assert operations.head_attempts == 0
    assert operations.get_attempts == 0


# ============================================================
# CONDITIONAL WRITE PROTECTION
# ============================================================


def test_original_object_preserved(operations):
    module.test_conditional_write_compatibility(
        operations=operations,
        run_id=TEST_RUN_ID,
    )

    stored = next(iter(operations.objects.values()))

    assert stored["Body"] == module.SYNTHETIC_PAYLOAD
    assert operations.upload_attempts == 2


def test_ignored_conditional_header_detected(operations):
    operations.ignore_conditional = True

    with pytest.raises(
        CompatibilityTestError,
        match="did not reject",
    ):
        module.test_conditional_write_compatibility(
            operations=operations,
            run_id=TEST_RUN_ID,
        )

    assert operations.upload_attempts == 2


def test_inconclusive_conditional_rejection():
    operations = Mock()

    operations.put_object.side_effect = [
        {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        },
        CompatibilityProviderError(
            operation="PUT",
            category="conflict",
            http_status=409,
        ),
    ]

    with pytest.raises(
        CompatibilityTestError,
        match="inconclusive",
    ):
        module.test_conditional_write_compatibility(
            operations=operations,
            run_id=TEST_RUN_ID,
        )


# ============================================================
# METADATA AND CONTENT INTEGRITY
# ============================================================


@pytest.mark.parametrize(
    "scenario",
    [
        module.test_metadata_compatibility,
        module.test_combined_compatibility,
    ],
)
def test_missing_metadata_detected(
    operations,
    scenario,
):
    operations.drop_metadata = True

    with pytest.raises(
        CompatibilityTestError,
        match="metadata mismatch",
    ):
        scenario(
            operations=operations,
            run_id=TEST_RUN_ID,
        )


@pytest.mark.parametrize(
    "name,scenario",
    module.COMPATIBILITY_SCENARIOS,
)
def test_corrupted_download_detected(
    operations,
    name,
    scenario,
):
    operations.corrupt_download = True

    with pytest.raises(
        CompatibilityTestError,
        match="content mismatch",
    ):
        scenario(
            operations=operations,
            run_id=TEST_RUN_ID,
        )


@pytest.mark.parametrize(
    "name,scenario",
    module.COMPATIBILITY_SCENARIOS,
)
def test_wrong_content_type_detected(
    operations,
    name,
    scenario,
):
    operations.wrong_content_type = True

    with pytest.raises(
        CompatibilityTestError,
        match="content type mismatch",
    ):
        scenario(
            operations=operations,
            run_id=TEST_RUN_ID,
        )


# ============================================================
# COMPRESSION VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "scenario",
    [
        module.test_compression_compatibility,
        module.test_combined_compatibility,
    ],
)
def test_compressed_payload_integrity(
    operations,
    scenario,
):
    scenario(
        operations=operations,
        run_id=TEST_RUN_ID,
    )

    stored = next(iter(operations.objects.values()))

    assert stored["ContentType"] == "application/gzip"

    assert gzip.decompress(stored["Body"]) == module.SYNTHETIC_PAYLOAD


# ============================================================
# PROVIDER RESPONSE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "response",
    [
        None,
        [],
        "",
        123,
        {},
        {"ResponseMetadata": None},
        {"ResponseMetadata": []},
        {"ResponseMetadata": {}},
        {"ResponseMetadata": {"HTTPStatusCode": 201}},
        {"ResponseMetadata": {"HTTPStatusCode": 500}},
        {"ResponseMetadata": {"HTTPStatusCode": "200"}},
        {"ResponseMetadata": {"HTTPStatusCode": True}},
    ],
)
def test_invalid_provider_responses(response):
    with pytest.raises(CompatibilityTestError):
        module.verify_response_status(response)


def test_valid_provider_response():
    module.verify_response_status(
        {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
        }
    )


def test_invalid_metadata_response():
    with pytest.raises(
        CompatibilityTestError,
        match="metadata is missing",
    ):
        module.verify_metadata(
            {},
            {"synthetic": "true"},
        )


def test_incorrect_metadata_response():
    with pytest.raises(
        CompatibilityTestError,
        match="metadata mismatch",
    ):
        module.verify_metadata(
            {"Metadata": {"synthetic": "false"}},
            {"synthetic": "true"},
        )
