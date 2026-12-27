"""Automated tests for persistent Supabase ingestion protection."""

import json
import os

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from threading import Barrier
from unittest.mock import Mock

import pytest

from supabase_integration import ingestion_ledger as ledger
from supabase_integration import controlled_ingestion as ingestion

# ============================================================
# TEST CONSTANTS
# ============================================================

TEST_RUN_ID = "20261227T120000123456Z_abcdef123456"

SECOND_RUN_ID = "20261227T130000123456Z_123456abcdef"

TEST_PILOT_ID = "historical-delhi-pm25-2026-12-15-12234778"

TEST_BUCKET = "air-quality-raw"


# ============================================================
# TEST FIXTURES
# ============================================================


@pytest.fixture(autouse=True)
def isolated_storage(tmp_path, monkeypatch):
    """Isolate every test from real persistent pilot storage."""

    ledger_directory = tmp_path / "supabase_ingestion_ledger"

    report_directory = tmp_path / "supabase_ingestion_reports"

    monkeypatch.setattr(
        ledger,
        "LEDGER_DIRECTORY",
        ledger_directory,
    )

    monkeypatch.setattr(
        ledger,
        "REPORT_DIRECTORY",
        report_directory,
    )

    return {
        "ledger_directory": ledger_directory,
        "report_directory": report_directory,
        "reservation_path": (ledger_directory / ledger.RESERVATION_FILENAME),
    }


@pytest.fixture(autouse=True)
def block_real_cloud_client(monkeypatch):
    """Prevent accidental real cloud client initialization."""

    blocked_client = Mock(
        side_effect=AssertionError("Real cloud client initialization is prohibited.")
    )

    monkeypatch.setattr(
        "boto3.client",
        blocked_client,
    )

    yield blocked_client

    blocked_client.assert_not_called()


@pytest.fixture
def valid_report():
    """Return a valid synthetic cloud execution report."""

    return {
        "run_id": TEST_RUN_ID,
        "provider": "supabase",
        "bucket": TEST_BUCKET,
        "status": "success",
        "mode": "controlled_cloud",
        "cloud_authorized": True,
        "production_enabled": False,
        "allow_overwrite": False,
        "cloud_integrity_verified": True,
        "persistent_quota_protection": True,
        "automatic_retry_performed": False,
        "automatic_reservation_release": False,
    }


# ============================================================
# RESERVATION BUILDER TESTS
# ============================================================


def test_reserved_budget():
    """Verify all persistent resource limits."""

    assert ledger.build_reserved_budget() == {
        "pilot_executions": 1,
        "upload_attempts": 1,
        "download_attempts": 1,
        "cloud_requests": 2,
        "upload_bytes": 100_000,
        "download_bytes": 100_001,
        "delete_requests": 0,
        "automatic_retries": 0,
    }


def test_reserved_budget_returns_independent_dictionary():
    """Changing one budget must not affect future budgets."""

    budget = ledger.build_reserved_budget()

    budget["cloud_requests"] = 999

    assert ledger.build_reserved_budget()["cloud_requests"] == 2


def test_valid_ledger_run_id():
    """Accept a correctly formatted run ID."""

    ledger.validate_ledger_run_id(TEST_RUN_ID)


@pytest.mark.parametrize(
    "invalid_run_id",
    [
        None,
        "",
        " ",
        123,
        True,
        [],
        {},
        "invalid-run-id",
        "../reservation",
        "../../outside",
        "/tmp/reservation",
        TEST_RUN_ID + "/extra",
        TEST_RUN_ID + "\n",
    ],
)
def test_invalid_ledger_run_id(invalid_run_id):
    """Reject malformed and unsafe run IDs."""

    with pytest.raises(ledger.LedgerValidationError):
        ledger.validate_ledger_run_id(invalid_run_id)


def test_build_pilot_reservation():
    """Verify the complete reservation structure."""

    reservation = ledger.build_pilot_reservation(
        run_id=TEST_RUN_ID,
    )

    assert reservation["schema_version"] == 1
    assert reservation["pilot_id"] == TEST_PILOT_ID
    assert reservation["run_id"] == TEST_RUN_ID
    assert reservation["provider"] == "supabase"
    assert reservation["bucket"] == TEST_BUCKET
    assert reservation["status"] == "reserved"

    assert reservation["reserved_budget"] == (ledger.build_reserved_budget())

    assert reservation["allow_overwrite"] is False
    assert reservation["production_enabled"] is False

    assert reservation["automatic_release_enabled"] is False


def test_reservation_timestamp():
    """Verify that reservation timestamps use UTC."""

    before = datetime.now(timezone.utc)

    reservation = ledger.build_pilot_reservation(
        run_id=TEST_RUN_ID,
    )

    after = datetime.now(timezone.utc)

    timestamp = datetime.fromisoformat(reservation["reserved_at"])

    assert timestamp.tzinfo is not None

    assert timestamp.utcoffset() == (before.utcoffset())

    assert before <= timestamp <= after


def test_reservation_is_json_serializable():
    """Ensure reservations support strict JSON serialization."""

    reservation = ledger.build_pilot_reservation(
        run_id=TEST_RUN_ID,
    )

    serialized = json.dumps(
        reservation,
        allow_nan=False,
    )

    restored = json.loads(serialized)

    assert restored == reservation


def test_reservation_builder_has_no_filesystem_side_effects(
    isolated_storage,
):
    """Building a reservation must not consume pilot quota."""

    ledger.build_pilot_reservation(
        run_id=TEST_RUN_ID,
    )

    assert not isolated_storage["ledger_directory"].exists()

    assert not isolated_storage["report_directory"].exists()

    assert not isolated_storage["reservation_path"].exists()


def test_invalid_reservation_has_no_filesystem_side_effects(
    isolated_storage,
):
    """Invalid reservation data must not create files."""

    with pytest.raises(ledger.LedgerValidationError):
        ledger.build_pilot_reservation(
            run_id="../invalid",
        )

    assert not isolated_storage["ledger_directory"].exists()

    assert not isolated_storage["report_directory"].exists()


def test_reservations_are_independent():
    """Reservations must not share mutable budget dictionaries."""

    first = ledger.build_pilot_reservation(
        run_id=TEST_RUN_ID,
    )

    second = ledger.build_pilot_reservation(
        run_id=SECOND_RUN_ID,
    )

    first["reserved_budget"]["cloud_requests"] = 999

    assert second["reserved_budget"]["cloud_requests"] == 2

    assert first["run_id"] == TEST_RUN_ID
    assert second["run_id"] == SECOND_RUN_ID


# ============================================================
# PERSISTENT BUDGET CONSISTENCY TESTS
# ============================================================


def test_valid_persistent_budget_consistency():
    """Matching safety limits must pass validation."""

    ingestion.validate_persistent_budget_consistency()


@pytest.mark.parametrize(
    ("constant", "invalid_value"),
    [
        ("MAX_PILOT_EXECUTIONS", 2),
        ("MAX_RESERVED_UPLOAD_ATTEMPTS", 2),
        ("MAX_RESERVED_DOWNLOAD_ATTEMPTS", 2),
        ("MAX_RESERVED_CLOUD_REQUESTS", 3),
        ("MAX_RESERVED_UPLOAD_BYTES", 100_001),
        ("MAX_RESERVED_DOWNLOAD_BYTES", 100_002),
        ("MAX_RESERVED_DELETE_REQUESTS", 1),
        ("MAX_RESERVED_AUTOMATIC_RETRIES", 1),
    ],
)
def test_persistent_budget_mismatch(
    monkeypatch,
    constant,
    invalid_value,
):
    """Reject disagreements in persistent resource limits."""

    monkeypatch.setattr(
        ledger,
        constant,
        invalid_value,
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.validate_persistent_budget_consistency()


@pytest.mark.parametrize(
    ("constant", "invalid_value"),
    [
        ("MAX_UPLOAD_ATTEMPTS", 2),
        ("MAX_DOWNLOAD_ATTEMPTS", 2),
        ("MAX_CLOUD_REQUESTS", 3),
        ("MAX_TOTAL_UPLOAD_BYTES", 100_001),
        ("MAX_TOTAL_DOWNLOAD_BYTES", 100_002),
        ("MAX_DELETE_REQUESTS", 1),
        ("MAX_AUTOMATIC_RETRIES", 1),
    ],
)
def test_in_memory_budget_mismatch(
    monkeypatch,
    constant,
    invalid_value,
):
    """Reject disagreements in in-memory resource limits."""

    monkeypatch.setattr(
        ingestion,
        constant,
        invalid_value,
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.validate_persistent_budget_consistency()


@pytest.mark.parametrize(
    "invalid_object_limit",
    [0, 2, 10],
)
def test_invalid_upload_object_limit(
    monkeypatch,
    invalid_object_limit,
):
    """The pilot must permit exactly one upload object."""

    monkeypatch.setattr(
        ingestion,
        "MAX_UPLOAD_OBJECTS",
        invalid_object_limit,
    )

    with pytest.raises(ingestion.IngestionSafetyError):
        ingestion.validate_persistent_budget_consistency()


def test_compressed_payload_exceeds_upload_budget(
    monkeypatch,
):
    """Reject a compressed payload limit above the upload budget."""

    monkeypatch.setattr(
        ingestion,
        "MAX_COMPRESSED_SIZE_BYTES",
        100_001,
    )

    with pytest.raises(
        ingestion.IngestionSafetyError,
        match="Compressed payload limit",
    ):
        ingestion.validate_persistent_budget_consistency()


def test_bounded_download_exceeds_download_budget(
    monkeypatch,
):
    """Reject a download limit that excludes the extra safety byte."""

    monkeypatch.setattr(
        ingestion,
        "MAX_TOTAL_DOWNLOAD_BYTES",
        100_000,
    )

    monkeypatch.setattr(
        ledger,
        "MAX_RESERVED_DOWNLOAD_BYTES",
        100_000,
    )

    with pytest.raises(
        ingestion.IngestionSafetyError,
        match="Bounded download limit",
    ):
        ingestion.validate_persistent_budget_consistency()


def test_persistent_bucket_mismatch(monkeypatch):
    """Reject a disagreement in destination buckets."""

    monkeypatch.setattr(
        ledger,
        "EXPECTED_BUCKET",
        "unauthorized-bucket",
    )

    with pytest.raises(
        ingestion.IngestionSafetyError,
        match="destination buckets",
    ):
        ingestion.validate_persistent_budget_consistency()


def test_persistent_pilot_identity_mismatch(monkeypatch):
    """Reject a disagreement in historical pilot identities."""

    monkeypatch.setattr(
        ledger,
        "PILOT_ID",
        "unauthorized-pilot",
    )

    with pytest.raises(
        ingestion.IngestionSafetyError,
        match="pilot identities",
    ):
        ingestion.validate_persistent_budget_consistency()


def test_budget_validation_has_no_filesystem_side_effects(
    isolated_storage,
):
    """Budget validation must not consume the pilot reservation."""

    ingestion.validate_persistent_budget_consistency()

    assert not isolated_storage["ledger_directory"].exists()

    assert not isolated_storage["report_directory"].exists()

    assert not isolated_storage["reservation_path"].exists()


# ============================================================
# EXCLUSIVE RESERVATION TESTS
# ============================================================


def test_reservation_path(isolated_storage):
    """Verify the fixed reservation destination."""

    assert ledger.get_reservation_path() == (isolated_storage["reservation_path"])


def test_initial_reservation_status(isolated_storage):
    """A fresh ledger must permit one pilot execution."""

    status = ledger.get_pilot_reservation_status()

    assert status["pilot_id"] == TEST_PILOT_ID
    assert status["reservation_exists"] is False
    assert status["maximum_pilot_executions"] == 1
    assert status["remaining_pilot_executions"] == 1
    assert status["automatic_release_enabled"] is False

    assert not isolated_storage["ledger_directory"].exists()


def test_successful_pilot_reservation(isolated_storage):
    """Persist the first reservation successfully."""

    reservation = ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    path = isolated_storage["reservation_path"]

    assert path.is_file()
    assert reservation["status"] == "reserved"
    assert reservation["run_id"] == TEST_RUN_ID

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored == reservation


def test_reservation_file_permissions(isolated_storage):
    """New reservation files must have restricted permissions."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    path = isolated_storage["reservation_path"]

    assert path.stat().st_mode & 0o777 == 0o600


def test_ledger_directory_permissions(isolated_storage):
    """New ledger directories must have restricted permissions."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    directory = isolated_storage["ledger_directory"]

    assert directory.stat().st_mode & 0o777 == 0o700


def test_status_after_reservation(isolated_storage):
    """A persisted reservation must exhaust the pilot quota."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    status = ledger.get_pilot_reservation_status()

    assert status["reservation_exists"] is True
    assert status["remaining_pilot_executions"] == 0
    assert status["automatic_release_enabled"] is False


@pytest.mark.parametrize(
    "second_run_id",
    [
        TEST_RUN_ID,
        SECOND_RUN_ID,
    ],
)
def test_duplicate_reservation_is_blocked(
    isolated_storage,
    second_run_id,
):
    """Block repeated reservations without overwriting."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    path = isolated_storage["reservation_path"]

    original_content = path.read_bytes()

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=second_run_id,
        )

    assert path.read_bytes() == original_content

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0


@pytest.mark.parametrize(
    "existing_content",
    [
        b"",
        b"invalid-json",
        b'{"status":',
        b"null",
        b"{}",
        b'{"status": "failed"}',
        b'{"status": "success"}',
    ],
)
def test_existing_reservation_content_blocks_execution(
    isolated_storage,
    existing_content,
):
    """Any existing reservation file must block execution."""

    directory = isolated_storage["ledger_directory"]
    path = isolated_storage["reservation_path"]

    directory.mkdir(parents=True)

    path.write_bytes(existing_content)

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=TEST_RUN_ID,
        )

    assert path.read_bytes() == existing_content

    status = ledger.get_pilot_reservation_status()

    assert status["reservation_exists"] is True
    assert status["remaining_pilot_executions"] == 0


def test_reservation_does_not_create_report_directory(
    isolated_storage,
):
    """Reservation and execution report storage are independent."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    assert isolated_storage["reservation_path"].exists()

    assert not isolated_storage["report_directory"].exists()


def test_reservation_status_does_not_modify_file(
    isolated_storage,
):
    """Inspecting quota status must not modify the reservation."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    path = isolated_storage["reservation_path"]

    original_content = path.read_bytes()
    original_modified_time = path.stat().st_mtime_ns

    for _ in range(5):
        ledger.get_pilot_reservation_status()

    assert path.read_bytes() == original_content

    assert path.stat().st_mtime_ns == original_modified_time


def test_invalid_run_id_does_not_consume_reservation(
    isolated_storage,
):
    """Invalid input must not consume the one-time quota."""

    with pytest.raises(ledger.LedgerValidationError):
        ledger.reserve_pilot_execution(
            run_id="../invalid",
        )

    assert not isolated_storage["reservation_path"].exists()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 1


# ============================================================
# CONCURRENT RESERVATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "worker_count",
    [2, 5, 10, 20],
)
def test_concurrent_reservations_allow_only_one_winner(
    isolated_storage,
    worker_count,
):
    """Concurrent workers must not consume multiple reservations."""

    barrier = Barrier(worker_count)

    def attempt_reservation(worker_id):
        run_id = f"20261227T120000123456Z_{worker_id:012x}"

        barrier.wait(timeout=10)

        try:
            reservation = ledger.reserve_pilot_execution(
                run_id=run_id,
            )

        except ledger.PilotAlreadyReservedError:
            return {
                "status": "blocked",
                "run_id": run_id,
            }

        return {
            "status": "reserved",
            "run_id": run_id,
            "reservation": reservation,
        }

    with ThreadPoolExecutor(
        max_workers=worker_count,
    ) as executor:
        results = list(
            executor.map(
                attempt_reservation,
                range(worker_count),
            )
        )

    winners = [result for result in results if result["status"] == "reserved"]

    blocked = [result for result in results if result["status"] == "blocked"]

    assert len(winners) == 1

    assert len(blocked) == worker_count - 1

    path = isolated_storage["reservation_path"]

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored == winners[0]["reservation"]

    assert stored["run_id"] == winners[0]["run_id"]

    status = ledger.get_pilot_reservation_status()

    assert status["reservation_exists"] is True

    assert status["remaining_pilot_executions"] == 0


def test_concurrent_reservations_with_existing_marker(
    isolated_storage,
):
    """An existing reservation must block every concurrent worker."""

    ledger.reserve_pilot_execution(
        run_id=TEST_RUN_ID,
    )

    path = isolated_storage["reservation_path"]

    original_content = path.read_bytes()

    worker_count = 10

    barrier = Barrier(worker_count)

    def attempt_reservation(worker_id):
        run_id = f"20261227T130000123456Z_{worker_id:012x}"

        barrier.wait(timeout=10)

        try:
            ledger.reserve_pilot_execution(
                run_id=run_id,
            )

        except ledger.PilotAlreadyReservedError:
            return "blocked"

        return "unexpected_success"

    with ThreadPoolExecutor(
        max_workers=worker_count,
    ) as executor:
        results = list(
            executor.map(
                attempt_reservation,
                range(worker_count),
            )
        )

    assert results == ["blocked"] * worker_count

    assert path.read_bytes() == original_content


# ============================================================
# FILESYSTEM AND PERSISTENCE FAILURE TESTS
# ============================================================


def test_ledger_directory_is_regular_file(
    isolated_storage,
):
    """Reject a regular file at the ledger directory path."""

    directory = isolated_storage["ledger_directory"]

    directory.write_text(
        "unexpected file",
        encoding="utf-8",
    )

    with pytest.raises(ledger.LedgerPersistenceError):
        ledger.reserve_pilot_execution(
            run_id=TEST_RUN_ID,
        )

    assert directory.read_text(encoding="utf-8") == "unexpected file"


def test_ledger_directory_is_symbolic_link(
    isolated_storage,
    tmp_path,
):
    """Reject symbolic links at the ledger directory path."""

    target = tmp_path / "external_directory"
    target.mkdir()

    directory = isolated_storage["ledger_directory"]

    directory.symlink_to(
        target,
        target_is_directory=True,
    )

    with pytest.raises(ledger.LedgerPersistenceError):
        ledger.reserve_pilot_execution(
            run_id=TEST_RUN_ID,
        )

    assert list(target.iterdir()) == []


def test_reservation_marker_is_symbolic_link(
    isolated_storage,
    tmp_path,
):
    """An existing symbolic link must block reservation."""

    target = tmp_path / "external_file"

    target.write_bytes(b"protected content")

    directory = isolated_storage["ledger_directory"]
    directory.mkdir()

    path = isolated_storage["reservation_path"]
    path.symlink_to(target)

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=TEST_RUN_ID,
        )

    assert target.read_bytes() == b"protected content"

    assert path.is_symlink()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0


def test_dangling_reservation_symbolic_link(
    isolated_storage,
    tmp_path,
):
    """A dangling symbolic link must also consume the quota."""

    target = tmp_path / "missing_target"

    directory = isolated_storage["ledger_directory"]
    directory.mkdir()

    path = isolated_storage["reservation_path"]
    path.symlink_to(target)

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=TEST_RUN_ID,
        )

    assert not target.exists()

    assert path.is_symlink()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0


def test_reservation_marker_is_directory(
    isolated_storage,
):
    """A directory at the reservation path must block execution."""

    path = isolated_storage["reservation_path"]

    path.mkdir(parents=True)

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=TEST_RUN_ID,
        )

    assert path.is_dir()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0


def test_reservation_permission_failure(
    isolated_storage,
    monkeypatch,
):
    """Permission failures must prevent reservation."""

    directory = isolated_storage["ledger_directory"]
    directory.mkdir()

    with monkeypatch.context() as patch:
        patch.setattr(
            ledger.os,
            "open",
            Mock(side_effect=PermissionError("Synthetic permission failure")),
        )

        with pytest.raises(ledger.LedgerPersistenceError):
            ledger.reserve_pilot_execution(
                run_id=TEST_RUN_ID,
            )

    assert not isolated_storage["reservation_path"].exists()


def test_reservation_file_sync_failure(
    isolated_storage,
    monkeypatch,
):
    """A failed file synchronization must retain the marker."""

    directory = isolated_storage["ledger_directory"]
    directory.mkdir()

    with monkeypatch.context() as patch:
        patch.setattr(
            ledger.os,
            "fsync",
            Mock(side_effect=OSError("Synthetic disk synchronization failure")),
        )

        with pytest.raises(ledger.LedgerPersistenceError):
            ledger.reserve_pilot_execution(
                run_id=TEST_RUN_ID,
            )

    path = isolated_storage["reservation_path"]

    assert path.exists()

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=SECOND_RUN_ID,
        )

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 0


def test_reservation_directory_sync_failure(
    isolated_storage,
    monkeypatch,
):
    """A failed directory synchronization must retain the marker."""

    directory = isolated_storage["ledger_directory"]
    directory.mkdir()

    with monkeypatch.context() as patch:
        patch.setattr(
            ledger,
            "_sync_directory",
            Mock(side_effect=OSError("Synthetic directory synchronization failure")),
        )

        with pytest.raises(ledger.LedgerPersistenceError):
            ledger.reserve_pilot_execution(
                run_id=TEST_RUN_ID,
            )

    assert isolated_storage["reservation_path"].exists()

    with pytest.raises(ledger.PilotAlreadyReservedError):
        ledger.reserve_pilot_execution(
            run_id=SECOND_RUN_ID,
        )


def test_reservation_status_permission_failure(
    isolated_storage,
    monkeypatch,
):
    """An unreadable reservation status must fail safely."""

    with monkeypatch.context() as patch:
        patch.setattr(
            Path,
            "lstat",
            Mock(side_effect=PermissionError("Synthetic status permission failure")),
        )

        with pytest.raises(ledger.LedgerPersistenceError):
            ledger.get_pilot_reservation_status()


@pytest.mark.parametrize(
    "invalid_record",
    [
        None,
        [],
        "invalid",
        123,
        {"value": float("nan")},
        {"value": float("inf")},
        {"value": float("-inf")},
        {"value": object()},
    ],
)
def test_invalid_record_serialization(
    isolated_storage,
    invalid_record,
):
    """Reject invalid JSON records before creating files."""

    with pytest.raises(ledger.LedgerValidationError):
        ledger._write_exclusive_json(
            path=isolated_storage["reservation_path"],
            record=invalid_record,
        )

    assert not isolated_storage["ledger_directory"].exists()

    assert not isolated_storage["reservation_path"].exists()


# ============================================================
# EXECUTION REPORT VALIDATION TESTS
# ============================================================


def test_save_successful_ingestion_report(
    isolated_storage,
    valid_report,
):
    """Persist a valid successful ingestion report."""

    path = ledger.save_ingestion_report(valid_report)

    expected_path = isolated_storage["report_directory"] / f"{TEST_RUN_ID}.json"

    assert path == expected_path
    assert path.is_file()

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored == valid_report


def test_save_failed_ingestion_report(
    isolated_storage,
    valid_report,
):
    """Failed executions must also produce audit reports."""

    valid_report.update(
        status="failed",
        failed_stage="upload",
        error_type="IngestionProviderError",
        cloud_integrity_verified=False,
    )

    path = ledger.save_ingestion_report(valid_report)

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored == valid_report
    assert stored["status"] == "failed"
    assert stored["failed_stage"] == "upload"
    assert stored["cloud_integrity_verified"] is False


def test_report_file_permissions(
    valid_report,
):
    """Execution reports must have restricted permissions."""

    path = ledger.save_ingestion_report(valid_report)

    assert path.stat().st_mode & 0o777 == 0o600


def test_report_directory_permissions(
    isolated_storage,
    valid_report,
):
    """The report directory must have restricted permissions."""

    ledger.save_ingestion_report(valid_report)

    directory = isolated_storage["report_directory"]

    assert directory.stat().st_mode & 0o777 == 0o700


@pytest.mark.parametrize(
    "invalid_report",
    [
        None,
        [],
        "invalid",
        123,
        True,
    ],
)
def test_invalid_report_type(
    isolated_storage,
    invalid_report,
):
    """Reject reports that are not dictionaries."""

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(invalid_report)

    assert not isolated_storage["report_directory"].exists()


@pytest.mark.parametrize(
    ("field", "invalid_value"),
    [
        ("run_id", None),
        ("run_id", ""),
        ("run_id", "../outside"),
        ("run_id", "/tmp/report"),
        ("run_id", TEST_RUN_ID + "\n"),
        ("provider", None),
        ("provider", "aws"),
        ("bucket", None),
        ("bucket", "unauthorized-bucket"),
        ("status", None),
        ("status", "dry_run"),
        ("status", "pending"),
        ("status", "reserved"),
        ("status", []),
        ("mode", None),
        ("mode", "local"),
        ("mode", "production"),
        ("cloud_authorized", False),
        ("cloud_authorized", None),
        ("cloud_authorized", 1),
        ("cloud_authorized", "true"),
        ("production_enabled", True),
        ("production_enabled", None),
        ("production_enabled", 0),
        ("allow_overwrite", True),
        ("allow_overwrite", None),
        ("allow_overwrite", 0),
        ("cloud_integrity_verified", False),
        ("cloud_integrity_verified", None),
        ("cloud_integrity_verified", 1),
        ("cloud_integrity_verified", "true"),
    ],
)
def test_invalid_report_field(
    isolated_storage,
    valid_report,
    field,
    invalid_value,
):
    """Reject invalid or unsafe execution report fields."""

    valid_report[field] = invalid_value

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert not isolated_storage["report_directory"].exists()


@pytest.mark.parametrize(
    "missing_field",
    [
        "run_id",
        "provider",
        "bucket",
        "status",
        "mode",
        "cloud_authorized",
        "production_enabled",
        "allow_overwrite",
        "cloud_integrity_verified",
    ],
)
def test_missing_required_report_field(
    isolated_storage,
    valid_report,
    missing_field,
):
    """Reject incomplete successful execution reports."""

    del valid_report[missing_field]

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert not isolated_storage["report_directory"].exists()


@pytest.mark.parametrize(
    "invalid_value",
    [
        float("nan"),
        float("inf"),
        float("-inf"),
        object(),
    ],
)
def test_report_serialization_failure(
    isolated_storage,
    valid_report,
    invalid_value,
):
    """Reject reports containing non-serializable values."""

    valid_report["unexpected_value"] = invalid_value

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert not isolated_storage["report_directory"].exists()


def test_report_writer_does_not_modify_input(
    valid_report,
):
    """Report persistence must not mutate the supplied report."""

    original = valid_report.copy()

    ledger.save_ingestion_report(valid_report)

    assert valid_report == original


def test_report_writer_does_not_consume_reservation(
    isolated_storage,
    valid_report,
):
    """Report persistence must not independently reserve quota."""

    ledger.save_ingestion_report(valid_report)

    assert not isolated_storage["reservation_path"].exists()

    assert ledger.get_pilot_reservation_status()["remaining_pilot_executions"] == 1


# ============================================================
# REPORT OVERWRITE PREVENTION TESTS
# ============================================================


def test_duplicate_report_is_blocked(valid_report):
    """Reject a second report for the same run ID."""

    path = ledger.save_ingestion_report(valid_report)

    original_content = path.read_bytes()

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert path.read_bytes() == original_content


def test_modified_report_cannot_overwrite_original(
    valid_report,
):
    """A modified report must not replace an existing report."""

    path = ledger.save_ingestion_report(valid_report)

    original_content = path.read_bytes()

    modified_report = valid_report.copy()

    modified_report.update(
        status="failed",
        cloud_integrity_verified=False,
        failed_stage="upload",
    )

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(modified_report)

    assert path.read_bytes() == original_content


def test_different_run_ids_have_independent_reports(
    valid_report,
):
    """Different run IDs must produce independent report files."""

    first_path = ledger.save_ingestion_report(valid_report)

    first_content = first_path.read_bytes()

    second_report = valid_report.copy()
    second_report["run_id"] = SECOND_RUN_ID

    second_path = ledger.save_ingestion_report(
        second_report,
    )

    assert first_path != second_path

    assert first_path.read_bytes() == first_content

    assert json.loads(second_path.read_text(encoding="utf-8")) == second_report


@pytest.mark.parametrize(
    "existing_content",
    [
        b"",
        b"invalid-json",
        b'{"status":',
        b"{}",
    ],
)
def test_existing_report_content_blocks_overwrite(
    isolated_storage,
    valid_report,
    existing_content,
):
    """Even damaged reports must never be overwritten."""

    directory = isolated_storage["report_directory"]
    directory.mkdir()

    path = directory / f"{TEST_RUN_ID}.json"

    path.write_bytes(existing_content)

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert path.read_bytes() == existing_content


def test_report_symbolic_link_blocks_overwrite(
    isolated_storage,
    valid_report,
    tmp_path,
):
    """Reject symbolic links at the report destination."""

    target = tmp_path / "protected_report.json"

    target.write_bytes(b"protected content")

    directory = isolated_storage["report_directory"]
    directory.mkdir()

    path = directory / f"{TEST_RUN_ID}.json"

    path.symlink_to(target)

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert path.is_symlink()

    assert target.read_bytes() == b"protected content"


def test_report_directory_is_symbolic_link(
    isolated_storage,
    valid_report,
    tmp_path,
):
    """Reject symbolic links at the report directory path."""

    target = tmp_path / "external_reports"
    target.mkdir()

    directory = isolated_storage["report_directory"]

    directory.symlink_to(
        target,
        target_is_directory=True,
    )

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert list(target.iterdir()) == []


def test_report_permission_failure(
    isolated_storage,
    valid_report,
    monkeypatch,
):
    """Report permission failures must be handled safely."""

    directory = isolated_storage["report_directory"]
    directory.mkdir()

    with monkeypatch.context() as patch:
        patch.setattr(
            ledger.os,
            "open",
            Mock(side_effect=PermissionError("Synthetic report permission failure")),
        )

        with pytest.raises(ledger.IngestionReportError):
            ledger.save_ingestion_report(valid_report)

    assert list(directory.iterdir()) == []


def test_report_sync_failure_prevents_overwrite(
    isolated_storage,
    valid_report,
    monkeypatch,
):
    """Retain an incomplete report after synchronization failure."""

    directory = isolated_storage["report_directory"]
    directory.mkdir()

    with monkeypatch.context() as patch:
        patch.setattr(
            ledger.os,
            "fsync",
            Mock(side_effect=OSError("Synthetic report synchronization failure")),
        )

        with pytest.raises(ledger.IngestionReportError):
            ledger.save_ingestion_report(valid_report)

    path = directory / f"{TEST_RUN_ID}.json"

    assert path.exists()

    original_content = path.read_bytes()

    with pytest.raises(ledger.IngestionReportError):
        ledger.save_ingestion_report(valid_report)

    assert path.read_bytes() == original_content


@pytest.mark.parametrize(
    "worker_count",
    [2, 5, 10],
)
def test_concurrent_report_writes_allow_one_winner(
    isolated_storage,
    valid_report,
    worker_count,
):
    """Only one concurrent writer may persist a report."""

    barrier = Barrier(worker_count)

    def attempt_report_write(worker_id):
        report = valid_report.copy()

        report["worker_id"] = worker_id

        barrier.wait(timeout=10)

        try:
            path = ledger.save_ingestion_report(report)

        except ledger.IngestionReportError:
            return {
                "status": "blocked",
                "worker_id": worker_id,
            }

        return {
            "status": "saved",
            "worker_id": worker_id,
            "path": path,
            "report": report,
        }

    with ThreadPoolExecutor(
        max_workers=worker_count,
    ) as executor:
        results = list(
            executor.map(
                attempt_report_write,
                range(worker_count),
            )
        )

    winners = [result for result in results if result["status"] == "saved"]

    blocked = [result for result in results if result["status"] == "blocked"]

    assert len(winners) == 1

    assert len(blocked) == worker_count - 1

    path = winners[0]["path"]

    stored = json.loads(path.read_text(encoding="utf-8"))

    assert stored == winners[0]["report"]

    assert len(list(isolated_storage["report_directory"].iterdir())) == 1
