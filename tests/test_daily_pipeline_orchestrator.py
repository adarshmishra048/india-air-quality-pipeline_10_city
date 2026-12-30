import io
import json
import os
import unittest

from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import requests
from openaq_request_budget import (
    METADATA_STAGE,
    MEASUREMENT_STAGE,
    RequestAuthorizationError,
    RequestBudgetExceeded,
)

from openaq_request_ledger import OpenAQRequestLedger, RequestLedgerError

import daily_pipeline_orchestrator as daily


class DailyPipelineTests(unittest.TestCase):

    def setUp(self):
        network = patch.object(
            requests.Session, "send", side_effect=AssertionError("HTTP forbidden")
        )
        network.start()
        self.addCleanup(network.stop)

        # Supply an isolated synthetic credential for offline tests.
        # Restore the original environment after each test.
        credential = patch.dict(
            os.environ,
            {"OPENAQ_API_KEY": "synthetic-offline-test"},
        )
        credential.start()
        self.addCleanup(credential.stop)
        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.ledger_path = self.root / "usage.sqlite3"

        self.registry_dir = self.root / "registry"
        self.refreshed_registry = self.root / "refreshed_registry"

        self.live_run_dir = self.root / "live_runs"
        self.daily_run_dir = self.root / "daily_runs"
        self.extraction_dir = self.root / "extraction_manifests"
        self.extraction_dir.mkdir()
        self.extraction_manifest_path = self.extraction_dir / "extraction_fixture.json"

        self.extraction_date = "2026-12-18"

        self.identities = {
            (
                city,
                index,
                index + 1000,
                daily.PARAMETER,
                daily.UNIT,
            )
            for index, city in enumerate(
                sorted(daily.EXPECTED_CITIES),
                start=1,
            )
        }

        self.live_manifest_path = self.live_run_dir / "live_fixture.json"

        self.live_manifest = {
            "run_id": "live_fixture",
            "status": "success",
            "date_utc": self.extraction_date,
            "api_requests_made": 10,
            "request_budget_protected": True,
            "request_budget_reconciled": True,
            "extraction_manifest": str(self.extraction_manifest_path),
            "silver_file": str(self.root / "silver.json"),
            "gold_file": str(self.root / "gold.json"),
            "summary": {
                "bronze_records": 100,
                "silver_records": 100,
                "accepted_silver_records": 100,
                "excluded_silver_records": 0,
                "gold_daily_summaries": 10,
            },
        }

        self.refresh_manifest = {
            "manifest": {
                "metadata_refresh_run_id": "refresh_fixture",
                "api_requests_made": 10,
                "request_budget_protected": True,
                "request_budget_reconciled": True,
            }
        }

        # Suppress normal pipeline console output.

        output = redirect_stdout(io.StringIO())
        output.__enter__()

        self.addCleanup(
            output.__exit__,
            None,
            None,
            None,
        )

        # Mock external pipeline dependencies.

        self.mock_identities = self.start_patch(
            "get_registry_identities",
            return_value=self.identities,
        )

        self.mock_find = self.start_patch(
            "find_successful_run",
            return_value=None,
        )

        self.mock_extraction_guard = self.start_patch(
            "ensure_no_unresolved_extractions",
            return_value={
                "matching_count": 0,
                "protected_count": 0,
                "unresolved_count": 0,
                "recovery_required": False,
            },
        )

        self.mock_refresh = self.start_patch(
            "refresh_registry",
            side_effect=self.reserve_metadata,
        )

        self.mock_load = self.start_patch(
            "load_registries",
            return_value=self.refresh_manifest,
        )

        self.mock_live = self.start_patch(
            "run_live_pipeline",
            side_effect=self.reserve_measurements,
        )

        self.mock_validate = self.start_patch(
            "validate_successful_run",
            return_value=self.live_manifest,
        )

    def start_patch(self, name, **kwargs):
        patcher = patch.object(
            daily,
            name,
            **kwargs,
        )

        mocked = patcher.start()

        self.addCleanup(patcher.stop)

        return mocked

    def reserve_metadata(self, *args, request_budget, **kwargs):
        self.budget = request_budget
        for _ in range(10):
            request_budget.reserve(METADATA_STAGE)
        return self.refreshed_registry

    def reserve_measurements(self, *args, request_budget, **kwargs):
        self.assertIs(request_budget, self.budget)
        for _ in range(10):
            request_budget.reserve(MEASUREMENT_STAGE)
        return self.live_manifest_path

    def run_pipeline(self, execute=False, authorize=None, initialize_ledger=True):
        if execute and initialize_ledger and not self.ledger_path.exists():
            OpenAQRequestLedger.initialize(self.ledger_path)
        return daily.run_daily_pipeline(
            registry_dir=self.registry_dir,
            extraction_date=self.extraction_date,
            min_coverage=75,
            execute=execute,
            authorize_openaq=execute if authorize is None else authorize,
            live_run_dir=self.live_run_dir,
            daily_run_dir=self.daily_run_dir,
            extraction_dir=self.extraction_dir,
            lock_path=self.root / "daily_pipeline.lock",
            request_ledger_path=self.ledger_path,
        )

    def create_live_fixture(self):
        self.live_run_dir.mkdir(
            parents=True,
            exist_ok=True,
        )

        self.live_manifest_path.write_text(
            json.dumps(self.live_manifest),
            encoding="utf-8",
        )

    def read_daily_manifest(self):
        paths = list(self.daily_run_dir.glob("*.json"))

        self.assertEqual(len(paths), 1)

        return json.loads(paths[0].read_text(encoding="utf-8"))

    # ========================================================
    # DATE VALIDATION
    # ========================================================

    def test_default_previous_utc_date(self):
        expected = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()

        self.assertEqual(
            daily.resolve_extraction_date(),
            expected,
        )

    def test_explicit_completed_date(self):
        self.assertEqual(
            daily.resolve_extraction_date("2026-12-18"),
            "2026-12-18",
        )

    def test_current_date_rejected(self):
        today = datetime.now(timezone.utc).date().isoformat()

        with self.assertRaises(daily.DailyPipelineError):
            daily.resolve_extraction_date(today)

    def test_future_date_rejected(self):
        future = (datetime.now(timezone.utc).date() + timedelta(days=1)).isoformat()

        with self.assertRaises(daily.DailyPipelineError):
            daily.resolve_extraction_date(future)

    def test_invalid_date_format(self):
        for value in (
            "18-12-2026",
            "20261218",
            "2026-02-30",
            "invalid",
        ):
            with self.subTest(value=value):
                with self.assertRaises(daily.DailyPipelineError):
                    daily.resolve_extraction_date(value)

    # ========================================================
    # COVERAGE VALIDATION
    # ========================================================

    def test_valid_coverage_threshold(self):
        for value in (0.1, 50, 75, 100):
            with self.subTest(value=value):
                self.assertEqual(
                    daily.validate_coverage_threshold(value),
                    float(value),
                )

    def test_invalid_coverage_threshold(self):
        for value in (
            0,
            -1,
            101,
            float("nan"),
            float("inf"),
            True,
            None,
            "invalid",
        ):
            with self.subTest(value=value):
                with self.assertRaises(daily.DailyPipelineError):
                    daily.validate_coverage_threshold(value)

    # ========================================================
    # DRY RUN AND DUPLICATE PREVENTION
    # ========================================================

    def test_dry_run_no_api_or_data_writes(self):
        result = self.run_pipeline(execute=False)

        self.assertEqual(
            result["status"],
            "dry_run",
        )

        self.assertEqual(
            result["api_requests_made"],
            0,
        )

        self.assertIsNone(result["daily_run_manifest"])

        self.mock_refresh.assert_not_called()
        self.mock_live.assert_not_called()
        self.mock_validate.assert_not_called()
        self.mock_extraction_guard.assert_called_once_with(
            extraction_date=self.extraction_date,
            extraction_dir=self.extraction_dir,
            validated_extraction_manifest=None,
            parameter=daily.PARAMETER,
        )

        self.assertFalse(self.daily_run_dir.exists())
        self.assertFalse(self.ledger_path.exists())

    def test_existing_successful_run_skipped(self):
        self.mock_find.return_value = (
            self.live_manifest_path,
            self.live_manifest,
        )

        result = self.run_pipeline(execute=True)

        self.assertEqual(
            result["status"],
            "skipped",
        )

        self.assertEqual(
            result["reason"],
            "already_processed",
        )

        self.assertEqual(
            result["api_requests_made"],
            0,
        )

        self.mock_refresh.assert_not_called()
        self.mock_live.assert_not_called()

        self.mock_extraction_guard.assert_called_once_with(
            extraction_date=self.extraction_date,
            extraction_dir=self.extraction_dir,
            validated_extraction_manifest=str(self.extraction_manifest_path),
            parameter=daily.PARAMETER,
        )

        self.assertFalse(self.daily_run_dir.exists())

    def test_corrupted_existing_run_stops_execution(self):
        self.mock_find.side_effect = daily.DailyPipelineError(
            "File integrity validation failed."
        )

        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)

        self.mock_refresh.assert_not_called()
        self.mock_live.assert_not_called()

        self.assertFalse(self.daily_run_dir.exists())

    # ========================================================
    # SUCCESSFUL DAILY EXECUTION
    # ========================================================

    def test_successful_daily_execution(self):
        self.create_live_fixture()

        result = self.run_pipeline(execute=True)

        self.assertEqual(
            result["status"],
            "success",
        )

        self.assertEqual(
            result["metadata_refresh_api_requests"],
            10,
        )

        self.assertEqual(
            result["extraction_api_requests"],
            10,
        )

        self.assertEqual(
            result["api_requests_made"],
            20,
        )

        self.assertFalse(result["production_approved"])

        self.mock_refresh.assert_called_once_with(
            self.registry_dir,
            execute=True,
            request_budget=self.budget,
        )

        self.mock_live.assert_called_once_with(
            registry_dir=self.refreshed_registry,
            extraction_date=self.extraction_date,
            min_coverage=75.0,
            execute=True,
            run_dir=self.live_run_dir,
            request_budget=self.budget,
        )

        self.mock_validate.assert_called_once_with(
            manifest_path=self.live_manifest_path,
            extraction_date=self.extraction_date,
            expected_identities=self.identities,
            min_coverage=75.0,
        )

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "success",
        )

        self.assertIsNotNone(manifest["completed_at"])

        for stage in manifest["stages"].values():
            self.assertEqual(
                stage["status"],
                "success",
            )

    # ========================================================
    # FAILURE HANDLING
    # ========================================================

    def test_refresh_failure_stops_live_pipeline(self):
        self.mock_refresh.side_effect = RuntimeError("Metadata refresh failed.")

        with self.assertRaises(RuntimeError):
            self.run_pipeline(execute=True)

        self.mock_live.assert_not_called()
        self.mock_validate.assert_not_called()

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "failed",
        )

        self.assertEqual(
            manifest["stages"]["metadata_refresh"]["status"],
            "failed",
        )

        self.assertEqual(
            manifest["stages"]["live_pipeline"]["status"],
            "pending",
        )

        self.assertEqual(manifest["api_requests_made"], 0)

    def test_refresh_returns_no_registry(self):
        self.mock_refresh.side_effect = lambda *args, **kwargs: None

        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)

        self.mock_live.assert_not_called()

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "failed",
        )

    def test_changed_sensor_identities_rejected(self):
        changed = set(self.identities)
        changed.pop()

        self.mock_identities.side_effect = [
            self.identities,
            changed,
        ]

        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)

        self.mock_live.assert_not_called()

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "failed",
        )

        self.assertEqual(
            manifest["stages"]["metadata_refresh"]["status"],
            "failed",
        )

    def test_live_pipeline_failure(self):
        self.mock_live.side_effect = RuntimeError("Extraction failed.")

        with self.assertRaises(RuntimeError):
            self.run_pipeline(execute=True)

        self.mock_validate.assert_not_called()

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "failed",
        )

        self.assertEqual(
            manifest["stages"]["metadata_refresh"]["status"],
            "success",
        )

        self.assertEqual(
            manifest["stages"]["live_pipeline"]["status"],
            "failed",
        )

        self.assertEqual(
            manifest["metadata_refresh_api_requests"],
            10,
        )

        self.assertEqual(manifest["api_requests_made"], 10)

    def test_artifact_validation_failure(self):
        self.create_live_fixture()

        self.mock_validate.side_effect = daily.DailyPipelineError(
            "Gold file integrity validation failed."
        )

        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "failed",
        )

        self.assertEqual(
            manifest["stages"]["artifact_validation"]["status"],
            "failed",
        )

        self.assertEqual(
            manifest["api_requests_made"],
            20,
        )

        self.assertEqual(
            manifest["live_run_manifest"],
            str(self.live_manifest_path),
        )

    def test_keyboard_interrupt_recorded(self):
        self.mock_refresh.side_effect = KeyboardInterrupt()

        with self.assertRaises(KeyboardInterrupt):
            self.run_pipeline(execute=True)

        manifest = self.read_daily_manifest()

        self.assertEqual(
            manifest["status"],
            "interrupted",
        )

        self.assertEqual(
            manifest["stages"]["metadata_refresh"]["status"],
            "interrupted",
        )

        self.assertIsNotNone(manifest["completed_at"])

        self.mock_live.assert_not_called()

    def test_explicit_authorization_required(self):
        for value in (False, 1, "true"):
            with self.subTest(value=value):
                with self.assertRaises(RequestAuthorizationError):
                    self.run_pipeline(execute=True, authorize=value)
        self.mock_refresh.assert_not_called()
        self.assertFalse(self.daily_run_dir.exists())

    def test_success_revokes_shared_budget(self):
        self.create_live_fixture()
        result = self.run_pipeline(execute=True)
        self.assertTrue(result["request_budget_reconciled"])
        self.assertFalse(self.budget.snapshot()["authorized"])
        self.assertEqual(
            result["request_budget_usage"]["after"], self.budget.snapshot()
        )
        with self.assertRaises(RequestAuthorizationError):
            self.budget.reserve(MEASUREMENT_STAGE)

    def test_metadata_mismatch_blocks_live(self):
        self.refresh_manifest["manifest"]["api_requests_made"] = 11
        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)
        self.mock_live.assert_not_called()
        report = self.read_daily_manifest()
        self.assertEqual(report["api_requests_made"], 10)
        self.assertFalse(report["request_budget_reconciled"])
        self.assertFalse(self.budget.snapshot()["authorized"])

    def test_measurement_mismatch_blocks_validation(self):
        self.live_manifest["api_requests_made"] = 11
        self.create_live_fixture()
        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)
        self.mock_validate.assert_not_called()
        report = self.read_daily_manifest()
        self.assertEqual(report["api_requests_made"], 20)
        self.assertFalse(report["request_budget_reconciled"])
        self.assertFalse(self.budget.snapshot()["authorized"])

    def test_metadata_exhaustion_preserves_reservations(self):
        def exhaust(*args, request_budget, **kwargs):
            self.budget = request_budget
            for _ in range(21):
                request_budget.reserve(METADATA_STAGE)

        self.mock_refresh.side_effect = exhaust
        with self.assertRaises(RequestBudgetExceeded):
            self.run_pipeline(execute=True)
        self.mock_live.assert_not_called()
        self.assertEqual(self.read_daily_manifest()["api_requests_made"], 20)
        self.assertFalse(self.budget.snapshot()["authorized"])

    def test_interruption_after_reservation(self):
        def interrupt(*args, request_budget, **kwargs):
            self.budget = request_budget
            request_budget.reserve(METADATA_STAGE)
            raise KeyboardInterrupt()

        self.mock_refresh.side_effect = interrupt
        with self.assertRaises(KeyboardInterrupt):
            self.run_pipeline(execute=True)
        report = self.read_daily_manifest()
        self.assertEqual(report["status"], "interrupted")
        self.assertEqual(report["api_requests_made"], 1)
        self.assertFalse(self.budget.snapshot()["authorized"])

    # ========================================================
    # FILE INTEGRITY AND MANIFEST STORAGE
    # ========================================================

    def test_missing_ledger_blocks_execution(self):
        with self.assertRaises(RequestLedgerError):
            self.run_pipeline(execute=True, initialize_ledger=False)
        self.assertFalse(self.ledger_path.exists())
        self.mock_refresh.assert_not_called()
        self.mock_live.assert_not_called()
        self.assertFalse(self.daily_run_dir.exists())

    def test_corrupt_ledger_blocks_execution(self):
        self.ledger_path.write_bytes(b"not a database")
        with self.assertRaises(RequestLedgerError):
            self.run_pipeline(execute=True)
        self.mock_refresh.assert_not_called()
        self.mock_live.assert_not_called()

    def test_insufficient_cumulative_allowance(self):
        OpenAQRequestLedger.initialize(self.ledger_path)
        ledger = OpenAQRequestLedger(self.ledger_path, authorized=True)
        for _ in range(31):
            ledger.reserve(METADATA_STAGE)
        with self.assertRaises(daily.DailyPipelineError):
            self.run_pipeline(execute=True)
        self.mock_refresh.assert_not_called()
        self.assertEqual(ledger.snapshot()["daily_reserved"], 31)

    def test_cumulative_manifest_accounting(self):
        OpenAQRequestLedger.initialize(self.ledger_path)
        ledger = OpenAQRequestLedger(self.ledger_path, authorized=True)
        ledger.reserve(METADATA_STAGE)
        self.create_live_fixture()
        result = self.run_pipeline(execute=True)
        self.assertTrue(result["persistent_accounting_enabled"])
        usage = result["cumulative_request_budget_usage"]
        self.assertEqual(usage["before"]["daily_reserved"], 1)
        self.assertEqual(usage["after"]["daily_reserved"], 21)
        self.assertEqual(usage["after"]["monthly_reserved"], 21)
        self.assertFalse(usage["after"]["authorized"])
        self.assertIsNone(usage["inspection_error"])
        self.assertEqual(result["api_requests_made"], 20)
        self.assertEqual(
            self.read_daily_manifest()["cumulative_request_budget_usage"], usage
        )

    def test_deleted_ledger_preserves_original_failure(self):
        def fail(*args, request_budget, **kwargs):
            request_budget.reserve(METADATA_STAGE)
            self.ledger_path.unlink()
            raise RuntimeError("original refresh failure")

        self.mock_refresh.side_effect = fail
        with self.assertRaisesRegex(RuntimeError, "original refresh failure"):
            self.run_pipeline(execute=True)
        report = self.read_daily_manifest()
        self.assertEqual(report["status"], "failed")
        self.assertEqual(report["api_requests_made"], 1)
        self.assertIsNotNone(
            report["cumulative_request_budget_usage"]["inspection_error"]
        )
        self.assertFalse(self.ledger_path.exists())

    def test_file_hash_validation(self):
        path = self.root / "artifact.json"

        path.write_text(
            '{"value": 100}',
            encoding="utf-8",
        )

        expected_hash = daily.sha256_file(path)

        daily.verify_hash(
            path,
            expected_hash,
        )

        path.write_text(
            '{"value": 999}',
            encoding="utf-8",
        )

        with self.assertRaises(daily.DailyPipelineError):
            daily.verify_hash(
                path,
                expected_hash,
            )

    def test_missing_artifact_rejected(self):
        missing = self.root / "missing.json"

        with self.assertRaises(daily.DailyPipelineError):
            daily.read_json(missing)

    def test_atomic_manifest_update(self):
        path = self.daily_run_dir / "manifest.json"

        daily.write_daily_manifest(
            path,
            {"status": "running"},
        )

        daily.write_daily_manifest(
            path,
            {"status": "success"},
        )

        self.assertEqual(
            daily.read_json(path),
            {"status": "success"},
        )

        self.assertEqual(
            list(self.daily_run_dir.iterdir()),
            [path],
        )


if __name__ == "__main__":
    unittest.main()
