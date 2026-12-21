import hashlib
import json
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from pipeline_recovery import (
    PipelineRecoveryError,
    inspect_previous_runs,
    ensure_no_unresolved_runs,
    inspect_extraction_history,
    ensure_no_unresolved_extractions,
)


class PipelineRecoveryTests(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.live_run_dir = self.root / "live_runs"
        self.daily_run_dir = self.root / "daily_runs"
        self.extraction_dir = self.root / "extractions"

        self.extraction_date = "2026-12-20"

    # ========================================================
    # FIXTURE HELPERS
    # ========================================================

    def write_json(self, path, data):

        path.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

        path.write_text(
            json.dumps(
                data,
                indent=4,
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )

        return path

    def create_run(
        self,
        run_type="live",
        status="success",
        extraction_date="2026-12-20",
        run_id="run_fixture",
    ):

        directory = self.live_run_dir if run_type == "live" else self.daily_run_dir

        manifest = {
            "run_id": run_id,
            "date_utc": extraction_date,
            "status": status,
            "started_at": "2026-12-21T00:00:00Z",
            "completed_at": ("2026-12-21T00:01:00Z" if status == "success" else None),
            "error": None,
        }

        return self.write_json(
            directory / f"{run_id}.json",
            manifest,
        )

    def create_extraction(
        self,
        run_id="extraction_fixture",
        start="2026-12-20T00:00:00Z",
        end="2026-12-21T00:00:00Z",
        parameter="pm25",
        status="success",
    ):

        manifest = {
            "run_id": run_id,
            "total_sensors": 1,
            "total_measurements": 24,
            "extractions": [
                {
                    "sensor_id": 12345,
                    "parameter": parameter,
                    "unit": "µg/m³",
                    "datetime_from": start,
                    "datetime_to": end,
                    "status": status,
                    "measurement_count": 24,
                }
            ],
        }

        return self.write_json(
            self.extraction_dir / f"{run_id}.json",
            manifest,
        )

    def inspect_runs(self):

        return inspect_previous_runs(
            extraction_date=self.extraction_date,
            live_run_dir=self.live_run_dir,
            daily_run_dir=self.daily_run_dir,
        )

    def guard_runs(self):

        return ensure_no_unresolved_runs(
            extraction_date=self.extraction_date,
            live_run_dir=self.live_run_dir,
            daily_run_dir=self.daily_run_dir,
        )

    def inspect_extractions(self, **kwargs):

        return inspect_extraction_history(
            extraction_date=self.extraction_date,
            extraction_dir=self.extraction_dir,
            **kwargs,
        )

    def guard_extractions(self, **kwargs):

        return ensure_no_unresolved_extractions(
            extraction_date=self.extraction_date,
            extraction_dir=self.extraction_dir,
            **kwargs,
        )

    # ========================================================
    # PREVIOUS RUN RECOVERY TESTS
    # ========================================================

    def test_no_previous_runs(self):

        report = self.guard_runs()

        self.assertEqual(
            report["successful_count"],
            0,
        )

        self.assertEqual(
            report["unresolved_count"],
            0,
        )

        self.assertFalse(report["recovery_required"])

        self.assertFalse(self.live_run_dir.exists())

        self.assertFalse(self.daily_run_dir.exists())

    def test_successful_previous_run_allowed(self):

        self.create_run(status="success")

        report = self.guard_runs()

        self.assertEqual(
            report["successful_count"],
            1,
        )

        self.assertFalse(report["recovery_required"])

    def test_failed_live_run_blocked(self):

        self.create_run(
            run_type="live",
            status="failed",
        )

        with self.assertRaisesRegex(
            PipelineRecoveryError,
            "Unresolved previous runs detected",
        ):

            self.guard_runs()

    def test_failed_daily_run_blocked(self):

        self.create_run(
            run_type="daily",
            status="failed",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    def test_interrupted_run_blocked(self):

        self.create_run(status="interrupted")

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    def test_running_manifest_blocked(self):

        self.create_run(status="running")

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    def test_unknown_status_blocked(self):

        self.create_run(status="unexpected_status")

        report = self.inspect_runs()

        self.assertEqual(
            report["unresolved_count"],
            1,
        )

        self.assertEqual(
            report["unresolved_runs"][0]["recovery_reason"],
            "unknown_run_status",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    def test_other_date_run_ignored(self):

        self.create_run(
            status="failed",
            extraction_date="2026-12-19",
        )

        report = self.guard_runs()

        self.assertFalse(report["recovery_required"])

    def test_success_does_not_hide_failed_run(self):

        self.create_run(
            status="success",
            run_id="successful_run",
        )

        self.create_run(
            status="failed",
            run_id="failed_run",
        )

        report = self.inspect_runs()

        self.assertEqual(
            report["successful_count"],
            1,
        )

        self.assertEqual(
            report["unresolved_count"],
            1,
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    def test_corrupted_run_manifest_rejected(self):

        self.live_run_dir.mkdir()

        path = self.live_run_dir / "corrupted.json"

        path.write_text(
            "{invalid JSON",
            encoding="utf-8",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    def test_invalid_run_date_rejected(self):

        self.create_run(extraction_date="20-12-2026")

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

    # ========================================================
    # EXTRACTION HISTORY TESTS
    # ========================================================

    def test_no_extraction_history(self):

        report = self.guard_extractions()

        self.assertEqual(
            report["matching_count"],
            0,
        )

        self.assertFalse(report["recovery_required"])

        self.assertFalse(self.extraction_dir.exists())

    def test_standalone_extraction_blocked(self):

        self.create_extraction()

        report = self.inspect_extractions()

        self.assertEqual(
            report["matching_count"],
            1,
        )

        self.assertEqual(
            report["unresolved_count"],
            1,
        )

        with self.assertRaisesRegex(
            PipelineRecoveryError,
            "Existing unresolved extractions detected",
        ):

            self.guard_extractions()

    def test_multiple_extractions_detected(self):

        self.create_extraction(run_id="first")

        self.create_extraction(run_id="second")

        report = self.inspect_extractions()

        self.assertEqual(
            report["matching_count"],
            2,
        )

        self.assertEqual(
            report["unresolved_count"],
            2,
        )

    def test_validated_extraction_allowed(self):

        path = self.create_extraction()

        report = self.guard_extractions(
            validated_extraction_manifest=path,
        )

        self.assertEqual(
            report["matching_count"],
            1,
        )

        self.assertEqual(
            report["protected_count"],
            1,
        )

        self.assertEqual(
            report["unresolved_count"],
            0,
        )

        self.assertFalse(report["recovery_required"])

    def test_validated_extraction_does_not_hide_orphan(self):

        validated_path = self.create_extraction(run_id="validated")

        self.create_extraction(run_id="orphan")

        report = self.inspect_extractions(
            validated_extraction_manifest=validated_path,
        )

        self.assertEqual(
            report["protected_count"],
            1,
        )

        self.assertEqual(
            report["unresolved_count"],
            1,
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions(
                validated_extraction_manifest=validated_path,
            )

    def test_failed_extraction_blocked(self):

        self.create_extraction(status="failed")

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

    def test_previous_day_extraction_ignored(self):

        self.create_extraction(
            start="2026-12-19T00:00:00Z",
            end="2026-12-20T00:00:00Z",
        )

        report = self.guard_extractions()

        self.assertEqual(
            report["matching_count"],
            0,
        )

    def test_next_day_extraction_ignored(self):

        self.create_extraction(
            start="2026-12-21T00:00:00Z",
            end="2026-12-22T00:00:00Z",
        )

        report = self.guard_extractions()

        self.assertEqual(
            report["matching_count"],
            0,
        )

    def test_partial_window_overlap_blocked(self):

        self.create_extraction(
            start="2026-12-19T23:00:00Z",
            end="2026-12-20T01:00:00Z",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

    def test_timezone_equivalent_window_detected(self):

        self.create_extraction(
            start="2026-12-20T05:30:00+05:30",
            end="2026-12-21T05:30:00+05:30",
        )

        report = self.inspect_extractions()

        self.assertEqual(
            report["matching_count"],
            1,
        )

    def test_other_parameter_ignored(self):

        self.create_extraction(parameter="pm10")

        report = self.guard_extractions()

        self.assertEqual(
            report["matching_count"],
            0,
        )

    def test_parameter_normalization(self):

        self.create_extraction(parameter=" PM25 ")

        report = self.inspect_extractions()

        self.assertEqual(
            report["matching_count"],
            1,
        )

    def test_corrupted_extraction_manifest_rejected(self):

        self.extraction_dir.mkdir()

        path = self.extraction_dir / "corrupted.json"

        path.write_text(
            "{invalid JSON",
            encoding="utf-8",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

    def test_extraction_sensor_count_mismatch_rejected(self):

        path = self.create_extraction()

        manifest = json.loads(path.read_text(encoding="utf-8"))

        manifest["total_sensors"] = 2

        self.write_json(path, manifest)

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

    def test_invalid_extraction_window_rejected(self):

        self.create_extraction(
            start="2026-12-21T00:00:00Z",
            end="2026-12-20T00:00:00Z",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

    def test_timezone_missing_rejected(self):

        self.create_extraction(
            start="2026-12-20T00:00:00",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

    def test_missing_validated_manifest_rejected(self):

        missing_path = self.extraction_dir / "missing.json"

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions(
                validated_extraction_manifest=missing_path,
            )

    def test_validated_manifest_wrong_date_rejected(self):

        path = self.create_extraction(
            start="2026-12-19T00:00:00Z",
            end="2026-12-20T00:00:00Z",
        )

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions(
                validated_extraction_manifest=path,
            )

    # ========================================================
    # READ-ONLY SAFETY
    # ========================================================

    def test_recovery_inspection_preserves_files(self):

        self.create_run(status="failed")

        self.create_extraction()

        def snapshot():

            return {
                str(path): (
                    path.stat().st_size,
                    path.stat().st_mtime_ns,
                    hashlib.sha256(path.read_bytes()).hexdigest(),
                )
                for path in self.root.rglob("*")
                if path.is_file()
            }

        before = snapshot()

        self.inspect_runs()
        self.inspect_extractions()

        with self.assertRaises(PipelineRecoveryError):

            self.guard_runs()

        with self.assertRaises(PipelineRecoveryError):

            self.guard_extractions()

        after = snapshot()

        self.assertEqual(
            before,
            after,
        )


if __name__ == "__main__":

    unittest.main()
