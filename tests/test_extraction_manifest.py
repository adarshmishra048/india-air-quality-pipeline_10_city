import json
import unittest

from copy import deepcopy
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from extraction_manifest import (
    build_extraction_manifest,
    save_extraction_manifest,
    generate_run_id,
    validate_run_id,
)


class TestExtractionManifest(unittest.TestCase):

    def setUp(self):

        self.run_id = "20261224T120000123456Z_abcdef123456"

        self.records = [
            self.make_record(
                sensor_id=1001,
                status="success",
                count=88,
                pages=1,
                requests=1,
            )
        ]

    def make_record(
        self,
        sensor_id=1001,
        status="success",
        count=2,
        pages=1,
        requests=1,
    ):

        return {
            "sensor_id": sensor_id,
            "status": status,
            "measurement_count": count,
            "pages_retrieved": pages,
            "pages_validated": pages,
            "api_requests_made": requests,
            "raw_file_paths": [
                f"simulation/{sensor_id}/page_{page}.json"
                for page in range(1, pages + 1)
            ],
        }

    # ==================================================
    # MANIFEST CONSTRUCTION
    # ==================================================

    def test_successful_manifest(self):

        manifest = build_extraction_manifest(
            self.records,
            run_id=self.run_id,
        )

        self.assertEqual(manifest["total_sensors"], 1)
        self.assertEqual(manifest["processed_sensors"], 1)
        self.assertEqual(manifest["successful_sensors"], 1)
        self.assertEqual(manifest["total_measurements"], 88)
        self.assertEqual(manifest["total_pages_retrieved"], 1)
        self.assertEqual(manifest["total_api_requests"], 1)

    def test_explicit_run_id_preserved(self):

        manifest = build_extraction_manifest(
            self.records,
            run_id=self.run_id,
        )

        self.assertEqual(
            manifest["run_id"],
            self.run_id,
        )

    def test_automatic_run_id_generation(self):

        manifest = build_extraction_manifest(self.records)

        validate_run_id(manifest["run_id"])

    def test_generated_run_ids_are_unique(self):

        first = generate_run_id()
        second = generate_run_id()

        self.assertNotEqual(first, second)

        validate_run_id(first)
        validate_run_id(second)

    def test_manifest_does_not_modify_input(self):

        original = deepcopy(self.records)

        build_extraction_manifest(
            self.records,
            run_id=self.run_id,
        )

        self.assertEqual(self.records, original)

    def test_manifest_records_are_independent(self):

        manifest = build_extraction_manifest(
            self.records,
            run_id=self.run_id,
        )

        manifest["extractions"][0]["measurement_count"] = 999

        self.assertEqual(
            self.records[0]["measurement_count"],
            88,
        )

    def test_manifest_is_json_serializable(self):

        manifest = build_extraction_manifest(
            self.records,
            run_id=self.run_id,
        )

        serialized = json.dumps(
            manifest,
            allow_nan=False,
        )

        self.assertEqual(
            json.loads(serialized),
            manifest,
        )

    # ==================================================
    # STATUS AND COUNT RECONCILIATION
    # ==================================================

    def test_mixed_sensor_statuses(self):

        records = [
            self.make_record(
                sensor_id=1001,
                status="success",
                count=88,
            ),
            self.make_record(
                sensor_id=1002,
                status="no_data",
                count=0,
            ),
            self.make_record(
                sensor_id=1003,
                status="failed",
                count=100,
                requests=2,
            ),
            self.make_record(
                sensor_id=1004,
                status="interrupted",
                count=25,
            ),
            self.make_record(
                sensor_id=1005,
                status="not_processed",
                count=0,
                pages=0,
                requests=0,
            ),
        ]

        manifest = build_extraction_manifest(
            records,
            run_id=self.run_id,
        )

        self.assertEqual(manifest["total_sensors"], 5)
        self.assertEqual(manifest["processed_sensors"], 4)

        self.assertEqual(manifest["successful_sensors"], 1)
        self.assertEqual(manifest["no_data_sensors"], 1)
        self.assertEqual(manifest["failed_sensors"], 1)
        self.assertEqual(manifest["interrupted_sensors"], 1)
        self.assertEqual(manifest["unprocessed_sensors"], 1)

        self.assertEqual(
            manifest["successful_measurements"],
            88,
        )

        self.assertEqual(
            manifest["partial_measurements"],
            125,
        )

        self.assertEqual(
            manifest["total_measurements"],
            213,
        )

        self.assertEqual(
            manifest["total_pages_retrieved"],
            4,
        )

        self.assertEqual(
            manifest["total_api_requests"],
            5,
        )

    def test_no_data_manifest(self):

        records = [
            self.make_record(
                status="no_data",
                count=0,
            )
        ]

        manifest = build_extraction_manifest(records)

        self.assertEqual(manifest["no_data_sensors"], 1)
        self.assertEqual(manifest["total_measurements"], 0)

    def test_all_sensors_not_processed(self):

        records = [
            self.make_record(
                status="not_processed",
                count=0,
                pages=0,
                requests=0,
            )
        ]

        manifest = build_extraction_manifest(records)

        self.assertEqual(manifest["processed_sensors"], 0)
        self.assertEqual(manifest["unprocessed_sensors"], 1)
        self.assertEqual(manifest["total_measurements"], 0)

    def test_unknown_api_request_count(self):

        records = deepcopy(self.records)

        records[0]["api_requests_made"] = None

        manifest = build_extraction_manifest(records)

        self.assertIsNone(manifest["total_api_requests"])

    # ==================================================
    # INVALID RECORD VALIDATION
    # ==================================================

    def test_empty_records_rejected(self):

        with self.assertRaises(ValueError):
            build_extraction_manifest([])

    def test_invalid_records_type_rejected(self):

        for value in (None, {}, "invalid", 123):

            with self.subTest(value=value):

                with self.assertRaises(ValueError):
                    build_extraction_manifest(value)

    def test_invalid_record_type_rejected(self):

        with self.assertRaises(ValueError):
            build_extraction_manifest(["invalid"])

    def test_invalid_status_rejected(self):

        records = deepcopy(self.records)

        records[0]["status"] = "unknown"

        with self.assertRaises(ValueError):
            build_extraction_manifest(records)

    def test_invalid_measurement_count_rejected(self):

        for value in (-1, True, 1.5, "88", None):

            with self.subTest(value=value):

                records = deepcopy(self.records)

                records[0]["measurement_count"] = value

                with self.assertRaises(ValueError):
                    build_extraction_manifest(records)

    def test_invalid_page_count_rejected(self):

        for value in (-1, True, 1.5, "1", None):

            with self.subTest(value=value):

                records = deepcopy(self.records)

                records[0]["pages_retrieved"] = value

                with self.assertRaises(ValueError):
                    build_extraction_manifest(records)

    def test_raw_paths_count_mismatch_rejected(self):

        records = deepcopy(self.records)

        records[0]["raw_file_paths"] = []

        with self.assertRaises(ValueError):
            build_extraction_manifest(records)

    def test_invalid_raw_paths_type_rejected(self):

        records = deepcopy(self.records)

        records[0]["raw_file_paths"] = "raw.json"

        with self.assertRaises(ValueError):
            build_extraction_manifest(records)

    def test_no_data_with_measurements_rejected(self):

        records = [
            self.make_record(
                status="no_data",
                count=10,
            )
        ]

        with self.assertRaises(ValueError):
            build_extraction_manifest(records)

    def test_not_processed_with_measurements_rejected(self):

        records = [
            self.make_record(
                status="not_processed",
                count=10,
                pages=0,
                requests=0,
            )
        ]

        with self.assertRaises(ValueError):
            build_extraction_manifest(records)

    def test_non_finite_json_value_rejected(self):

        records = deepcopy(self.records)

        records[0]["extra_value"] = float("nan")

        with self.assertRaises(ValueError):
            build_extraction_manifest(records)

    # ==================================================
    # RUN ID VALIDATION
    # ==================================================

    def test_valid_run_id(self):

        validate_run_id(self.run_id)

    def test_invalid_run_ids_rejected(self):

        invalid_values = [
            "",
            "invalid",
            "../manifest",
            "../../outside",
            "20261324T120000123456Z_abcdef123456",
            "20260230T120000123456Z_abcdef123456",
            "20261224T250000123456Z_abcdef123456",
            "20261224T120000123456Z_invalid",
            123,
            True,
        ]

        for value in invalid_values:

            with self.subTest(value=value):

                with self.assertRaises(ValueError):
                    validate_run_id(value)

    # ==================================================
    # LOCAL MANIFEST PERSISTENCE
    # ==================================================

    def test_builder_does_not_create_files(self):

        with TemporaryDirectory() as directory:

            target = Path(directory) / "manifests"

            with patch(
                "extraction_manifest.MANIFEST_DIR",
                target,
            ):

                build_extraction_manifest(
                    self.records,
                    run_id=self.run_id,
                )

                self.assertFalse(target.exists())

    def test_save_manifest(self):

        with TemporaryDirectory() as directory:

            target = Path(directory) / "manifests"

            with patch(
                "extraction_manifest.MANIFEST_DIR",
                target,
            ):

                path = save_extraction_manifest(
                    self.records,
                    run_id=self.run_id,
                )

                self.assertTrue(path.is_file())

                self.assertEqual(
                    path.name,
                    f"{self.run_id}.json",
                )

                self.assertEqual(path.parent, target)

                saved = json.loads(path.read_text(encoding="utf-8"))

                self.assertEqual(
                    saved["run_id"],
                    self.run_id,
                )

                self.assertEqual(
                    saved["total_measurements"],
                    88,
                )

    def test_manifest_overwrite_rejected(self):

        with TemporaryDirectory() as directory:

            target = Path(directory) / "manifests"

            with patch(
                "extraction_manifest.MANIFEST_DIR",
                target,
            ):

                path = save_extraction_manifest(
                    self.records,
                    run_id=self.run_id,
                )

                original = path.read_bytes()

                with self.assertRaises(FileExistsError):

                    save_extraction_manifest(
                        self.records,
                        run_id=self.run_id,
                    )

                self.assertEqual(
                    path.read_bytes(),
                    original,
                )

    def test_invalid_manifest_creates_no_files(self):

        with TemporaryDirectory() as directory:

            target = Path(directory) / "manifests"

            with patch(
                "extraction_manifest.MANIFEST_DIR",
                target,
            ):

                with self.assertRaises(ValueError):

                    save_extraction_manifest(
                        [],
                        run_id=self.run_id,
                    )

                self.assertFalse(target.exists())

    # ==================================================
    # PROTECTED REQUEST BUDGET PERSISTENCE
    # ==================================================

    def budget_record(
        self,
        *,
        sensor_id=1001,
        status="success",
        count=2,
        reserved=1,
        reported=1,
        pages=1,
        budget=None,
    ):
        from openaq_request_budget import OpenAQRequestBudget, MEASUREMENT_STAGE

        if budget is None:
            budget = OpenAQRequestBudget(authorized=True)
        before = budget.snapshot()
        for _ in range(reserved):
            budget.reserve(MEASUREMENT_STAGE)
        after = budget.snapshot()
        record = self.make_record(
            sensor_id=sensor_id,
            status=status,
            count=count,
            pages=pages,
            requests=reserved,
        )
        record.update(
            request_budget_protected=True,
            request_budget_reconciled=reserved == reported,
            client_reported_api_attempts=reported,
            request_budget_usage={
                "before": before,
                "after": after,
                "measurement_requests_consumed": reserved,
                "total_requests_consumed": reserved,
            },
        )
        return record

    def test_budget_fields_preserved(self):
        record = self.budget_record()
        manifest = build_extraction_manifest([record], run_id=self.run_id)
        self.assertEqual(manifest["extractions"], [record])
        self.assertEqual(manifest["total_api_requests"], 1)

    def test_nested_budget_snapshot_independent(self):
        record = self.budget_record()
        original = deepcopy(record)
        manifest = build_extraction_manifest([record])
        manifest["extractions"][0]["request_budget_usage"]["after"][
            "total_reserved"
        ] = 999
        self.assertEqual(record, original)

    def test_budget_manifest_actual_persistence(self):
        record = self.budget_record(reserved=2, reported=2)
        with TemporaryDirectory() as directory:
            with patch("extraction_manifest.MANIFEST_DIR", Path(directory)):
                path = save_extraction_manifest([record], run_id=self.run_id)
                saved = json.loads(path.read_text(encoding="utf-8"))
                self.assertEqual(saved["extractions"], [record])
                self.assertEqual(saved["total_api_requests"], 2)
                self.assertEqual(saved["run_id"], self.run_id)

    def test_failed_budget_mismatch_uses_reservations(self):
        record = self.budget_record(status="failed", reserved=2, reported=3)
        manifest = build_extraction_manifest([record])
        self.assertEqual(manifest["total_api_requests"], 2)
        self.assertEqual(manifest["partial_measurements"], 2)
        self.assertFalse(manifest["extractions"][0]["request_budget_reconciled"])
        self.assertEqual(manifest["extractions"][0]["client_reported_api_attempts"], 3)

    def test_interrupted_budget_and_unprocessed_records(self):
        from openaq_request_budget import OpenAQRequestBudget, METADATA_STAGE

        budget = OpenAQRequestBudget(authorized=True)
        budget.reserve(METADATA_STAGE)
        records = [
            self.budget_record(budget=budget),
            self.budget_record(
                budget=budget,
                sensor_id=1002,
                status="interrupted",
                count=0,
                pages=0,
                reserved=2,
                reported=1,
            ),
            self.make_record(
                sensor_id=1003, status="not_processed", count=0, pages=0, requests=0
            ),
        ]
        with TemporaryDirectory() as directory:
            with patch("extraction_manifest.MANIFEST_DIR", Path(directory)):
                path = save_extraction_manifest(records, run_id=self.run_id)
                saved = json.loads(path.read_text(encoding="utf-8"))
        self.assertEqual(saved["extractions"], records)
        self.assertEqual(saved["total_api_requests"], 3)
        self.assertEqual(saved["interrupted_sensors"], 1)
        self.assertEqual(saved["unprocessed_sensors"], 1)
        self.assertEqual(budget.snapshot()["total_reserved"], 4)

    def test_legacy_missing_request_count_remains_unknown(self):
        record = deepcopy(self.records[0])
        del record["api_requests_made"]
        manifest = build_extraction_manifest([record])
        self.assertIsNone(manifest["total_api_requests"])
        self.assertEqual(manifest["extractions"], [record])


if __name__ == "__main__":
    unittest.main()
