import json
import unittest

from copy import deepcopy
from dataclasses import FrozenInstanceError
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

from aws_integration.lambda_event import (
    DEFAULT_EVENT_PATH,
    IngestionRequest,
    LambdaEventError,
    build_date_range,
    load_lambda_event,
    validate_lambda_event,
)

PROJECT_ROOT = Path(__file__).resolve().parents[1]

MANUAL_EVENT_PATH = PROJECT_ROOT / "events" / "manual_event.json"


class TestLambdaEvent(unittest.TestCase):

    def setUp(self):

        self.reference_time = datetime(
            2026,
            12,
            24,
            12,
            0,
            tzinfo=timezone.utc,
        )

        with DEFAULT_EVENT_PATH.open(
            "r",
            encoding="utf-8",
        ) as file:

            self.scheduled_event = json.load(file)

        with MANUAL_EVENT_PATH.open(
            "r",
            encoding="utf-8",
        ) as file:

            self.manual_event = json.load(file)

    def validate(self, event):

        return validate_lambda_event(
            event,
            reference_time=self.reference_time,
        )

    def assert_invalid_event(
        self,
        event,
        message=None,
    ):

        if message is None:

            with self.assertRaises(LambdaEventError):

                self.validate(event)

        else:

            with self.assertRaisesRegex(
                LambdaEventError,
                message,
            ):

                self.validate(event)

    def assert_invalid_field(
        self,
        event,
        field,
        value,
        message=None,
    ):

        modified = deepcopy(event)

        modified[field] = value

        self.assert_invalid_event(
            modified,
            message,
        )

    # ==================================================
    # VALID EVENTS - 6 TESTS
    # ==================================================

    def test_valid_scheduled_event(self):

        request = self.validate(self.scheduled_event)

        self.assertIsInstance(
            request,
            IngestionRequest,
        )

        self.assertEqual(
            request.trigger,
            "scheduled",
        )

        self.assertEqual(
            request.extraction_date,
            "2026-12-23",
        )

        self.assertEqual(
            request.datetime_from,
            "2026-12-23T00:00:00Z",
        )

        self.assertEqual(
            request.datetime_to,
            "2026-12-24T00:00:00Z",
        )

        self.assertEqual(
            request.scheduled_time,
            "2026-12-24T02:00:00Z",
        )

    def test_valid_manual_event(self):

        request = self.validate(self.manual_event)

        self.assertEqual(
            request.trigger,
            "manual",
        )

        self.assertEqual(
            request.extraction_date,
            "2026-12-21",
        )

        self.assertEqual(
            request.datetime_from,
            "2026-12-21T00:00:00Z",
        )

        self.assertEqual(
            request.datetime_to,
            "2026-12-22T00:00:00Z",
        )

        self.assertIsNone(request.scheduled_time)

    def test_default_event_loader(self):

        request = load_lambda_event(
            reference_time=self.reference_time,
        )

        self.assertEqual(
            request,
            self.validate(self.scheduled_event),
        )

    def test_manual_event_loader(self):

        request = load_lambda_event(
            MANUAL_EVENT_PATH,
            reference_time=self.reference_time,
        )

        self.assertEqual(
            request,
            self.validate(self.manual_event),
        )

    def test_request_is_immutable(self):

        request = self.validate(self.scheduled_event)

        with self.assertRaises(FrozenInstanceError):

            request.extraction_date = "2026-12-20"

    def test_request_dictionary_conversion(self):

        request = self.validate(self.scheduled_event)

        result = request.to_dict()

        expected = {
            "event_version": "1.0",
            "trigger": "scheduled",
            "source": "aws.scheduler",
            "parameter": "pm25",
            "execution_mode": "simulation",
            "extraction_date": "2026-12-23",
            "datetime_from": "2026-12-23T00:00:00Z",
            "datetime_to": "2026-12-24T00:00:00Z",
            "scheduled_time": "2026-12-24T02:00:00Z",
        }

        self.assertEqual(result, expected)

        result["parameter"] = "pm10"

        self.assertEqual(
            request.parameter,
            "pm25",
        )

    # ==================================================
    # EVENT STRUCTURE - 8 TESTS
    # ==================================================

    def test_invalid_root_types(self):

        for value in (
            None,
            [],
            "event",
            123,
            True,
        ):

            with self.subTest(value=value):

                self.assert_invalid_event(
                    value,
                    "must be a JSON object",
                )

    def test_missing_trigger(self):

        event = deepcopy(self.scheduled_event)

        del event["trigger"]

        self.assert_invalid_event(
            event,
            "Unsupported or missing event trigger",
        )

    def test_missing_common_fields(self):

        for field in (
            "event_version",
            "source",
            "parameter",
            "execution_mode",
        ):

            with self.subTest(field=field):

                event = deepcopy(self.scheduled_event)

                del event[field]

                self.assert_invalid_event(
                    event,
                    "missing required fields",
                )

    def test_missing_scheduled_time(self):

        event = deepcopy(self.scheduled_event)

        del event["scheduled_time"]

        self.assert_invalid_event(
            event,
            "missing required fields",
        )

    def test_missing_manual_date(self):

        event = deepcopy(self.manual_event)

        del event["extraction_date"]

        self.assert_invalid_event(
            event,
            "missing required fields",
        )

    def test_unexpected_fields(self):

        event = deepcopy(self.scheduled_event)

        event["unexpected"] = True

        self.assert_invalid_event(
            event,
            "unexpected fields",
        )

    def test_conflicting_trigger_fields(self):

        event = deepcopy(self.scheduled_event)

        event["extraction_date"] = "2026-12-20"

        self.assert_invalid_event(
            event,
            "unexpected fields",
        )

        event = deepcopy(self.manual_event)

        event["scheduled_time"] = "2026-12-24T02:00:00Z"

        self.assert_invalid_event(
            event,
            "unexpected fields",
        )

    def test_invalid_field_types(self):

        for field in self.scheduled_event:

            if field == "trigger":
                continue

            for value in (
                None,
                True,
                123,
                [],
                {},
            ):

                with self.subTest(
                    field=field,
                    value=value,
                ):

                    self.assert_invalid_field(
                        self.scheduled_event,
                        field,
                        value,
                        "must be a string",
                    )

    # ==================================================
    # EVENT CONTRACT AND SAFETY - 6 TESTS
    # ==================================================

    def test_unsupported_event_version(self):

        for value in ("2.0", "0.9", "1"):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "event_version",
                    value,
                    "Unsupported event version",
                )

    def test_unsupported_trigger(self):

        for value in (
            "unknown",
            "SCHEDULED",
            "",
            None,
            [],
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "trigger",
                    value,
                    "Unsupported or missing event trigger",
                )

    def test_incorrect_event_source(self):

        self.assert_invalid_field(
            self.scheduled_event,
            "source",
            "developer",
            "source does not match",
        )

        self.assert_invalid_field(
            self.manual_event,
            "source",
            "aws.scheduler",
            "source does not match",
        )

    def test_unsupported_parameter(self):

        for value in (
            "pm10",
            "no2",
            "PM25",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "parameter",
                    value,
                    "Unsupported extraction parameter",
                )

    def test_live_execution_rejected(self):

        for value in (
            "live",
            "production",
            "execute",
            "dry_run",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "execution_mode",
                    value,
                    "Only simulation execution is permitted",
                )

    def test_empty_or_whitespace_fields(self):

        for value in (
            "",
            " ",
            " pm25",
            "pm25 ",
            "\tpm25",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "parameter",
                    value,
                    "must be non-empty",
                )

    # ==================================================
    # SCHEDULED TIMESTAMPS - 7 TESTS
    # ==================================================

    def test_missing_scheduled_timezone(self):

        self.assert_invalid_field(
            self.scheduled_event,
            "scheduled_time",
            "2026-12-24T02:00:00",
            "explicit timezone",
        )

    def test_invalid_timestamp_formats(self):

        for value in (
            "2026-12-24",
            "24-12-2026T02:00:00Z",
            "2026-12-24 02:00:00Z",
            "2026-12-24T02:00Z",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "scheduled_time",
                    value,
                    "ISO 8601",
                )

    def test_invalid_scheduled_calendar_date(self):

        for value in (
            "2026-02-30T02:00:00Z",
            "2026-13-01T02:00:00Z",
            "2026-12-24T25:00:00Z",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "scheduled_time",
                    value,
                    "Invalid scheduled timestamp",
                )

    def test_invalid_timezone_offsets(self):

        for value in (
            "2026-12-24T02:00:00+24:00",
            "2026-12-24T02:00:00+05:60",
            "2026-12-24T02:00:00-25:00",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.scheduled_event,
                    "scheduled_time",
                    value,
                    "Invalid scheduled timezone offset",
                )

    def test_future_scheduled_time_rejected(self):

        self.assert_invalid_field(
            self.scheduled_event,
            "scheduled_time",
            "2026-12-25T02:00:00Z",
            "Future scheduled timestamps",
        )

    def test_fractional_seconds_supported(self):

        event = deepcopy(self.scheduled_event)

        event["scheduled_time"] = "2026-12-24T02:00:00.123456Z"

        request = self.validate(event)

        self.assertEqual(
            request.extraction_date,
            "2026-12-23",
        )

        self.assertEqual(
            request.scheduled_time,
            "2026-12-24T02:00:00.123456Z",
        )

    def test_timezone_offset_normalization(self):

        event = deepcopy(self.scheduled_event)

        event["scheduled_time"] = "2026-12-24T07:30:00+05:30"

        self.assertEqual(
            self.validate(event),
            self.validate(self.scheduled_event),
        )

    # ==================================================
    # MANUAL EXTRACTION DATES - 6 TESTS
    # ==================================================

    def test_invalid_manual_date_formats(self):

        for value in (
            "21-12-2026",
            "2026/12/21",
            "20261221",
            "2026-12-21T00:00:00Z",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.manual_event,
                    "extraction_date",
                    value,
                    "YYYY-MM-DD",
                )

    def test_invalid_manual_calendar_dates(self):

        for value in (
            "2026-02-30",
            "2026-13-01",
            "2026-04-31",
            "2025-02-29",
        ):

            with self.subTest(value=value):

                self.assert_invalid_field(
                    self.manual_event,
                    "extraction_date",
                    value,
                    "Invalid extraction calendar date",
                )

    def test_current_manual_date_rejected(self):

        self.assert_invalid_field(
            self.manual_event,
            "extraction_date",
            "2026-12-24",
            "completed UTC day",
        )

    def test_future_manual_date_rejected(self):

        self.assert_invalid_field(
            self.manual_event,
            "extraction_date",
            "2026-12-25",
            "completed UTC day",
        )

    def test_previous_completed_day_allowed(self):

        event = deepcopy(self.manual_event)

        event["extraction_date"] = "2026-12-23"

        request = self.validate(event)

        self.assertEqual(
            request.extraction_date,
            "2026-12-23",
        )

    def test_historical_leap_day_allowed(self):

        event = deepcopy(self.manual_event)

        event["extraction_date"] = "2024-02-29"

        request = self.validate(event)

        self.assertEqual(
            request.datetime_from,
            "2024-02-29T00:00:00Z",
        )

        self.assertEqual(
            request.datetime_to,
            "2024-03-01T00:00:00Z",
        )

    # ==================================================
    # UTC DATE BOUNDARIES - 5 TESTS
    # ==================================================

    def test_month_boundary(self):

        event = deepcopy(self.scheduled_event)

        event["scheduled_time"] = "2026-12-01T02:00:00Z"

        request = self.validate(event)

        self.assertEqual(
            request.extraction_date,
            "2026-11-30",
        )

        self.assertEqual(
            request.datetime_to,
            "2026-12-01T00:00:00Z",
        )

    def test_year_boundary(self):

        event = deepcopy(self.scheduled_event)

        event["scheduled_time"] = "2026-01-01T02:00:00Z"

        request = self.validate(event)

        self.assertEqual(
            request.extraction_date,
            "2025-12-31",
        )

        self.assertEqual(
            request.datetime_to,
            "2026-01-01T00:00:00Z",
        )

    def test_scheduled_leap_year_boundary(self):

        event = deepcopy(self.scheduled_event)

        event["scheduled_time"] = "2024-03-01T02:00:00Z"

        request = self.validate(event)

        self.assertEqual(
            request.extraction_date,
            "2024-02-29",
        )

    def test_timezone_crosses_utc_date_boundary(self):

        event = deepcopy(self.scheduled_event)

        event["scheduled_time"] = "2026-12-24T01:00:00+05:30"

        request = self.validate(event)

        self.assertEqual(
            request.scheduled_time,
            "2026-12-23T19:30:00Z",
        )

        self.assertEqual(
            request.extraction_date,
            "2026-12-22",
        )

    def test_exact_24_hour_extraction_window(self):

        start, end = build_date_range(date(2026, 12, 23))

        start_time = datetime.fromisoformat(start.replace("Z", "+00:00"))

        end_time = datetime.fromisoformat(end.replace("Z", "+00:00"))

        self.assertEqual(
            end_time - start_time,
            timedelta(hours=24),
        )

    # ==================================================
    # RETRY-SAFE DATE RESOLUTION - 2 TESTS
    # ==================================================

    def test_scheduled_retry_preserves_request(self):

        original = validate_lambda_event(
            self.scheduled_event,
            reference_time=datetime(
                2026,
                12,
                24,
                2,
                0,
                tzinfo=timezone.utc,
            ),
        )

        retry = validate_lambda_event(
            self.scheduled_event,
            reference_time=datetime(
                2026,
                12,
                25,
                3,
                0,
                tzinfo=timezone.utc,
            ),
        )

        self.assertEqual(original, retry)

    def test_manual_retry_preserves_request(self):

        original = self.validate(self.manual_event)

        retry = validate_lambda_event(
            self.manual_event,
            reference_time=datetime(
                2026,
                12,
                26,
                3,
                0,
                tzinfo=timezone.utc,
            ),
        )

        self.assertEqual(original, retry)

    # ==================================================
    # REFERENCE TIME VALIDATION - 3 TESTS
    # ==================================================

    def test_naive_reference_time_rejected(self):

        with self.assertRaisesRegex(
            LambdaEventError,
            "timezone-aware",
        ):

            validate_lambda_event(
                self.scheduled_event,
                reference_time=datetime(2026, 12, 24, 12, 0),
            )

    def test_invalid_reference_time_type(self):

        for value in (
            "2026-12-24",
            date(2026, 12, 24),
            123,
        ):

            with self.subTest(value=value):

                with self.assertRaisesRegex(
                    LambdaEventError,
                    "datetime object",
                ):

                    validate_lambda_event(
                        self.scheduled_event,
                        reference_time=value,
                    )

    def test_reference_time_timezone_normalization(self):

        ist = timezone(timedelta(hours=5, minutes=30))

        local_reference = datetime(
            2026,
            12,
            24,
            17,
            30,
            tzinfo=ist,
        )

        request = validate_lambda_event(
            self.scheduled_event,
            reference_time=local_reference,
        )

        self.assertEqual(
            request,
            self.validate(self.scheduled_event),
        )

    # ==================================================
    # EVENT FILE VALIDATION - 7 TESTS
    # ==================================================

    def test_missing_event_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "missing.json"

            with self.assertRaisesRegex(
                LambdaEventError,
                "event file not found",
            ):

                load_lambda_event(
                    path,
                    reference_time=self.reference_time,
                )

    def test_invalid_event_json(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "event.json"

            path.write_text(
                '{"trigger":',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaEventError,
                "Invalid Lambda event JSON",
            ):

                load_lambda_event(
                    path,
                    reference_time=self.reference_time,
                )

    def test_duplicate_json_event_keys(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "event.json"

            path.write_text(
                '{"trigger": "scheduled",' '"trigger": "manual"}',
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                LambdaEventError,
                "Duplicate JSON event key",
            ):

                load_lambda_event(
                    path,
                    reference_time=self.reference_time,
                )

    def test_invalid_json_constants(self):

        for constant in (
            "NaN",
            "Infinity",
            "-Infinity",
        ):

            with self.subTest(constant=constant):

                with TemporaryDirectory() as directory:

                    path = Path(directory) / "event.json"

                    path.write_text(
                        '{"value": ' + constant + "}",
                        encoding="utf-8",
                    )

                    with self.assertRaisesRegex(
                        LambdaEventError,
                        "Invalid JSON constant",
                    ):

                        load_lambda_event(
                            path,
                            reference_time=(self.reference_time),
                        )

    def test_invalid_utf8_event_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "event.json"

            path.write_bytes(b"\xff\xfe\xff")

            with self.assertRaisesRegex(
                LambdaEventError,
                "UTF-8 encoding",
            ):

                load_lambda_event(
                    path,
                    reference_time=self.reference_time,
                )

    def test_directory_instead_of_event_file(self):

        with TemporaryDirectory() as directory:

            with self.assertRaisesRegex(
                LambdaEventError,
                "Unable to read Lambda event",
            ):

                load_lambda_event(
                    Path(directory),
                    reference_time=self.reference_time,
                )

    def test_custom_event_file(self):

        with TemporaryDirectory() as directory:

            path = Path(directory) / "event.json"

            path.write_text(
                json.dumps(self.manual_event),
                encoding="utf-8",
            )

            request = load_lambda_event(
                path,
                reference_time=self.reference_time,
            )

            self.assertEqual(
                request,
                self.validate(self.manual_event),
            )


if __name__ == "__main__":

    unittest.main()
