import json
import unittest

from unittest.mock import Mock, MagicMock, patch

from openaq_measurements import (
    fetch_sensor_measurements,
    MeasurementExtractionError,
)


class TestOpenAQInjection(unittest.TestCase):

    def setUp(self):
        self.sensor_id = 23534
        self.datetime_from = "2026-12-21T00:00:00Z"
        self.datetime_to = "2026-12-22T00:00:00Z"

        self.session = MagicMock()
        self.session.__enter__.return_value = self.session
        self.session.__exit__.return_value = False

        self.session_factory = Mock(return_value=self.session)

        self.objects = {}

        self.storage = Mock(side_effect=self.store_response)

        self.guard = Mock()

        sleep_patch = patch("openaq_measurements.time.sleep")

        sleep_patch.start()
        self.addCleanup(sleep_patch.stop)

        http_patch = patch(
            "requests.sessions.Session.request",
            side_effect=AssertionError("Live HTTP requests are forbidden."),
        )

        self.live_http = http_patch.start()
        self.addCleanup(http_patch.stop)

    def tearDown(self):
        self.live_http.assert_not_called()

    def store_response(self, response, sensor_id, page):
        key = f"simulation/{sensor_id}/page_{page}.json"

        if key in self.objects:
            raise ValueError("Duplicate raw object.")

        self.objects[key] = bytes(response.content)

        return key

    def make_response(
        self,
        page=1,
        found=2,
        count=2,
        status=200,
    ):
        payload = {
            "meta": {
                "page": page,
                "limit": 100,
                "found": found,
            },
            "results": [{"value": 85.0 + index} for index in range(count)],
        }

        response = Mock()
        response.status_code = status
        response.headers = {}

        response.content = json.dumps(payload).encode("utf-8")

        response.json.side_effect = lambda: json.loads(response.content)

        response.raise_for_status.return_value = None

        return response

    def extract(self):
        return fetch_sensor_measurements(
            self.sensor_id,
            self.datetime_from,
            self.datetime_to,
            limit=100,
            session_factory=self.session_factory,
            raw_storage_callback=self.storage,
            execution_guard=self.guard,
        )

    def test_successful_extraction(self):
        self.session.get.return_value = self.make_response()

        result = self.extract()

        self.assertEqual(len(result["measurements"]), 2)
        self.assertEqual(result["pages_retrieved"], 1)
        self.assertEqual(result["pages_validated"], 1)
        self.assertEqual(result["api_requests_made"], 1)
        self.assertEqual(len(self.objects), 1)

    def test_multi_page_pagination(self):
        self.session.get.side_effect = [
            self.make_response(
                page=1,
                found=102,
                count=100,
            ),
            self.make_response(
                page=2,
                found=102,
                count=2,
            ),
        ]

        result = self.extract()

        self.assertEqual(len(result["measurements"]), 102)
        self.assertEqual(result["pages_retrieved"], 2)
        self.assertEqual(result["pages_validated"], 2)
        self.assertEqual(result["api_requests_made"], 2)
        self.assertEqual(len(self.objects), 2)

        requested_pages = [
            call.kwargs["params"]["page"] for call in self.session.get.call_args_list
        ]

        self.assertEqual(requested_pages, [1, 2])

    def test_empty_response(self):
        self.session.get.return_value = self.make_response(
            found=0,
            count=0,
        )

        result = self.extract()

        self.assertEqual(result["measurements"], [])
        self.assertEqual(result["pages_retrieved"], 1)
        self.assertEqual(result["api_reported_total"], 0)
        self.assertEqual(len(self.objects), 1)

    def test_retry_then_success(self):
        self.session.get.side_effect = [
            self.make_response(status=503),
            self.make_response(),
        ]

        result = self.extract()

        self.assertEqual(len(result["measurements"]), 2)
        self.assertEqual(result["api_requests_made"], 2)
        self.assertEqual(result["pages_retrieved"], 1)
        self.assertEqual(self.storage.call_count, 1)

    def test_partial_extraction_failure(self):
        self.session.get.side_effect = [
            self.make_response(
                page=1,
                found=102,
                count=100,
            ),
            RuntimeError("Simulated extraction failure"),
        ]

        with self.assertRaises(MeasurementExtractionError) as caught:
            self.extract()

        partial = caught.exception.partial_result

        self.assertEqual(len(partial["measurements"]), 100)
        self.assertEqual(partial["pages_retrieved"], 1)
        self.assertEqual(partial["pages_validated"], 1)
        self.assertEqual(len(self.objects), 1)

    def test_insufficient_execution_budget(self):
        self.guard.side_effect = RuntimeError("Insufficient execution budget.")

        with self.assertRaises(MeasurementExtractionError):
            self.extract()

        self.session.get.assert_not_called()
        self.storage.assert_not_called()

    def test_storage_failure(self):
        self.session.get.return_value = self.make_response()

        self.storage.side_effect = RuntimeError("Simulated storage failure.")

        with self.assertRaises(MeasurementExtractionError) as caught:
            self.extract()

        partial = caught.exception.partial_result

        self.assertEqual(partial["measurements"], [])
        self.assertEqual(partial["pages_retrieved"], 0)
        self.assertEqual(partial["api_requests_made"], 1)

    def test_original_response_bytes_preserved(self):
        response = self.make_response()

        self.session.get.return_value = response

        result = self.extract()

        key = result["raw_file_paths"][0]

        self.assertEqual(
            self.objects[key],
            response.content,
        )


if __name__ == "__main__":
    unittest.main()
