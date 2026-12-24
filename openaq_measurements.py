import os
import time
import requests

from datetime import datetime, timezone
from email.utils import parsedate_to_datetime

from raw_storage import save_raw_response

API_BASE_URL = "https://api.openaq.org/v3"

MAX_PAGES = 100
MAX_ATTEMPTS = 3

REQUEST_DELAY_SECONDS = 2
MAX_RETRY_WAIT_SECONDS = 60

RETRYABLE_STATUS_CODES = {
    429,
    500,
    502,
    503,
    504,
}


class MeasurementExtractionError(RuntimeError):
    """Extraction failure with partial extraction metadata."""

    def __init__(self, message, partial_result):

        super().__init__(message)

        self.partial_result = partial_result


def create_session():
    """Create an authenticated OpenAQ session."""

    api_key = os.getenv("OPENAQ_API_KEY")

    if not api_key or not api_key.strip():
        raise RuntimeError("OPENAQ_API_KEY environment variable is not set.")

    session = requests.Session()

    session.headers.update(
        {
            "X-API-Key": api_key,
            "Accept": "application/json",
        }
    )

    return session


def calculate_retry_delay(response, attempt):
    """Determine a safe retry delay."""

    default_delay = 2**attempt

    if response is None:
        return default_delay

    retry_after = response.headers.get("Retry-After")

    if not retry_after:
        return default_delay

    try:

        delay = int(retry_after)

        if delay < 0:
            raise ValueError("Negative Retry-After value.")

        return max(
            default_delay,
            delay,
        )

    except ValueError:

        try:

            retry_time = parsedate_to_datetime(retry_after)

            if retry_time.tzinfo is None:
                raise ValueError("Retry timestamp has no timezone.")

            now = datetime.now(timezone.utc)

            delay = (retry_time - now).total_seconds()

            return max(
                default_delay,
                delay,
            )

        except (
            ValueError,
            TypeError,
            OverflowError,
        ) as error:

            raise RuntimeError(
                "Invalid Retry-After header. "
                "Stopping rather than retrying too early."
            ) from error


def check_execution_budget(execution_guard, required_ms):
    """Ask the caller to raise if the remaining budget is insufficient."""
    if execution_guard is not None:
        execution_guard(required_ms)


def request_page(
    session,
    url,
    params,
    request_stats,
    *,
    execution_guard=None,
):
    """Request one API page with bounded retries."""

    for attempt in range(1, MAX_ATTEMPTS + 1):

        response = None

        # Pace every request, including retries.
        check_execution_budget(
            execution_guard, int(REQUEST_DELAY_SECONDS * 1000) + 90000
        )
        time.sleep(REQUEST_DELAY_SECONDS)
        check_execution_budget(execution_guard, 90000)

        request_stats["api_requests_made"] += 1

        try:

            response = session.get(
                url,
                params=params,
                timeout=(10, 30),
            )

        except (
            requests.exceptions.ConnectionError,
            requests.exceptions.Timeout,
        ) as error:

            if attempt == MAX_ATTEMPTS:
                raise RuntimeError(
                    "Network request failed after " f"{MAX_ATTEMPTS} attempts: {error}"
                ) from error

            delay = calculate_retry_delay(
                None,
                attempt,
            )

            print(f"Network error. Retrying in " f"{delay:.1f} seconds.")

            check_execution_budget(
                execution_guard,
                int(delay * 1000 + 0.999) + int(REQUEST_DELAY_SECONDS * 1000) + 90000,
            )
            time.sleep(delay)

            continue

        if response.status_code in RETRYABLE_STATUS_CODES:

            status_code = response.status_code

            if attempt == MAX_ATTEMPTS:

                response.close()

                raise RuntimeError(
                    f"HTTP {status_code}: " "maximum retry attempts reached."
                )

            try:

                delay = calculate_retry_delay(
                    response,
                    attempt,
                )

            finally:

                response.close()

            if delay > MAX_RETRY_WAIT_SECONDS:

                raise RuntimeError(
                    f"HTTP {status_code}: requested "
                    f"retry delay is {delay:.1f} seconds. "
                    "Retry deferred."
                )

            print(f"HTTP {status_code}. " f"Retrying in {delay:.1f} seconds.")

            check_execution_budget(
                execution_guard,
                int(delay * 1000 + 0.999) + int(REQUEST_DELAY_SECONDS * 1000) + 90000,
            )
            time.sleep(delay)

            continue

        try:

            response.raise_for_status()

        except requests.exceptions.HTTPError:

            response.close()

            raise

        return response

    raise RuntimeError("Request retry loop ended unexpectedly.")


def fetch_sensor_measurements(
    sensor_id,
    datetime_from,
    datetime_to,
    limit=100,
    *,
    raw_storage_callback=None,
    session_factory=None,
    execution_guard=None,
):

    if type(sensor_id) is not int or sensor_id <= 0:
        raise ValueError("Invalid sensor ID.")

    if type(limit) is not int or not 1 <= limit <= 100:
        raise ValueError("Page limit must be an integer from 1 to 100.")

    if raw_storage_callback is not None and not callable(raw_storage_callback):
        raise ValueError("Raw storage callback must be callable.")

    if session_factory is not None and not callable(session_factory):
        raise ValueError("Session factory must be callable.")

    if execution_guard is not None and not callable(execution_guard):
        raise ValueError("Execution guard must be callable.")

    if session_factory is None:
        session_factory = create_session

    url = f"{API_BASE_URL}/sensors/" f"{sensor_id}/measurements"

    all_records = []
    raw_file_paths = []

    pages_retrieved = 0
    pages_validated = 0

    total_found = None

    page = 1

    request_stats = {
        "api_requests_made": 0,
    }

    def build_result():

        return {
            "measurements": all_records,
            "raw_file_paths": raw_file_paths,
            "pages_retrieved": pages_retrieved,
            "pages_validated": pages_validated,
            "api_reported_total": total_found,
            "api_requests_made": (request_stats["api_requests_made"]),
        }

    try:

        check_execution_budget(execution_guard, 90000)
        with session_factory() as session:

            while True:

                if page > MAX_PAGES:
                    raise RuntimeError("Maximum page limit reached.")

                params = {
                    "datetime_from": datetime_from,
                    "datetime_to": datetime_to,
                    "limit": limit,
                    "page": page,
                }

                response = request_page(
                    session,
                    url,
                    params,
                    request_stats,
                    **(
                        {"execution_guard": execution_guard}
                        if execution_guard is not None
                        else {}
                    ),
                )

                try:

                    # Archive successful response before parsing.
                    if raw_storage_callback is None:

                        saved_path = save_raw_response(
                            response,
                            sensor_id,
                        )

                    else:

                        saved_path = raw_storage_callback(
                            response,
                            sensor_id,
                            page,
                        )

                        if type(saved_path) is not str or not saved_path.strip():
                            raise ValueError(
                                "Raw storage callback must return "
                                "a non-empty storage reference."
                            )

                    raw_file_paths.append(str(saved_path))

                    pages_retrieved += 1

                    print(f"Raw response archived: " f"{saved_path}")

                    data = response.json()

                finally:

                    response.close()

                if not isinstance(data, dict):

                    raise ValueError("API response must be a JSON object.")

                meta = data.get("meta")

                records = data.get("results")

                if not isinstance(meta, dict):

                    raise ValueError("API meta must be an object.")

                if not isinstance(records, list):

                    raise ValueError("API results must be a list.")

                if any(not isinstance(record, dict) for record in records):

                    raise ValueError("Measurement records must be objects.")

                returned_page = meta.get("page")

                if type(returned_page) is not int or returned_page != page:

                    raise ValueError(
                        f"Requested page {page}, " f"received page {returned_page}."
                    )

                if len(records) > limit:

                    raise ValueError(
                        "API returned more records " "than the requested page limit."
                    )

                found = meta.get("found")

                if type(found) is int and found < 0:

                    raise ValueError("API reported a negative record count.")

                if page == 1:

                    if type(found) is int:

                        total_found = found

                        expected_pages = (total_found + limit - 1) // limit

                        if expected_pages > MAX_PAGES:

                            raise RuntimeError(
                                f"Expected {expected_pages} "
                                "pages. Use a smaller date range."
                            )

                    else:

                        print("Exact total unavailable. " "Using page-size pagination.")

                elif (
                    total_found is not None
                    and type(found) is int
                    and found != total_found
                ):

                    raise RuntimeError(
                        "API-reported total changed " "during pagination."
                    )

                all_records.extend(records)

                pages_validated += 1

                print(f"Page {page}: " f"{len(records)} measurements retrieved.")

                if not records:
                    break

                if total_found is not None:

                    if len(all_records) >= total_found:
                        break

                elif len(records) < limit:

                    break

                page += 1

        if total_found is not None and len(all_records) != total_found:

            raise RuntimeError(
                "Retrieved measurement count does not " "match the API-reported total."
            )

    except KeyboardInterrupt as error:

        # Preserve metadata while retaining interrupt semantics.
        error.partial_result = build_result()

        raise

    except Exception as error:

        raise MeasurementExtractionError(
            str(error),
            build_result(),
        ) from error

    print(f"\nTotal measurements retrieved: " f"{len(all_records)}")

    print(f"API request attempts: " f"{request_stats['api_requests_made']}")

    if total_found is not None:

        print(f"API reported total: {total_found}")

    return build_result()


if __name__ == "__main__":

    result = fetch_sensor_measurements(
        sensor_id=12234778,
        datetime_from="2026-12-15T00:00:00Z",
        datetime_to="2026-12-16T00:00:00Z",
        limit=100,
    )

    print("\nEXTRACTION METADATA")
    print("-" * 45)

    print(f"Measurements: " f"{len(result['measurements'])}")

    print(f"Pages retrieved: " f"{result['pages_retrieved']}")

    print(f"Pages validated: " f"{result['pages_validated']}")

    print(f"API request attempts: " f"{result['api_requests_made']}")

    print(f"API reported total: " f"{result['api_reported_total']}")

    print("\nRaw file paths:")

    for path in result["raw_file_paths"]:
        print(path)
