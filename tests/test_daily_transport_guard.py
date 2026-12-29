"""Offline HTTP request guard safety tests."""

from types import SimpleNamespace
from urllib.parse import quote

import pytest

from supabase_integration.batch_transport import SingleRequestGuard
from supabase_integration import daily_ingestion as p

KEY = (
    "raw/openaq/measurements/parameter=pm25/"
    "date=2026-12-27/city=delhi/sensor_id=23534/"
    "run_id=20261229T082929964027Z_20e6cc47139e/"
    "page_0001.json.gz"
)

EXPECTED_URL = f"{p.ENDPOINT}/{p.BUCKET}/{quote(KEY, safe='/')}"


@pytest.fixture
def guard():
    return SingleRequestGuard(p.ENDPOINT, p.BUCKET)


def request(method="PUT", url=EXPECTED_URL):
    return SimpleNamespace(method=method, url=url)


def test_unarmed_request_blocked(guard):
    with pytest.raises(RuntimeError):
        guard.check(request())


@pytest.mark.parametrize("method", ["PUT", "GET"])
def test_single_authorized_request(guard, method):
    guard.arm(method, KEY)

    guard.check(request(method=method))
    guard.require_single_send()

    guard.disarm()


def test_second_request_blocked(guard):
    guard.arm("PUT", KEY)

    guard.check(request())

    with pytest.raises(RuntimeError):
        guard.check(request())


@pytest.mark.parametrize(
    "method",
    ["GET", "DELETE", "HEAD", "POST", "PATCH"],
)
def test_wrong_method_blocked(guard, method):
    guard.arm("PUT", KEY)

    with pytest.raises(RuntimeError):
        guard.check(request(method=method))


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com/object",
        EXPECTED_URL.replace("https://", "http://", 1),
        EXPECTED_URL.replace(p.BUCKET, "wrong-bucket", 1),
        EXPECTED_URL.replace("city%3Ddelhi", "city%3Dmumbai"),
        EXPECTED_URL + "?unexpected=true",
        EXPECTED_URL + "#fragment",
        EXPECTED_URL + "/extra",
    ],
)
def test_unexpected_destination_blocked(guard, url):
    guard.arm("PUT", KEY)

    with pytest.raises(RuntimeError):
        guard.check(request(url=url))


def test_missing_send_blocked(guard):
    guard.arm("PUT", KEY)

    with pytest.raises(RuntimeError):
        guard.require_single_send()


def test_disarmed_request_blocked(guard):
    guard.arm("PUT", KEY)

    guard.check(request())
    guard.require_single_send()
    guard.disarm()

    with pytest.raises(RuntimeError):
        guard.check(request())


def test_sequential_upload_and_download(guard):
    guard.arm("PUT", KEY)
    guard.check(request(method="PUT"))
    guard.require_single_send()
    guard.disarm()

    guard.arm("GET", KEY)
    guard.check(request(method="GET"))
    guard.require_single_send()
    guard.disarm()
