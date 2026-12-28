"""Offline tests for budget-protected OpenAQ HTTP transport."""

from unittest.mock import patch

import pytest
import requests
from requests.adapters import HTTPAdapter

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    METADATA_STAGE,
    MEASUREMENT_STAGE,
)

from openaq_budgeted_session import (
    BudgetedOpenAQAdapter,
    BudgetedOpenAQSession,
    UnsafeOpenAQRequest,
    create_budgeted_session,
)

METADATA_URL = "https://api.openaq.org/v3/locations/6942/sensors"

MEASUREMENT_URL = "https://api.openaq.org/v3/sensors/12235740/measurements"


# ============================================================
# OFFLINE NETWORK PROTECTION
# ============================================================


@pytest.fixture(autouse=True)
def transport():
    """Replace the actual HTTP transport for every test."""

    def fake_send(self, request, **kwargs):
        response = requests.Response()
        response.status_code = 200
        response.url = request.url
        response.request = request
        response._content = b'{"results": []}'
        response._content_consumed = True
        return response

    with patch.object(
        HTTPAdapter,
        "send",
        autospec=True,
        side_effect=fake_send,
    ) as mocked:
        yield mocked


@pytest.fixture
def budget():
    return OpenAQRequestBudget(authorized=True)


def prepare(url, method="GET"):
    return requests.Request(method, url).prepare()


# ============================================================
# SESSION CONFIGURATION
# ============================================================


def test_session_configuration(budget):
    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        assert session.trust_env is False
        assert session.verify is True
        assert list(session.adapters) == ["https://"]

        adapter = session.get_adapter(METADATA_URL)

        assert isinstance(adapter, BudgetedOpenAQAdapter)


def test_automatic_retries_disabled(budget):
    adapter = BudgetedOpenAQAdapter(budget, METADATA_STAGE)

    try:
        retry = adapter.max_retries

        assert retry.total == 0
        assert retry.connect == 0
        assert retry.read == 0
        assert retry.redirect == 0
        assert retry.status == 0
        assert retry.other == 0
    finally:
        adapter.close()


def test_invalid_budget():
    with pytest.raises(TypeError):
        BudgetedOpenAQAdapter(None, METADATA_STAGE)


@pytest.mark.parametrize("stage", ["unknown", "", None, 1])
def test_invalid_stage(budget, stage):
    with pytest.raises(ValueError):
        BudgetedOpenAQAdapter(budget, stage)


# ============================================================
# VALID REQUESTS
# ============================================================


@pytest.mark.parametrize(
    "stage,url",
    [
        (METADATA_STAGE, METADATA_URL),
        (MEASUREMENT_STAGE, MEASUREMENT_URL),
    ],
)
def test_valid_request(budget, transport, stage, url):
    with BudgetedOpenAQSession(budget, stage) as session:

        response = session.get(url)

        assert response.status_code == 200
        assert transport.call_count == 1
        assert budget.snapshot()["total_reserved"] == 1


def test_reservation_before_transport(budget, transport):

    def inspect_reservation(adapter, request, **kwargs):
        assert budget.snapshot()["total_reserved"] == 1

        response = requests.Response()
        response.status_code = 200
        response.request = request
        response.url = request.url
        response._content = b"{}"
        response._content_consumed = True
        return response

    transport.side_effect = inspect_reservation

    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        session.get(METADATA_URL)

    assert transport.call_count == 1


def test_measurement_query_parameters(budget, transport):
    with BudgetedOpenAQSession(budget, MEASUREMENT_STAGE) as session:

        response = session.get(
            MEASUREMENT_URL,
            params={"page": 1, "limit": 100},
        )

        assert response.status_code == 200
        assert "page=1" in response.request.url
        assert "limit=100" in response.request.url
        assert transport.call_count == 1


# ============================================================
# AUTHORIZATION AND EXHAUSTION
# ============================================================


def test_unauthorized_request(transport):
    budget = OpenAQRequestBudget()

    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        with pytest.raises(RequestAuthorizationError):
            session.get(METADATA_URL)

    assert transport.call_count == 0
    assert budget.snapshot()["total_reserved"] == 0


def test_revoked_budget(budget, transport):
    budget.revoke()

    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        with pytest.raises(RequestAuthorizationError):
            session.get(METADATA_URL)

    assert transport.call_count == 0


@pytest.mark.parametrize(
    "stage,url,limit",
    [
        (METADATA_STAGE, METADATA_URL, 20),
        (MEASUREMENT_STAGE, MEASUREMENT_URL, 30),
    ],
)
def test_stage_exhaustion(budget, transport, stage, url, limit):
    with BudgetedOpenAQSession(budget, stage) as session:

        for _ in range(limit):
            session.get(url)

        with pytest.raises(RequestBudgetExceeded):
            session.get(url)

    assert transport.call_count == limit
    assert budget.snapshot()["total_reserved"] == limit


def test_shared_budget_exhaustion(budget, transport):
    with (
        BudgetedOpenAQSession(budget, METADATA_STAGE) as metadata,
        BudgetedOpenAQSession(budget, MEASUREMENT_STAGE) as measurements,
    ):

        for _ in range(20):
            metadata.get(METADATA_URL)

        for _ in range(30):
            measurements.get(MEASUREMENT_URL)

        with pytest.raises(RequestBudgetExceeded):
            metadata.get(METADATA_URL)

        with pytest.raises(RequestBudgetExceeded):
            measurements.get(MEASUREMENT_URL)

    assert transport.call_count == 50

    state = budget.snapshot()

    assert state["metadata_reserved"] == 20
    assert state["measurement_reserved"] == 30
    assert state["total_remaining"] == 0


# ============================================================
# HTTP METHOD AND ENDPOINT PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "method",
    ["POST", "PUT", "DELETE", "PATCH", "HEAD", "OPTIONS"],
)
def test_unsafe_methods(budget, transport, method):
    adapter = BudgetedOpenAQAdapter(budget, METADATA_STAGE)

    try:
        with pytest.raises(UnsafeOpenAQRequest):
            adapter.send(prepare(METADATA_URL, method))
    finally:
        adapter.close()

    assert transport.call_count == 0
    assert budget.snapshot()["total_reserved"] == 0


@pytest.mark.parametrize(
    "url",
    [
        "http://api.openaq.org/v3/locations/6942/sensors",
        "https://example.com/v3/locations/6942/sensors",
        "https://api.openaq.org.example.com/v3/locations/6942/sensors",
        "https://api.openaq.org:8443/v3/locations/6942/sensors",
        "https://api.openaq.org/v3/locations/0/sensors",
        "https://api.openaq.org/v3/locations/-1/sensors",
        "https://api.openaq.org/v3/locations/abc/sensors",
        "https://api.openaq.org/v3/locations/6942/sensors#fragment",
        "https://api.openaq.org/v3/locations",
        "https://api.openaq.org/v3/sensors/12235740/measurements",
    ],
)
def test_unsafe_endpoints(budget, transport, url):
    adapter = BudgetedOpenAQAdapter(budget, METADATA_STAGE)

    try:
        with pytest.raises(UnsafeOpenAQRequest):
            adapter.send(prepare(url))
    finally:
        adapter.close()

    assert transport.call_count == 0
    assert budget.snapshot()["total_reserved"] == 0


def test_measurement_stage_rejects_metadata(budget, transport):
    with BudgetedOpenAQSession(budget, MEASUREMENT_STAGE) as session:

        with pytest.raises(UnsafeOpenAQRequest):
            session.get(METADATA_URL)

    assert transport.call_count == 0


# ============================================================
# CONNECTION SAFETY
# ============================================================


@pytest.mark.parametrize("verify", [False, None, "/custom/cert.pem"])
def test_unsafe_tls_configuration(budget, transport, verify):
    adapter = BudgetedOpenAQAdapter(budget, METADATA_STAGE)

    try:
        with pytest.raises(UnsafeOpenAQRequest):
            adapter.send(
                prepare(METADATA_URL),
                verify=verify,
            )
    finally:
        adapter.close()

    assert transport.call_count == 0
    assert budget.snapshot()["total_reserved"] == 0


def test_proxy_rejected(budget, transport):
    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        with pytest.raises(UnsafeOpenAQRequest):
            session.get(
                METADATA_URL,
                proxies={"https": "http://example.com:8080"},
            )

    assert transport.call_count == 0


def test_http_session_request_rejected(budget, transport):
    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        with pytest.raises(requests.exceptions.InvalidSchema):
            session.get(METADATA_URL.replace("https://", "http://"))

    assert transport.call_count == 0


# ============================================================
# REDIRECT PROTECTION
# ============================================================


@pytest.mark.parametrize("status", [301, 302, 303, 307, 308])
def test_redirect_blocked(budget, transport, status):

    def redirect_response(adapter, request, **kwargs):
        response = requests.Response()
        response.status_code = status
        response.url = request.url
        response.request = request
        response.headers["Location"] = "https://example.com/redirect"
        response._content = b""
        response._content_consumed = True
        return response

    transport.side_effect = redirect_response

    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:

        with pytest.raises(UnsafeOpenAQRequest):
            session.get(
                METADATA_URL,
                allow_redirects=True,
            )

    assert transport.call_count == 1
    assert budget.snapshot()["total_reserved"] == 1


# ============================================================
# FAILED REQUEST ACCOUNTING
# ============================================================


@pytest.mark.parametrize(
    "error_type",
    [
        requests.exceptions.Timeout,
        requests.exceptions.ConnectionError,
    ],
)
def test_failed_request_consumes_budget(budget, transport, error_type):
    transport.side_effect = error_type("Synthetic network failure")

    with BudgetedOpenAQSession(budget, MEASUREMENT_STAGE) as session:

        with pytest.raises(error_type):
            session.get(MEASUREMENT_URL)

    assert transport.call_count == 1
    assert budget.snapshot()["total_reserved"] == 1


def test_explicit_retries_consume_budget(budget, transport):
    transport.side_effect = requests.exceptions.Timeout("Synthetic timeout")

    with BudgetedOpenAQSession(budget, MEASUREMENT_STAGE) as session:

        for _ in range(3):
            with pytest.raises(requests.exceptions.Timeout):
                session.get(MEASUREMENT_URL)

    assert transport.call_count == 3
    assert budget.snapshot()["measurement_reserved"] == 3


# ============================================================
# AUTHENTICATED SESSION FACTORY
# ============================================================


@pytest.mark.parametrize("key", [None, "", "   "])
def test_missing_api_key(budget, transport, monkeypatch, key):
    if key is None:
        monkeypatch.delenv("OPENAQ_API_KEY", raising=False)
    else:
        monkeypatch.setenv("OPENAQ_API_KEY", key)

    with pytest.raises(RuntimeError):
        create_budgeted_session(
            budget=budget,
            stage=METADATA_STAGE,
        )

    assert transport.call_count == 0


def test_authenticated_session(budget, transport, monkeypatch):
    monkeypatch.setenv("OPENAQ_API_KEY", "synthetic-test-key")

    with create_budgeted_session(
        budget=budget,
        stage=METADATA_STAGE,
    ) as session:

        assert isinstance(session, BudgetedOpenAQSession)

        assert session.headers["X-API-Key"] == ("synthetic-test-key")

        assert session.headers["Accept"] == ("application/json")

        assert transport.call_count == 0
