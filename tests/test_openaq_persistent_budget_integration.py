"""Offline integration tests for cumulative and per-run request limits."""

from datetime import datetime, timezone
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
from openaq_request_ledger import OpenAQRequestLedger, RequestLedgerError
from openaq_budgeted_session import BudgetedOpenAQSession

URL = "https://api.openaq.org/v3/locations/6942/sensors"


@pytest.fixture(autouse=True)
def offline(monkeypatch):
    def blocked(*args, **kwargs):
        raise AssertionError("Unexpected transport invocation")

    monkeypatch.setattr(HTTPAdapter, "send", blocked)
    monkeypatch.setattr(
        OpenAQRequestLedger,
        "_utc_now",
        staticmethod(lambda: datetime(2026, 12, 29, 12, tzinfo=timezone.utc)),
    )


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "usage.sqlite3"
    OpenAQRequestLedger.initialize(path)
    return OpenAQRequestLedger(path, authorized=True)


@pytest.fixture
def budget(ledger):
    return OpenAQRequestBudget(authorized=True, request_ledger=ledger)


def test_legacy_budget():
    budget = OpenAQRequestBudget(authorized=True)
    assert not budget.persistent_accounting_enabled
    assert budget.cumulative_snapshot() is None


def test_invalid_ledger():
    with pytest.raises(TypeError):
        OpenAQRequestBudget(request_ledger=object())


def test_unauthorized_ledger(tmp_path):
    ledger = OpenAQRequestLedger.initialize(tmp_path / "usage.sqlite3")
    with pytest.raises(RequestAuthorizationError):
        OpenAQRequestBudget(authorized=True, request_ledger=ledger)


def test_unauthorized_budget(ledger):
    budget = OpenAQRequestBudget(request_ledger=ledger)
    with pytest.raises(RequestAuthorizationError):
        budget.reserve(METADATA_STAGE)
    assert ledger.snapshot()["daily_reserved"] == 0


def test_combined_accounting(budget, ledger):
    assert budget.persistent_accounting_enabled
    budget.reserve(METADATA_STAGE)
    budget.reserve(MEASUREMENT_STAGE)
    assert budget.snapshot()["total_reserved"] == 2
    assert ledger.snapshot()["daily_reserved"] == 2
    assert budget.cumulative_snapshot()["monthly_reserved"] == 2


def test_stage_limit_does_not_consume_ledger(budget, ledger):
    for _ in range(20):
        budget.reserve(METADATA_STAGE)
    with pytest.raises(RequestBudgetExceeded):
        budget.reserve(METADATA_STAGE)
    assert ledger.snapshot()["daily_reserved"] == 20


def test_total_limit_does_not_consume_ledger(ledger):
    budget = OpenAQRequestBudget(
        metadata_limit=2,
        measurement_limit=2,
        total_limit=2,
        authorized=True,
        request_ledger=ledger,
    )
    budget.reserve(METADATA_STAGE)
    budget.reserve(MEASUREMENT_STAGE)
    with pytest.raises(RequestBudgetExceeded):
        budget.reserve(METADATA_STAGE)
    assert ledger.snapshot()["daily_reserved"] == 2


def test_revocation(budget, ledger):
    budget.reserve(METADATA_STAGE)
    budget.revoke()
    with pytest.raises(RequestAuthorizationError):
        budget.reserve(METADATA_STAGE)
    assert ledger.snapshot()["daily_reserved"] == 1
    assert budget.cumulative_snapshot()["authorized"] is False


def test_multiple_run_budgets(ledger):
    first = OpenAQRequestBudget(authorized=True, request_ledger=ledger)
    second = OpenAQRequestBudget(authorized=True, request_ledger=ledger)
    for _ in range(30):
        first.reserve(MEASUREMENT_STAGE)
    for _ in range(20):
        second.reserve(METADATA_STAGE)
    with pytest.raises(RequestBudgetExceeded):
        second.reserve(MEASUREMENT_STAGE)
    assert second.snapshot()["total_reserved"] == 20
    assert ledger.snapshot()["daily_reserved"] == 50


def test_commit_before_transport(budget, ledger):
    def synthetic_send(adapter, request, **kwargs):
        assert ledger.snapshot()["daily_reserved"] == 1
        assert budget.snapshot()["total_reserved"] == 1
        response = requests.Response()
        response.status_code = 200
        response._content = b"{}"
        response.url = request.url
        response.request = request
        return response

    with patch.object(HTTPAdapter, "send", synthetic_send):
        with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:
            assert session.get(URL).status_code == 200


def test_exhausted_ledger_blocks_transport(budget, ledger):
    for _ in range(50):
        ledger.reserve(METADATA_STAGE)
    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:
        with pytest.raises(RequestBudgetExceeded):
            session.get(URL)
    assert budget.snapshot()["total_reserved"] == 0


def test_missing_ledger_blocks_transport(tmp_path, budget):
    (tmp_path / "usage.sqlite3").unlink()
    with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:
        with pytest.raises(RequestLedgerError):
            session.get(URL)
    assert budget.snapshot()["total_reserved"] == 0


def test_transport_failure_not_refunded(budget, ledger):
    with patch.object(HTTPAdapter, "send", side_effect=requests.Timeout):
        with BudgetedOpenAQSession(budget, METADATA_STAGE) as session:
            with pytest.raises(requests.Timeout):
                session.get(URL)
    assert budget.snapshot()["total_reserved"] == 1
    assert ledger.snapshot()["daily_reserved"] == 1
