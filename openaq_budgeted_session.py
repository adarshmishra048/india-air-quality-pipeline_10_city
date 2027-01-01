"""Budget-protected HTTP sessions for OpenAQ."""

import logging
import os
import re

from urllib.parse import urlsplit

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from notifications import openaq_quota_collector as oqc

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestBudgetError,
    METADATA_STAGE,
    MEASUREMENT_STAGE,
)

LOGGER = logging.getLogger(__name__)


class UnsafeOpenAQRequest(RequestBudgetError):
    """Raised when a request violates transport safety rules."""


class BudgetedOpenAQAdapter(HTTPAdapter):
    """Reserve one budget unit before each permitted HTTP attempt."""

    def __init__(self, budget, stage):

        if not isinstance(budget, OpenAQRequestBudget):
            raise TypeError("Invalid OpenAQ request budget.")

        if stage not in (METADATA_STAGE, MEASUREMENT_STAGE):
            raise ValueError("Invalid OpenAQ request stage.")

        self._budget = budget
        self._stage = stage

        super().__init__(
            max_retries=Retry(
                total=0,
                connect=0,
                read=0,
                redirect=0,
                status=0,
                other=0,
            )
        )

    def _validate_request(self, request):

        if request.method != "GET":
            raise UnsafeOpenAQRequest("Only GET requests are permitted.")

        url = urlsplit(request.url)

        if url.scheme != "https" or url.netloc != "api.openaq.org" or url.fragment:
            raise UnsafeOpenAQRequest("Unapproved OpenAQ endpoint.")

        if self._stage == METADATA_STAGE:
            pattern = r"/v3/locations/[1-9][0-9]*/sensors"
        else:
            pattern = r"/v3/sensors/[1-9][0-9]*/measurements"

        if re.fullmatch(pattern, url.path) is None:
            raise UnsafeOpenAQRequest("Endpoint does not match the request stage.")

    def send(self, request, **kwargs):

        self._validate_request(request)

        if kwargs.get("verify", True) is not True:
            raise UnsafeOpenAQRequest("TLS certificate verification is required.")

        if kwargs.get("proxies"):
            raise UnsafeOpenAQRequest("Proxy connections are not permitted.")

        # Reserve before entering the HTTP transport.
        # Failed attempts are deliberately not refunded.
        self._budget.reserve(self._stage)

        # Perform the original HTTP attempt.
        response = super().send(request, **kwargs)

        # Collect quota evidence passively when enabled.
        # No additional HTTP requests are performed.
        if oqc.LIVE_OPENAQ_QUOTA_COLLECTION_READY is True:

            try:

                observation = oqc.record_response_quota(
                    response,
                    authorized=True,
                )

                response.openaq_quota_observation = observation

            except Exception:

                # Monitoring failures must not trigger
                # duplicate extraction requests.
                # Do not log credentials or response contents.
                LOGGER.warning("OpenAQ quota evidence collection failed.")

        return response


class BudgetedOpenAQSession(requests.Session):
    """Restrict requests to approved OpenAQ endpoints."""

    def __init__(self, budget, stage):

        super().__init__()

        self.trust_env = False
        self.verify = True

        adapter = BudgetedOpenAQAdapter(
            budget=budget,
            stage=stage,
        )

        # Remove default, unprotected adapters.
        for existing_adapter in self.adapters.values():
            existing_adapter.close()

        self.adapters.clear()

        self.mount("https://", adapter)

    def send(self, request, **kwargs):

        # Prevent automatic redirect requests.
        kwargs["allow_redirects"] = False

        response = super().send(request, **kwargs)

        if 300 <= response.status_code < 400:

            response.close()

            raise UnsafeOpenAQRequest("HTTP redirects are not permitted.")

        return response


def create_budgeted_session(*, budget, stage):
    """Create an authenticated, budget-protected OpenAQ session."""

    api_key = os.getenv("OPENAQ_API_KEY")

    if not api_key or not api_key.strip():
        raise RuntimeError("OPENAQ_API_KEY environment variable is not set.")

    session = BudgetedOpenAQSession(
        budget=budget,
        stage=stage,
    )

    session.headers.update(
        {
            "X-API-Key": api_key,
            "Accept": "application/json",
        }
    )

    return session
