"""One HTTPS Jobs API attempt; no CLI, automatic OAuth or retries."""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import http.client
import json
import re
import signal
import ssl
import threading
from urllib.parse import urlencode, urlsplit

LIVE_HTTP_TRANSPORT_READY = False
LIVE_OAUTH_SESSION_READY = False
WORKSPACE_HOST = "https://dbc-df0f7503-caa3.cloud.databricks.com"
TIMEOUT_SECONDS = 60
MAX_RESPONSE_BYTES = 65536
MAX_REQUEST_BYTES = 16000
_TOKEN = ContextVar("databricks_oauth_session", default=None)


class HTTPTransportError(RuntimeError):
    """Sanitized failure; a reserved operation must not be retried."""


def require(condition, message):
    if not condition:
        raise HTTPTransportError(message)


@dataclass(frozen=True, repr=False)
class _Credential:
    token: str = field(repr=False)
    expiry: datetime
    host: str


def _now():
    return datetime.now(timezone.utc)


@contextmanager
def oauth_session(*, access_token, expires_at_utc, workspace_host, authorized=False):
    """Inject an operator-acquired OAuth token in memory; never refresh it."""
    require(authorized is True and LIVE_OAUTH_SESSION_READY is True,
            "OAuth session is disabled or unauthorized.")
    require(workspace_host == WORKSPACE_HOST, "Unexpected OAuth workspace.")
    require(type(access_token) is str and 1 <= len(access_token) <= 16384
            and re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", access_token) is not None,
            "Invalid OAuth token format.")
    require(type(expires_at_utc) is datetime
            and expires_at_utc.utcoffset() == timedelta(0),
            "UTC OAuth expiration required.")
    require(_TOKEN.get() is None, "Nested OAuth sessions prohibited.")
    now = _now()
    require(now + timedelta(seconds=TIMEOUT_SECONDS + 5) < expires_at_utc
            <= now + timedelta(hours=1), "OAuth expiration outside allowed window.")
    reset = _TOKEN.set(_Credential(access_token, expires_at_utc, workspace_host))
    try:
        yield
    finally:
        _TOKEN.reset(reset)


def require_session():
    require(LIVE_HTTP_TRANSPORT_READY is True and LIVE_OAUTH_SESSION_READY is True,
            "Live HTTP or OAuth transport is disabled.")
    credential = _TOKEN.get()
    require(credential is not None and credential.host == WORKSPACE_HOST,
            "Explicit OAuth session required.")
    require(credential.expiry > _now() + timedelta(seconds=TIMEOUT_SECONDS + 5),
            "OAuth token expires too soon.")
    require(threading.current_thread() is threading.main_thread(),
            "Strict HTTP transport requires the main thread.")
    require(signal.getitimer(signal.ITIMER_REAL) == (0.0, 0.0)
            and signal.getsignal(signal.SIGALRM) in (signal.SIG_DFL, signal.SIG_IGN),
            "An existing process deadline prevents strict HTTP transport.")
    return credential


@contextmanager
def _deadline():
    # A socket timeout alone does not bound DNS or a slow streaming peer.
    original = signal.getsignal(signal.SIGALRM)
    def expired(signum, frame):
        raise HTTPTransportError("Jobs API deadline exceeded.")
    signal.signal(signal.SIGALRM, expired)
    try:
        signal.setitimer(signal.ITIMER_REAL, TIMEOUT_SECONDS)
        yield
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, original)


def _build_request(operation, *, payload=None, run_id=None):
    if operation == "run-now":
        require(type(payload) is bytes and 0 < len(payload) <= MAX_REQUEST_BYTES
                and run_id is None, "Invalid canonical submission payload.")
        return "POST", "/api/2.2/jobs/run-now", payload
    require(payload is None and type(run_id) is int and 0 < run_id <= 2**63 - 1,
            "Invalid Jobs API run identifier.")
    if operation == "get-run":
        return "GET", "/api/2.2/jobs/runs/get?" + urlencode({"run_id": run_id}), None
    if operation == "cancel-run":
        return "POST", "/api/2.2/jobs/runs/cancel", json.dumps(
            {"run_id": run_id}, separators=(",", ":")).encode("ascii")
    raise HTTPTransportError("Unsupported Jobs API operation.")


def request_once(operation, *, payload=None, run_id=None, authorized=False):
    """Internal transport; callers must reserve the existing ledger first."""
    require(authorized is True, "Explicit Jobs API authorization required.")
    credential = require_session()
    method, path, body = _build_request(operation, payload=payload, run_id=run_id)
    headers = {
        "Authorization": "Bearer " + credential.token,
        "Accept": "application/json",
        "Accept-Encoding": "identity",
        "Connection": "close",
    }
    if body is not None:
        headers["Content-Type"] = "application/json"
    connection = None
    response = None
    try:
        with _deadline():
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.load_default_certs()
            context.minimum_version = ssl.TLSVersion.TLSv1_2
            connection = http.client.HTTPSConnection(
                urlsplit(WORKSPACE_HOST).hostname, port=443, timeout=TIMEOUT_SECONDS,
                context=context)
            # One fresh connection and one request; no redirect or retry handler.
            connection.request(method, path, body=body, headers=headers)
            response = connection.getresponse()
            allowed = (200, 204) if operation == "cancel-run" else (200,)
            require(response.status in allowed, "Jobs API returned an unsuccessful status.")
            require(response.getheader("Content-Encoding", "identity").lower() == "identity",
                    "Unsupported response encoding.")
            lengths = response.headers.get_all("Content-Length", [])
            transfer = response.headers.get_all("Transfer-Encoding", [])
            require(len(lengths) <= 1 and len(transfer) <= 1
                    and not (lengths and transfer), "Ambiguous response framing.")
            if transfer:
                require(transfer[0].lower() == "chunked", "Unsupported response framing.")
            if lengths:
                require(re.fullmatch(r"[0-9]{1,10}", lengths[0]) is not None
                        and int(lengths[0]) <= MAX_RESPONSE_BYTES, "Response size limit exceeded.")
            data = response.read(MAX_RESPONSE_BYTES + 1)
            require(type(data) is bytes and len(data) <= MAX_RESPONSE_BYTES,
                    "Response size limit exceeded.")
            if lengths:
                require(len(data) == int(lengths[0]), "Incomplete Jobs API response.")
            require(bool(data) or operation == "cancel-run", "Empty Jobs API response.")
            if data:
                require(response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
                        == "application/json", "Unexpected Jobs API response type.")
            return data
    except HTTPTransportError:
        raise
    except Exception:
        raise HTTPTransportError("Jobs API operation failed; do not retry.") from None
    finally:
        if response is not None:
            try:
                response.close()
            except Exception:
                pass
        if connection is not None:
            try:
                connection.close()
            except Exception:
                pass
