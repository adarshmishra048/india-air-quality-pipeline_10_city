"""One HTTPS Jobs API attempt; no CLI, automatic OAuth or retries."""
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import http.client
import json
import os
from pathlib import Path
import re
import signal
import ssl
import stat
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
    kind: str = "oauth"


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


# PAT authentication is a separate, fail-closed capability.
# A lease is limited to one hour even for a long-lived PAT.
LIVE_PAT_SESSION_READY = False
PAT_AUTHORIZATION_ENV = "DATABRICKS_PAT_SESSION_ENABLED"
PAT_MAX_LIFETIME = timedelta(days=14)
PAT_RENEWAL_WARNING = timedelta(days=3)
PAT_SESSION_LEASE = timedelta(hours=1)
PAT_MIN_REMAINING = timedelta(hours=1)
PAT_TOKEN_FILE = "automation.token"
PAT_METADATA_FILE = "automation.metadata.json"
PAT_METADATA_LIMIT = 4096
PAT_TOKEN_LIMIT = 16385


def _pat_directory():
    return Path.home() / ".config" / "india-air-quality-databricks"


@contextmanager
def _private_pat_directory():
    """Open the canonical owner-only directory; use relative no-follow reads."""
    path = _pat_directory()
    fd = None
    try:
        require(path == path.resolve(strict=True), "Noncanonical PAT directory.")
        # Avoid a user-writable credential directory beneath an insecure parent.
        for parent in (path.parent, path.parent.parent):
            info = parent.lstat()
            require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
                    and not (info.st_mode & 0o022), "Unsafe PAT parent directory.")
        fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        info = os.fstat(fd)
        require(stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid()
                and stat.S_IMODE(info.st_mode) == 0o700,
                "Unsafe PAT directory permissions.")
        yield fd
    except HTTPTransportError:
        raise
    except (OSError, RuntimeError):
        raise HTTPTransportError("Private PAT directory unavailable.") from None
    finally:
        if fd is not None:
            os.close(fd)


def _read_private_at(directory_fd, name, maximum):
    fd = None
    try:
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK,
                     dir_fd=directory_fd)
        info = os.fstat(fd)
        require(stat.S_ISREG(info.st_mode) and info.st_uid == os.getuid()
                and stat.S_IMODE(info.st_mode) == 0o600 and info.st_nlink == 1
                and 0 < info.st_size <= maximum, "Unsafe PAT credential file.")
        with os.fdopen(fd, "rb") as stream:
            fd = None
            data = stream.read(maximum + 1)
            after = os.fstat(stream.fileno())
        require(len(data) == info.st_size and (info.st_size, info.st_mtime_ns, info.st_ctime_ns)
                == (after.st_size, after.st_mtime_ns, after.st_ctime_ns),
                "PAT credential file changed during read.")
        return data
    except HTTPTransportError:
        raise
    except OSError:
        raise HTTPTransportError("Private PAT credential file unavailable.") from None
    finally:
        if fd is not None:
            os.close(fd)


def _read_pat_token(directory_fd):
    data = _read_private_at(directory_fd, PAT_TOKEN_FILE, PAT_TOKEN_LIMIT)
    try:
        value = data.decode("ascii").removesuffix("\n")
    except UnicodeError:
        raise HTTPTransportError("Invalid PAT format.") from None
    require(1 <= len(value) <= 16384
            and re.fullmatch(r"[A-Za-z0-9._~+/-]+=*", value) is not None,
            "Invalid PAT format.")
    return value


def _format_utc(value):
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_pat_time(value):
    require(type(value) is str and len(value) == 20, "Invalid PAT expiry metadata.")
    try:
        parsed = datetime.strptime(value, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
    except ValueError:
        raise HTTPTransportError("Invalid PAT expiry metadata.") from None
    require(_format_utc(parsed) == value, "Invalid PAT expiry metadata.")
    return parsed


def _validate_pat_dates(created, expiry, now):
    require(created <= now and created < expiry <= created + PAT_MAX_LIFETIME,
            "PAT metadata lifetime or clock is invalid.")


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "Duplicate PAT metadata property.")
        result[key] = value
    return result


def _reject_constant(_):
    raise HTTPTransportError("Invalid PAT metadata constant.")


def _build_pat_metadata(*, created_at_utc, expires_at_utc):
    """Local operator attestation, not provider-verified expiry evidence."""
    created, expiry = _parse_pat_time(created_at_utc), _parse_pat_time(expires_at_utc)
    now = _now()
    _validate_pat_dates(created, expiry, now)
    require(expiry > now + PAT_MIN_REMAINING, "PAT expires too soon for a new session.")
    with _private_pat_directory() as fd:
        token = _read_pat_token(fd)
    return {
        "schema_version": 1,
        "workspace_host": WORKSPACE_HOST,
        "created_at_utc": created_at_utc,
        "expires_at_utc": expires_at_utc,
        "token_sha256": hashlib.sha256(token.encode("ascii")).hexdigest(),
        "expiry_source": "OPERATOR_ATTESTED_TOKEN_LISTING",
    }


def _load_pat_bundle():
    """Read local credential and fingerprint-bound expiration metadata."""
    with _private_pat_directory() as fd:
        token = _read_pat_token(fd)
        data = _read_private_at(fd, PAT_METADATA_FILE, PAT_METADATA_LIMIT)
    try:
        metadata = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_object,
                              parse_constant=_reject_constant)
    except (ValueError, UnicodeError, RecursionError):
        raise HTTPTransportError("Invalid PAT expiry metadata.") from None
    require(type(metadata) is dict and set(metadata) == {
        "schema_version", "workspace_host", "created_at_utc", "expires_at_utc",
        "token_sha256", "expiry_source"
    } and type(metadata["schema_version"]) is int and metadata["schema_version"] == 1
        and metadata["workspace_host"] == WORKSPACE_HOST
        and metadata["expiry_source"] == "OPERATOR_ATTESTED_TOKEN_LISTING",
        "Invalid PAT expiry metadata.")
    fingerprint = metadata["token_sha256"]
    require(type(fingerprint) is str and re.fullmatch(r"[a-f0-9]{64}", fingerprint)
            and hmac.compare_digest(fingerprint, hashlib.sha256(token.encode("ascii")).hexdigest()),
            "PAT and expiry metadata do not match.")
    created, expiry = _parse_pat_time(metadata["created_at_utc"]), _parse_pat_time(metadata["expires_at_utc"])
    now = _now()
    _validate_pat_dates(created, expiry, now)
    return _Credential(token, expiry, WORKSPACE_HOST, "pat")


def pat_credential_status():
    """Local-only renewal check. Never returns credential or fingerprint."""
    try:
        credential = _load_pat_bundle()
        remaining = credential.expiry - _now()
        status = ("EXPIRED" if remaining <= timedelta(0)
                  else "TOO_CLOSE_TO_EXPIRY" if remaining <= PAT_MIN_REMAINING
                  else "RENEWAL_DUE" if remaining <= PAT_RENEWAL_WARNING
                  else "READY")
        return {"status": status, "expires_at_utc": _format_utc(credential.expiry),
                "new_session_eligible": remaining > PAT_MIN_REMAINING,
                "expiry_source": "OPERATOR_ATTESTED_TOKEN_LISTING"}
    except HTTPTransportError:
        return {"status": "INVALID_OR_UNAVAILABLE", "expires_at_utc": None,
                "new_session_eligible": False, "expiry_source": None}


def _pat_authorized():
    return (LIVE_PAT_SESSION_READY is True
            and os.environ.get(PAT_AUTHORIZATION_ENV) == "true")


@contextmanager
def pat_session(*, workspace_host, authorized=False):
    """Local PAT session; no network, OAuth login, refresh or implicit activation."""
    require(authorized is True and _pat_authorized(),
            "PAT session is disabled or unauthorized.")
    require(LIVE_HTTP_TRANSPORT_READY is True, "Live HTTP transport is disabled.")
    require(workspace_host == WORKSPACE_HOST, "Unexpected PAT workspace.")
    require(_TOKEN.get() is None, "Nested credential sessions prohibited.")
    credential = _load_pat_bundle()
    now = _now()
    require(credential.expiry > now + PAT_MIN_REMAINING,
            "PAT expires too soon for a new session.")
    # Never extend the actual PAT lifetime. Keep a bounded process-local lease.
    reset = _TOKEN.set(_Credential(credential.token,
                                  min(credential.expiry, now + PAT_SESSION_LEASE),
                                  credential.host, "pat"))
    try:
        yield
    finally:
        _TOKEN.reset(reset)


def require_session():
    require(LIVE_HTTP_TRANSPORT_READY is True, "Live HTTP transport is disabled.")
    credential = _TOKEN.get()
    require(credential is not None and credential.host == WORKSPACE_HOST,
            "Explicit OAuth session or PAT session required.")
    if credential.kind == "oauth":
        require(LIVE_OAUTH_SESSION_READY is True, "Live OAuth transport is disabled.")
        require(credential.expiry > _now() + timedelta(seconds=TIMEOUT_SECONDS + 5),
                "OAuth token expires too soon.")
    elif credential.kind == "pat":
        require(_pat_authorized(), "PAT session authorization revoked.")
        require(credential.expiry > _now() + timedelta(seconds=TIMEOUT_SECONDS + 5),
                "PAT session expires too soon.")
    else:
        raise HTTPTransportError("Unknown credential session type.")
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
