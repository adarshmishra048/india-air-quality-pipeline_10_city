"""Offline protocol tests: no real socket, CLI, OAuth or persistent ledger."""
from datetime import timedelta
from email.message import Message
import http.client
import socket
import subprocess
from unittest.mock import Mock
import pytest
from databricks_integration import job_http_transport as t


@pytest.fixture(autouse=True)
def no_external(monkeypatch):
    def forbidden(*args, **kwargs):
        pytest.fail("Unexpected real external operation")
    monkeypatch.setattr(socket.socket, "connect", forbidden)
    monkeypatch.setattr(socket, "create_connection", forbidden)
    monkeypatch.setattr(subprocess, "Popen", forbidden)


@pytest.fixture
def enabled(monkeypatch):
    monkeypatch.setattr(t, "LIVE_HTTP_TRANSPORT_READY", True)
    monkeypatch.setattr(t, "LIVE_OAUTH_SESSION_READY", True)


def session(**overrides):
    kwargs = dict(access_token="offline-fixture-token", expires_at_utc=t._now()+timedelta(minutes=30),
                  workspace_host=t.WORKSPACE_HOST, authorized=True)
    kwargs.update(overrides)
    return t.oauth_session(**kwargs)


def fixture_response(monkeypatch, *, status=200, body=b'{"run_id":123}', headers=None):
    response = Mock()
    response.status = status
    response.headers = Message()
    for name, value in (headers if headers is not None else
                        [("Content-Type", "application/json"), ("Content-Length", str(len(body)))]):
        response.headers.add_header(name, value)
    response.getheader.side_effect = response.headers.get
    response.read.return_value = body
    connection = Mock()
    connection.getresponse.return_value = response
    factory = Mock(return_value=connection)
    monkeypatch.setattr(http.client, "HTTPSConnection", factory)
    return factory, connection, response


def test_disabled():
    with pytest.raises(t.HTTPTransportError):
        with session():
            pytest.fail("Disabled OAuth accepted")
    with pytest.raises(t.HTTPTransportError):
        t.request_once("get-run", run_id=1, authorized=True)


@pytest.mark.parametrize("override", [
    {"authorized": False}, {"authorized": 1}, {"workspace_host": "https://wrong.invalid"},
    {"access_token": "bad\r\nheader"}, {"access_token": ""},
])
def test_invalid_oauth(enabled, override):
    with pytest.raises(t.HTTPTransportError):
        with session(**override):
            pytest.fail("Bad OAuth session accepted")


def test_expiration_and_scope(enabled):
    with pytest.raises(t.HTTPTransportError):
        with session(expires_at_utc=t._now()+timedelta(seconds=30)):
            pytest.fail("Short-lived token accepted")
    with session():
        assert "offline-fixture-token" not in repr(t.require_session())
        with pytest.raises(t.HTTPTransportError):
            with session():
                pytest.fail("Nested session accepted")
    with pytest.raises(t.HTTPTransportError):
        t.require_session()


@pytest.mark.parametrize("op,method,path,body",[
    ("run-now","POST","/api/2.2/jobs/run-now",b'{"idempotency_token":"unchanged"}'),
    ("get-run","GET","/api/2.2/jobs/runs/get?run_id=123",None),
    ("cancel-run","POST","/api/2.2/jobs/runs/cancel",b'{"run_id":123}'),
])
def test_exact_request(enabled, monkeypatch, op, method,path,body):
    factory, conn, res = fixture_response(monkeypatch)
    with session():
        kwargs = {"payload":body} if op=="run-now" else {"run_id":123}
        assert t.request_once(op, authorized=True, **kwargs)==b'{"run_id":123}'
    factory.assert_called_once()
    conn.request.assert_called_once()
    args, kw = conn.request.call_args
    assert args == (method,path)
    assert kw["body"] == body
    assert kw["headers"]["Authorization"]=="Bearer offline-fixture-token"
    assert kw["headers"]["Accept-Encoding"]=="identity"
    assert factory.call_args.args[0] == t.WORKSPACE_HOST.split("//")[1]
    assert factory.call_args.kwargs["context"].check_hostname
    conn.close.assert_called_once()


@pytest.mark.parametrize("status", [301,302,307,308,401,403,429,500,503])
def test_no_retry_or_redirect(enabled, monkeypatch, status):
    factory, conn, response = fixture_response(monkeypatch,status=status)
    with session(), pytest.raises(t.HTTPTransportError):
        t.request_once("get-run",run_id=1,authorized=True)
    factory.assert_called_once()
    conn.request.assert_called_once()
    response.read.assert_not_called()


@pytest.mark.parametrize("headers,body", [
    ([("Content-Encoding","gzip")], b"{}"),
    ([("Content-Length","2"),("Content-Length","2")], b"{}"),
    ([("Content-Length","2"),("Transfer-Encoding","chunked")], b"{}"),
    ([("Content-Length","9")], b"{}"),
    ([("Content-Length","65537")], b"{}"),
    ([("Content-Type","text/html")], b"{}"),
    ([("Content-Type","application/json")], b"x"*65537),
])
def test_invalid_response(enabled, monkeypatch, headers, body):
    _, conn, _ = fixture_response(monkeypatch,headers=headers,body=body)
    with session(), pytest.raises(t.HTTPTransportError):
        t.request_once("get-run",run_id=1,authorized=True)
    conn.request.assert_called_once()
    conn.close.assert_called_once()


def test_timeout_sanitized(enabled, monkeypatch):
    _, conn, _ = fixture_response(monkeypatch)
    conn.request.side_effect = TimeoutError("offline-fixture-token")
    with session(), pytest.raises(t.HTTPTransportError) as exc:
        t.request_once("get-run",run_id=1,authorized=True)
    assert "offline-fixture-token" not in str(exc.value)
    conn.request.assert_called_once()


def test_cancel_empty(enabled, monkeypatch):
    _, conn, _ = fixture_response(monkeypatch,status=204,body=b"",headers=[])
    with session():
        assert t.request_once("cancel-run",run_id=123,authorized=True)==b""
    conn.request.assert_called_once()


def test_gate_before_connection(enabled, monkeypatch):
    factory, _, _ = fixture_response(monkeypatch)
    with pytest.raises(t.HTTPTransportError):
        t.request_once("get-run",run_id=1,authorized=True)
    with session(), pytest.raises(t.HTTPTransportError):
        t.request_once("get-run",run_id=1,authorized=False)
    factory.assert_not_called()


@pytest.mark.parametrize("operation", ["get-run", "cancel-run"])
def test_existing_descriptor_bridge(enabled, monkeypatch, operation):
    from databricks_integration import job_transport as bridge
    monkeypatch.setattr(bridge, "authorize", lambda authorized: None)
    factory, conn, _ = fixture_response(monkeypatch)
    command = (bridge.build_monitor_command(123) if operation == "get-run"
               else bridge.build_cancel_command(123))
    with session():
        bridge.validate_executable()
        assert bridge.execute_cli(command, authorized=True) == b'{"run_id":123}'
    factory.assert_called_once()
    conn.request.assert_called_once()


def test_existing_submission_descriptor_bridge(enabled, monkeypatch):
    from databricks_integration import job_transport as bridge
    monkeypatch.setattr(bridge, "authorize", lambda authorized: None)
    monkeypatch.setattr(bridge, "require_pipeline_unpaused", lambda: None)
    # The existing command validator owns schema/checksum validation. Here we
    # test only byte preservation at the bridge, without production artifacts.
    canonical = '{"idempotency_token":"original-token","job_id":123}'
    command = (str(bridge.CLI_PATH), "jobs", "run-now", "--json", canonical,
               "--no-wait", "--profile", bridge.h.AUTH_PROFILE, "--output", "json")
    monkeypatch.setattr(bridge, "validate_command", lambda value: value)
    _, conn, _ = fixture_response(monkeypatch)
    with session():
        bridge.execute_cli(command, authorized=True)
    conn.request.assert_called_once()
    assert conn.request.call_args.kwargs["body"] == canonical.encode("utf-8")
