"""HTTP replacement for retired CLI subprocess safety tests."""
import signal
import time
import pytest
from databricks_integration import job_transport as t
from databricks_integration import job_http_transport as http
from tests.test_batch5_databricks_http import no_external, enabled, session, fixture_response


@pytest.fixture
def bridge(monkeypatch, enabled):
    monkeypatch.setattr(t, "LIVE_TRANSPORT_READY", True)
    monkeypatch.setenv(t.AUTHORIZATION_ENV, "true")
    monkeypatch.setenv(t.h.AUTHORIZATION_ENV, "true")
    return t.build_monitor_command(123)


@pytest.mark.parametrize("size", [1, 4096, 65535, 65536])
def test_response_bytes_preserved(bridge, monkeypatch, size):
    body = b"x" * size
    _, conn, response = fixture_response(monkeypatch, body=body)
    with session():
        assert t.execute_cli(bridge, authorized=True) == body
    response.read.assert_called_once_with(http.MAX_RESPONSE_BYTES + 1)
    response.close.assert_called_once()
    conn.close.assert_called_once()


@pytest.mark.parametrize("gate", ["transport", "authorization", "descriptor", "session", "http", "oauth"])
def test_gate_before_connection(bridge, monkeypatch, gate):
    factory, _, _ = fixture_response(monkeypatch)
    command, authorized = bridge, True
    if gate == "transport":
        monkeypatch.setattr(t, "LIVE_TRANSPORT_READY", False)
    elif gate == "authorization":
        authorized = False
    elif gate == "descriptor":
        command += ("--debug",)
    if gate == "session":
        with pytest.raises(t.JobTransportError):
            t.execute_cli(command, authorized=authorized)
    else:
        with session():
            if gate == "http":
                monkeypatch.setattr(http, "LIVE_HTTP_TRANSPORT_READY", False)
            elif gate == "oauth":
                monkeypatch.setattr(http, "LIVE_OAUTH_SESSION_READY", False)
            with pytest.raises(t.JobTransportError):
                t.execute_cli(command, authorized=authorized)
    factory.assert_not_called()


@pytest.mark.parametrize("phase", ["request", "getresponse", "read"])
@pytest.mark.parametrize("error", [OSError, TimeoutError, KeyboardInterrupt])
def test_failure_cleanup_no_retry(bridge, monkeypatch, phase, error):
    factory, conn, response = fixture_response(monkeypatch)
    target = response if phase == "read" else conn
    getattr(target, phase).side_effect = error("offline-fixture-token")
    expected = KeyboardInterrupt if error is KeyboardInterrupt else t.JobTransportError
    with session(), pytest.raises(expected) as exc:
        t.execute_cli(bridge, authorized=True)
    if error is not KeyboardInterrupt:
        assert "offline-fixture-token" not in str(exc.value)
    factory.assert_called_once()
    conn.request.assert_called_once()
    conn.close.assert_called_once()
    if phase == "read":
        response.close.assert_called_once()


def test_absolute_deadline_and_cleanup(bridge, monkeypatch):
    _, conn, response = fixture_response(monkeypatch)
    monkeypatch.setattr(http, "TIMEOUT_SECONDS", 0.05)
    response.read.side_effect = lambda size: time.sleep(2)
    previous = signal.getsignal(signal.SIGALRM)
    with session(), pytest.raises(t.JobTransportError, match="deadline exceeded"):
        t.execute_cli(bridge, authorized=True)
    assert signal.getitimer(signal.ITIMER_REAL) == (0.0, 0.0)
    assert signal.getsignal(signal.SIGALRM) == previous
    conn.request.assert_called_once()
    response.close.assert_called_once()
    conn.close.assert_called_once()


def test_existing_deadline_blocks_connection(bridge, monkeypatch):
    factory, _, _ = fixture_response(monkeypatch)
    with session():
        previous = signal.getsignal(signal.SIGALRM)
        signal.signal(signal.SIGALRM, signal.SIG_IGN)
        try:
            signal.setitimer(signal.ITIMER_REAL, 10)
            with pytest.raises(t.JobTransportError, match="existing process deadline"):
                t.execute_cli(bridge, authorized=True)
        finally:
            signal.setitimer(signal.ITIMER_REAL, 0)
            signal.signal(signal.SIGALRM, previous)
    factory.assert_not_called()


def test_empty_response_rejected(bridge, monkeypatch):
    _, conn, response = fixture_response(monkeypatch, body=b"")
    with session(), pytest.raises(t.JobTransportError, match="Empty Jobs API response"):
        t.execute_cli(bridge, authorized=True)
    conn.request.assert_called_once()
    response.close.assert_called_once()
    conn.close.assert_called_once()
