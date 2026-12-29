"""Offline integration tests for Databricks monitoring and cancellation."""

from __future__ import annotations

import json

from types import SimpleNamespace
from unittest.mock import Mock

import pytest

from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from databricks_integration import job_transport as t
from databricks_integration import job_monitor as m
from databricks_integration import job_cancel as c

from tests.test_daily_transport_advanced import environment
from tests.test_daily_handoff import successful_batch

from tests.test_databricks_job_ledger import (
    evidence,
    RUN_ID,
)

from tests.test_databricks_job_transport import (
    prohibit_real_execution,
    authorized,
    submission_environment,
    submit,
    job_state,
)

# ============================================================
# TEST HELPERS
# ============================================================


def response(
    lifecycle,
    result=None,
    *,
    run_id=RUN_ID,
    job_id=h.JOB_ID,
):
    """Construct a synthetic monitoring response."""

    state = {
        "life_cycle_state": lifecycle,
    }

    if result is not None:
        state["result_state"] = result

    return json.dumps(
        {
            "job_id": job_id,
            "run_id": run_id,
            "state": state,
        }
    ).encode("utf-8")


class FakeClock:
    """Deterministic monotonic clock without real sleeping."""

    def __init__(self):
        self.current = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.current

    def sleep(self, seconds):
        assert seconds >= 0

        self.sleeps.append(seconds)
        self.current += seconds

    def advance(self, seconds):
        assert seconds >= 0

        self.current += seconds


# ============================================================
# FIXTURES
# ============================================================


@pytest.fixture
def clock(monkeypatch):
    fake = FakeClock()

    # Replace only the monitor module's time reference.
    # Do not modify the global Python time module.
    monkeypatch.setattr(
        m,
        "time",
        SimpleNamespace(
            monotonic=fake.monotonic,
            sleep=fake.sleep,
        ),
    )

    return fake


@pytest.fixture
def execution(submission_environment, clock):
    env = submission_environment

    submission = submit(env)

    assert submission.run_id == RUN_ID

    assert job_state(env)["status"] == "SUBMITTED"

    # Exclude the initial submission from subsequent
    # monitoring and cancellation call counts.
    env["execute"].reset_mock()

    env["submission"] = submission
    env["clock"] = clock

    return env


def monitor(env, *, authorized=True):
    return m.monitor_daily_job(
        env["submission"],
        authorized=authorized,
    )


def cancel(env, *, authorized=True):
    return c.cancel_daily_job(
        env["submission"],
        authorized=authorized,
    )


# ============================================================
# MONITORING RESPONSE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "lifecycle",
    [
        "QUEUED",
        "PENDING",
        "RUNNING",
        "TERMINATING",
        "BLOCKED",
        "WAITING_FOR_RETRY",
    ],
)
def test_active_monitoring_response(lifecycle):
    status = m.parse_monitor_response(
        response(lifecycle),
        expected_run_id=RUN_ID,
    )

    assert status.lifecycle_state == lifecycle
    assert status.terminal is False
    assert status.successful is False


def test_successful_monitoring_response():
    status = m.parse_monitor_response(
        response("TERMINATED", "SUCCESS"),
        expected_run_id=RUN_ID,
    )

    assert status.terminal is True
    assert status.successful is True
    assert status.result_state == "SUCCESS"


@pytest.mark.parametrize(
    "lifecycle,result",
    [
        ("TERMINATED", "FAILED"),
        ("TERMINATED", "TIMEDOUT"),
        ("TERMINATED", "CANCELED"),
        ("TERMINATED", "SUCCESS_WITH_FAILURES"),
        ("TERMINATED", "UPSTREAM_FAILED"),
        ("TERMINATED", "UPSTREAM_CANCELED"),
        ("SKIPPED", None),
        ("INTERNAL_ERROR", None),
    ],
)
def test_unsuccessful_monitoring_response(
    lifecycle,
    result,
):
    status = m.parse_monitor_response(
        response(lifecycle, result),
        expected_run_id=RUN_ID,
    )

    assert status.terminal is True
    assert status.successful is False


@pytest.mark.parametrize(
    "payload",
    [
        None,
        "",
        b"",
        b"not-json",
        b"null",
        b"[]",
        b"{}",
        b"\xff\xfe",
        b"x" * (t.MAX_STDOUT_BYTES + 1),
        response("UNKNOWN"),
        response("TERMINATED"),
        response("TERMINATED", "UNKNOWN"),
        response("RUNNING", "SUCCESS"),
        response("SKIPPED", "SUCCESS"),
        response("INTERNAL_ERROR", "SUCCESS"),
        response("RUNNING", run_id=RUN_ID + 1),
        response("RUNNING", run_id=True),
        response("RUNNING", run_id="123456789"),
        response("RUNNING", job_id=-1),
        response("RUNNING", job_id=True),
    ],
)
def test_invalid_monitoring_response(payload):
    with pytest.raises(m.JobMonitorError):
        m.parse_monitor_response(
            payload,
            expected_run_id=RUN_ID,
        )


# ============================================================
# MONITORING COORDINATION
# ============================================================


def test_successful_monitoring(execution):
    execution["execute"].return_value = response(
        "TERMINATED",
        "SUCCESS",
    )

    result = monitor(execution)

    assert result.status == "COMPLETED"
    assert result.run_id == RUN_ID
    assert result.monitor_attempts == 1
    assert result.result_state == "SUCCESS"

    current = job_state(execution)

    assert current["status"] == "COMPLETED"
    assert current["monitor_attempts"] == 1
    assert current["monitor_pending"] is False

    execution["execute"].assert_called_once_with(
        t.build_monitor_command(RUN_ID),
        authorized=True,
    )


def test_multiple_monitoring_polls(execution):
    execution["execute"].side_effect = [
        response("QUEUED"),
        response("PENDING"),
        response("RUNNING"),
        response("TERMINATING", "SUCCESS"),
        response("TERMINATED", "SUCCESS"),
    ]

    result = monitor(execution)

    assert result.status == "COMPLETED"
    assert result.monitor_attempts == 5

    assert execution["execute"].call_count == 5

    assert execution["clock"].sleeps == [
        30,
        30,
        30,
        30,
    ]

    assert result.elapsed_seconds == 120

    current = job_state(execution)

    assert current["status"] == "COMPLETED"
    assert current["monitor_attempts"] == 5
    assert current["monitor_pending"] is False


@pytest.mark.parametrize(
    "lifecycle,result_state",
    [
        ("TERMINATED", "FAILED"),
        ("TERMINATED", "TIMEDOUT"),
        ("TERMINATED", "CANCELED"),
        ("SKIPPED", None),
        ("INTERNAL_ERROR", None),
    ],
)
def test_failed_monitoring(
    execution,
    lifecycle,
    result_state,
):
    execution["execute"].return_value = response(
        lifecycle,
        result_state,
    )

    result = monitor(execution)

    assert result.status == "FAILED"
    assert result.monitor_attempts == 1

    current = job_state(execution)

    assert current["status"] == "FAILED"
    assert current["monitor_attempts"] == 1
    assert current["monitor_pending"] is False

    assert execution["execute"].call_count == 1


def test_monitor_reservation_precedes_cli(execution):
    def execute(command, *, authorized):
        current = job_state(execution)

        assert current["status"] == "MONITORING"
        assert current["monitor_pending"] is True
        assert current["monitor_attempts"] == 1

        assert command == t.build_monitor_command(RUN_ID)

        assert authorized is True

        return response(
            "TERMINATED",
            "SUCCESS",
        )

    execution["execute"].side_effect = execute

    result = monitor(execution)

    assert result.status == "COMPLETED"


def test_active_poll_confirmed_before_next_poll(
    execution,
):
    observed = []

    def execute(command, *, authorized):
        current = job_state(execution)

        assert current["monitor_pending"] is True

        observed.append(current["monitor_attempts"])

        if len(observed) == 1:
            return response("RUNNING")

        return response(
            "TERMINATED",
            "SUCCESS",
        )

    execution["execute"].side_effect = execute

    result = monitor(execution)

    assert observed == [1, 2]
    assert result.status == "COMPLETED"

    assert execution["clock"].sleeps == [30]


def test_monitor_result_disables_automatic_retry(
    execution,
):
    execution["execute"].return_value = response(
        "TERMINATED",
        "SUCCESS",
    )

    result = monitor(execution)

    assert result.automatic_retry_enabled is False
    assert result.automatic_resume_enabled is False


# ============================================================
# MONITORING AUTHORIZATION
# ============================================================


@pytest.mark.parametrize(
    "value",
    [
        False,
        None,
        0,
        1,
        "true",
        "True",
    ],
)
def test_unauthorized_monitoring(execution, value):
    with pytest.raises(t.JobTransportError):
        monitor(
            execution,
            authorized=value,
        )

    execution["execute"].assert_not_called()

    current = job_state(execution)

    assert current["status"] == "SUBMITTED"
    assert current["monitor_attempts"] == 0


def test_disabled_monitoring_transport(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    with pytest.raises(t.JobTransportError):
        monitor(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["monitor_attempts"] == 0


# ============================================================
# MONITORING FAILURE HANDLING
# ============================================================


@pytest.mark.parametrize(
    "failure",
    [
        t.JobTransportError("Synthetic timeout."),
        OSError("Synthetic process failure."),
        RuntimeError("Synthetic unexpected failure."),
    ],
)
def test_monitoring_transport_failure(
    execution,
    failure,
):
    execution["execute"].side_effect = failure

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1
    assert current["monitor_pending"] is True

    assert execution["execute"].call_count == 1


def test_invalid_response_preserves_monitor_reservation(
    execution,
):
    execution["execute"].return_value = b"not-json"

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1
    assert current["monitor_pending"] is True


def test_interrupted_monitoring(execution):
    execution["execute"].side_effect = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        monitor(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1
    assert current["monitor_pending"] is True


def test_monitoring_system_exit(execution):
    execution["execute"].side_effect = SystemExit()

    with pytest.raises(SystemExit):
        monitor(execution)

    assert job_state(execution)["status"] == "UNCERTAIN"


def test_completed_job_cannot_be_monitored_again(
    execution,
):
    execution["execute"].return_value = response(
        "TERMINATED",
        "SUCCESS",
    )

    monitor(execution)

    execution["execute"].reset_mock()

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["monitor_attempts"] == 1


def test_uncertain_monitoring_cannot_retry(execution):
    execution["execute"].return_value = b"invalid"

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].reset_mock()

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["monitor_attempts"] == 1


# ============================================================
# CANCELLATION RESPONSE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"{}",
        b"{ }",
    ],
)
def test_valid_cancellation_response(payload):
    assert c.parse_cancel_response(payload) is True


@pytest.mark.parametrize(
    "payload",
    [
        None,
        "",
        "{}",
        b"not-json",
        b"null",
        b"[]",
        b"true",
        b"false",
        b"123",
        b'"success"',
        b'{"status":"ok"}',
        b"\xff\xfe",
        b"x" * (t.MAX_STDOUT_BYTES + 1),
    ],
)
def test_invalid_cancellation_response(payload):
    with pytest.raises(c.JobCancelError):
        c.parse_cancel_response(payload)


# ============================================================
# CANCELLATION COORDINATION
# ============================================================


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"{}",
    ],
)
def test_successful_cancellation(
    execution,
    payload,
):
    execution["execute"].return_value = payload

    result = cancel(execution)

    assert result.status == "CANCEL_REQUESTED"
    assert result.run_id == RUN_ID
    assert result.cancel_attempts == 1

    assert result.cancellation_acknowledged is True
    assert result.termination_confirmed is False

    assert result.automatic_retry_enabled is False
    assert result.automatic_resume_enabled is False

    current = job_state(execution)

    assert current["status"] == "CANCEL_REQUESTED"
    assert current["cancel_attempts"] == 1
    assert current["cancel_pending"] is False

    execution["execute"].assert_called_once_with(
        t.build_cancel_command(RUN_ID),
        authorized=True,
    )


def test_cancel_reservation_precedes_cli(execution):
    def execute(command, *, authorized):
        current = job_state(execution)

        assert current["status"] == "CANCEL_REQUESTED"
        assert current["cancel_pending"] is True
        assert current["cancel_attempts"] == 1

        assert command == t.build_cancel_command(RUN_ID)

        assert authorized is True

        return b"{}"

    execution["execute"].side_effect = execute

    result = cancel(execution)

    assert result.cancellation_acknowledged is True


def test_duplicate_cancellation_rejected(execution):
    execution["execute"].return_value = b"{}"

    cancel(execution)

    execution["execute"].reset_mock()

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["cancel_attempts"] == 1


def test_cancel_does_not_mark_job_completed(
    execution,
):
    execution["execute"].return_value = b""

    result = cancel(execution)

    assert result.termination_confirmed is False

    assert job_state(execution)["status"] == "CANCEL_REQUESTED"


def test_cancel_after_confirmed_monitor_poll(
    execution,
):
    ledger = execution["submission"].ledger

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    ledger.confirm_monitor(
        RUN_ID,
        authorized=True,
    )

    assert job_state(execution)["status"] == "MONITORING"

    execution["execute"].return_value = b"{}"

    result = cancel(execution)

    assert result.status == "CANCEL_REQUESTED"

    current = job_state(execution)

    assert current["monitor_attempts"] == 1
    assert current["cancel_attempts"] == 1
    assert current["cancel_pending"] is False


def test_pending_monitor_blocks_cancellation(
    execution,
):
    ledger = execution["submission"].ledger

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    execution["execute"].assert_not_called()

    current = job_state(execution)

    assert current["monitor_pending"] is True
    assert current["cancel_attempts"] == 0


# ============================================================
# CANCELLATION AUTHORIZATION
# ============================================================


@pytest.mark.parametrize(
    "value",
    [
        False,
        None,
        0,
        1,
        "true",
        "True",
    ],
)
def test_unauthorized_cancellation(
    execution,
    value,
):
    with pytest.raises(t.JobTransportError):
        cancel(
            execution,
            authorized=value,
        )

    execution["execute"].assert_not_called()

    current = job_state(execution)

    assert current["status"] == "SUBMITTED"
    assert current["cancel_attempts"] == 0


def test_disabled_cancellation_transport(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    with pytest.raises(t.JobTransportError):
        cancel(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["cancel_attempts"] == 0


# ============================================================
# CANCELLATION FAILURE HANDLING
# ============================================================


@pytest.mark.parametrize(
    "failure",
    [
        t.JobTransportError("Synthetic timeout."),
        OSError("Synthetic process failure."),
        RuntimeError("Synthetic unexpected failure."),
    ],
)
def test_cancellation_transport_failure(
    execution,
    failure,
):
    execution["execute"].side_effect = failure

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["cancel_attempts"] == 1
    assert current["cancel_pending"] is True

    assert execution["execute"].call_count == 1


def test_invalid_cancellation_preserves_reservation(
    execution,
):
    execution["execute"].return_value = b"invalid"

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["cancel_attempts"] == 1
    assert current["cancel_pending"] is True


def test_interrupted_cancellation(execution):
    execution["execute"].side_effect = KeyboardInterrupt()

    with pytest.raises(KeyboardInterrupt):
        cancel(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["cancel_attempts"] == 1
    assert current["cancel_pending"] is True


def test_cancellation_system_exit(execution):
    execution["execute"].side_effect = SystemExit()

    with pytest.raises(SystemExit):
        cancel(execution)

    assert job_state(execution)["status"] == "UNCERTAIN"


def test_uncertain_cancellation_cannot_retry(
    execution,
):
    execution["execute"].return_value = b"invalid"

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    execution["execute"].reset_mock()

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["cancel_attempts"] == 1


# ============================================================
# CURRENT COORDINATION RESTRICTIONS
# ============================================================


def test_completed_job_cannot_be_cancelled(
    execution,
):
    execution["execute"].return_value = response(
        "TERMINATED",
        "SUCCESS",
    )

    monitor(execution)

    execution["execute"].reset_mock()

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["status"] == "COMPLETED"


def test_uncertain_job_cannot_be_cancelled(
    execution,
):
    execution["execute"].return_value = b"invalid"

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].reset_mock()

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["status"] == "UNCERTAIN"


def test_current_monitor_rejects_cancel_requested(
    execution,
):
    """Document the current coordination limitation."""

    execution["execute"].return_value = b"{}"

    cancel(execution)

    execution["execute"].reset_mock()

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].assert_not_called()

    current = job_state(execution)

    assert current["status"] == "CANCEL_REQUESTED"
    assert current["monitor_attempts"] == 0
    assert current["cancel_attempts"] == 1


# ============================================================
# SAFETY CONFIGURATION
# ============================================================


def test_monitoring_safety_constants():
    assert m.POLL_INTERVAL_SECONDS == 30
    assert m.MONITOR_TIMEOUT_SECONDS == 2700
    assert m.MAX_MONITOR_ATTEMPTS == 90

    assert t.SUBPROCESS_TIMEOUT_SECONDS == 60


def test_cancellation_safety_constants():
    assert c.MAX_CANCEL_ATTEMPTS == 1
    assert j.DAILY_CANCEL_LIMIT == 1
    assert j.MONTHLY_CANCEL_LIMIT == 31


def test_development_interlock_default():
    assert t.LIVE_TRANSPORT_READY is False
