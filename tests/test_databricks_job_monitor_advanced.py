"""Advanced offline safety tests for monitoring and cancellation."""

from __future__ import annotations

from dataclasses import replace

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
    job_state,
)

from tests.test_databricks_job_monitor import (
    clock,
    execution,
    response,
    monitor,
    cancel,
)

# ============================================================
# MONITORING ATTEMPT LIMITS
# ============================================================


def test_monitor_attempt_limit(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        m,
        "MAX_MONITOR_ATTEMPTS",
        3,
    )

    execution["execute"].return_value = response("RUNNING")

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    current = job_state(execution)

    assert execution["execute"].call_count == 3
    assert current["monitor_attempts"] == 3
    assert current["status"] == "UNCERTAIN"
    assert current["monitor_pending"] is False

    assert execution["clock"].sleeps == [30, 30]


def test_success_on_last_allowed_attempt(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        m,
        "MAX_MONITOR_ATTEMPTS",
        3,
    )

    execution["execute"].side_effect = [
        response("RUNNING"),
        response("RUNNING"),
        response("TERMINATED", "SUCCESS"),
    ]

    result = monitor(execution)

    assert result.status == "COMPLETED"
    assert result.monitor_attempts == 3

    assert execution["execute"].call_count == 3


# ============================================================
# MONITORING DEADLINES
# ============================================================


def test_insufficient_time_for_first_request(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        m,
        "MONITOR_TIMEOUT_SECONDS",
        1,
    )

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["monitor_attempts"] == 0


def test_deadline_prevents_next_poll(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        m,
        "MONITOR_TIMEOUT_SECONDS",
        120,
    )

    def execute(command, *, authorized):
        execution["clock"].advance(45)

        return response("RUNNING")

    execution["execute"].side_effect = execute

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    assert execution["execute"].call_count == 1
    assert execution["clock"].sleeps == []

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1


def test_deadline_consumed_during_sleep(
    execution,
    monkeypatch,
):
    monkeypatch.setattr(
        m,
        "MONITOR_TIMEOUT_SECONDS",
        180,
    )

    def sleep(seconds):
        execution["clock"].sleeps.append(seconds)

        execution["clock"].advance(180)

    monkeypatch.setattr(
        m.time,
        "sleep",
        sleep,
    )

    execution["execute"].return_value = response("RUNNING")

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    assert execution["execute"].call_count == 1

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1


# ============================================================
# PERSISTENT BUDGET ENFORCEMENT
# ============================================================


@pytest.mark.parametrize(
    "constant",
    [
        "DAILY_LIMITS",
        "MONTHLY_LIMITS",
    ],
)
def test_monitor_budget_exhausted(
    execution,
    monkeypatch,
    constant,
):
    limits = list(getattr(j, constant))
    limits[1] = 0
    monkeypatch.setattr(
        j,
        constant,
        tuple(limits),
    )

    execution["execute"].return_value = response("RUNNING")

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["monitor_attempts"] == 0


@pytest.mark.parametrize(
    "constant",
    [
        "DAILY_LIMITS",
        "MONTHLY_LIMITS",
    ],
)
def test_cancel_budget_exhausted(
    execution,
    monkeypatch,
    constant,
):
    limits = list(getattr(j, constant))
    limits[2] = 0
    monkeypatch.setattr(
        j,
        constant,
        tuple(limits),
    )

    execution["execute"].return_value = b"{}"

    with pytest.raises((c.JobCancelError, j.JobLedgerError)):
        cancel(execution)

    execution["execute"].assert_not_called()

    assert job_state(execution)["cancel_attempts"] == 0


# ============================================================
# SUBMISSION INTEGRITY
# ============================================================


@pytest.mark.parametrize(
    "field,value",
    [
        ("job_id", -1),
        ("job_id", True),
        ("run_id", RUN_ID + 1),
        ("run_id", True),
        ("date_scope", "pm25:1900-01-01"),
        ("request_sha256", "0" * 64),
        ("plan_sha256", "0" * 64),
        ("status", "COMPLETED"),
        ("automatic_retry_enabled", True),
    ],
)
@pytest.mark.parametrize(
    "operation",
    ["monitor", "cancel"],
)
def test_tampered_submission_rejected(
    execution,
    field,
    value,
    operation,
):
    execution["submission"] = replace(
        execution["submission"],
        **{field: value},
    )

    function = monitor if operation == "monitor" else cancel

    expected_error = m.JobMonitorError if operation == "monitor" else c.JobCancelError

    if field == "run_id" and value is True:
        expected_error = j.JobLedgerError

    with pytest.raises(expected_error):
        function(execution)

    execution["execute"].assert_not_called()

    current = job_state(execution)

    assert current["status"] == "SUBMITTED"
    assert current["monitor_attempts"] == 0
    assert current["cancel_attempts"] == 0


# ============================================================
# EXECUTION OWNERSHIP
# ============================================================


@pytest.mark.parametrize(
    "operation",
    ["monitor", "cancel"],
)
def test_reopened_ledger_cannot_take_ownership(
    execution,
    operation,
):
    reopened = j.DatabricksJobLedger(execution["ledger_path"])

    execution["submission"] = replace(
        execution["submission"],
        ledger=reopened,
    )

    function = monitor if operation == "monitor" else cancel

    expected_error = m.JobMonitorError if operation == "monitor" else c.JobCancelError

    with pytest.raises(
        j.JobLedgerError,
        match="does not own this execution",
    ):
        function(execution)

    execution["execute"].assert_not_called()

    current = job_state(execution)

    assert current["monitor_attempts"] == 0
    assert current["cancel_attempts"] == 0


# ============================================================
# AUTHORIZATION REVOCATION
# ============================================================


@pytest.mark.parametrize(
    "variable",
    [
        t.AUTHORIZATION_ENV,
        h.AUTHORIZATION_ENV,
    ],
)
def test_monitor_authorization_revoked(
    execution,
    monkeypatch,
    variable,
):
    def execute(command, *, authorized):
        monkeypatch.setenv(
            variable,
            "false",
        )

        return response("RUNNING")

    execution["execute"].side_effect = execute

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    assert execution["execute"].call_count == 1

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1


def test_interlock_revoked_between_polls(
    execution,
    monkeypatch,
):
    def execute(command, *, authorized):
        monkeypatch.setattr(
            t,
            "LIVE_TRANSPORT_READY",
            False,
        )

        return response("RUNNING")

    execution["execute"].side_effect = execute

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    assert execution["execute"].call_count == 1

    assert job_state(execution)["status"] == "UNCERTAIN"


# ============================================================
# LEDGER CONFIRMATION FAILURES
# ============================================================


def test_monitor_confirmation_failure(
    execution,
    monkeypatch,
):
    ledger = execution["submission"].ledger

    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic confirmation failure.")

    monkeypatch.setattr(
        ledger,
        "confirm_monitor",
        fail,
    )

    execution["execute"].return_value = response("RUNNING")

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_attempts"] == 1
    assert current["monitor_pending"] is True

    assert execution["execute"].call_count == 1


def test_completion_recording_failure(
    execution,
    monkeypatch,
):
    ledger = execution["submission"].ledger

    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic completion failure.")

    monkeypatch.setattr(
        ledger,
        "complete",
        fail,
    )

    execution["execute"].return_value = response(
        "TERMINATED",
        "SUCCESS",
    )

    with pytest.raises(m.JobMonitorError):
        monitor(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["monitor_pending"] is True

    assert execution["execute"].call_count == 1


def test_cancel_confirmation_failure(
    execution,
    monkeypatch,
):
    ledger = execution["submission"].ledger

    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic cancellation confirmation failure.")

    monkeypatch.setattr(
        ledger,
        "confirm_cancel",
        fail,
    )

    execution["execute"].return_value = b"{}"

    with pytest.raises(c.JobCancelError):
        cancel(execution)

    current = job_state(execution)

    assert current["status"] == "UNCERTAIN"
    assert current["cancel_attempts"] == 1
    assert current["cancel_pending"] is True

    assert execution["execute"].call_count == 1


# ============================================================
# UNCERTAINTY RECORDING FAILURE
# ============================================================


@pytest.mark.parametrize(
    "operation,pending_field,attempt_field",
    [
        (
            "monitor",
            "monitor_pending",
            "monitor_attempts",
        ),
        (
            "cancel",
            "cancel_pending",
            "cancel_attempts",
        ),
    ],
)
def test_uncertainty_recording_failure(
    execution,
    monkeypatch,
    operation,
    pending_field,
    attempt_field,
):
    ledger = execution["submission"].ledger

    def fail(*args, **kwargs):
        raise RuntimeError("Synthetic ledger write failure.")

    monkeypatch.setattr(
        ledger,
        "mark_uncertain",
        fail,
    )

    execution["execute"].side_effect = RuntimeError("Synthetic transport failure.")

    function = monitor if operation == "monitor" else cancel

    expected_error = m.JobMonitorError if operation == "monitor" else c.JobCancelError

    with pytest.raises(expected_error):
        function(execution)

    current = job_state(execution)

    assert current[pending_field] is True
    assert current[attempt_field] == 1

    assert execution["execute"].call_count == 1

    execution["execute"].reset_mock()

    with pytest.raises(expected_error):
        function(execution)

    execution["execute"].assert_not_called()


# ============================================================
# ERROR SANITIZATION
# ============================================================


@pytest.mark.parametrize(
    "operation",
    ["monitor", "cancel"],
)
def test_transport_error_is_sanitized(
    execution,
    operation,
):
    synthetic_secret = "SYNTHETIC_PRIVATE_VALUE_FOR_TEST_ONLY"

    execution["execute"].side_effect = RuntimeError(synthetic_secret)

    function = monitor if operation == "monitor" else cancel

    expected_error = m.JobMonitorError if operation == "monitor" else c.JobCancelError

    with pytest.raises(expected_error) as error:
        function(execution)

    assert synthetic_secret not in str(error.value)

    assert execution["execute"].call_count == 1


# ============================================================
# STRICT JSON VALIDATION
# ============================================================


def test_duplicate_monitor_run_id_rejected():
    payload = (
        f'{{"job_id":{h.JOB_ID},'
        f'"run_id":{RUN_ID},'
        f'"run_id":{RUN_ID},'
        '"state":{"life_cycle_state":"RUNNING"}}'
    ).encode("utf-8")

    with pytest.raises(m.JobMonitorError):
        m.parse_monitor_response(
            payload,
            expected_run_id=RUN_ID,
        )


def test_duplicate_monitor_state_rejected():
    payload = (
        f'{{"job_id":{h.JOB_ID},'
        f'"run_id":{RUN_ID},'
        '"state":{"life_cycle_state":"RUNNING",'
        '"life_cycle_state":"TERMINATED"}}'
    ).encode("utf-8")

    with pytest.raises(m.JobMonitorError):
        m.parse_monitor_response(
            payload,
            expected_run_id=RUN_ID,
        )


@pytest.mark.parametrize(
    "payload",
    [
        b'{"value":NaN}',
        b'{"value":Infinity}',
        b'{"value":-Infinity}',
        b'{"status":1,"status":2}',
        b"{}{}",
        b"{} trailing",
    ],
)
def test_strict_cancellation_json(payload):
    with pytest.raises(c.JobCancelError):
        c.parse_cancel_response(payload)


# ============================================================
# RESTART AND PERSISTENCE
# ============================================================


@pytest.mark.parametrize(
    "operation,attempt_field,pending_field",
    [
        (
            "monitor",
            "monitor_attempts",
            "monitor_pending",
        ),
        (
            "cancel",
            "cancel_attempts",
            "cancel_pending",
        ),
    ],
)
def test_uncertain_operation_survives_restart(
    execution,
    operation,
    attempt_field,
    pending_field,
):
    execution["execute"].return_value = b"invalid"

    function = monitor if operation == "monitor" else cancel

    expected_error = m.JobMonitorError if operation == "monitor" else c.JobCancelError

    with pytest.raises(expected_error):
        function(execution)

    reopened = j.DatabricksJobLedger(execution["ledger_path"])

    snapshot = reopened.snapshot()

    current = snapshot["jobs"][execution["evidence"]["date_scope"]]

    assert current["status"] == "UNCERTAIN"
    assert current[attempt_field] == 1
    assert current[pending_field] is True

    assert snapshot["automatic_retry_enabled"] is False

    assert snapshot["automatic_resume_enabled"] is False


# ============================================================
# PRODUCTION INTERLOCK
# ============================================================


def test_production_interlock_remains_disabled():
    assert t.LIVE_TRANSPORT_READY is False
