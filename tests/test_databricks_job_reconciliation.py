"""Offline tests for manual execution reconciliation."""

import pytest

from tests.test_daily_transport_advanced import environment
from tests.test_daily_handoff import successful_batch

from databricks_integration import job_ledger as j
from databricks_integration import job_monitor as m
from databricks_integration import job_reconciliation as r

from tests.test_databricks_job_ledger import (
    evidence,
    RUN_ID,
)

from tests.test_databricks_job_transport import (
    prohibit_real_execution,
    authorized,
    submission_environment,
)

from tests.test_databricks_job_monitor import (
    clock,
    execution,
    response,
)


def prepare(execution, payload, **overrides):
    submission = execution["submission"]

    arguments = {
        "date_scope": submission.date_scope,
        "expected_request_sha256": submission.request_sha256,
        "expected_plan_sha256": submission.plan_sha256,
        "response": payload,
        "authorized": True,
    }

    arguments.update(overrides)

    ledger = j.DatabricksJobLedger(execution["ledger_path"])

    return r.prepare_reconciliation(
        ledger,
        **arguments,
    )


@pytest.mark.parametrize(
    "result,expected",
    [
        ("SUCCESS", "COMPLETED"),
        ("FAILED", "FAILED"),
        ("CANCELED", "FAILED"),
        ("TIMEDOUT", "FAILED"),
    ],
)
def test_terminal_evidence(execution, result, expected):
    ledger = execution["submission"].ledger

    before = ledger.snapshot()

    outcome = prepare(
        execution,
        response("TERMINATED", result),
    )

    assert outcome.proposed_status == expected
    assert outcome.run_id == RUN_ID
    assert outcome.previous_status == "SUBMITTED"
    assert outcome.provider_authenticated is False
    assert outcome.ledger_modified is False
    assert outcome.cloud_requests_made == 0
    assert outcome.automatic_retry_enabled is False
    assert outcome.automatic_resume_enabled is False

    assert ledger.snapshot() == before

    execution["execute"].assert_not_called()


def test_active_execution_rejected(execution):
    with pytest.raises(
        r.JobReconciliationError,
        match="not terminal",
    ):
        prepare(
            execution,
            response("RUNNING"),
        )

    execution["execute"].assert_not_called()


@pytest.mark.parametrize(
    "authorization",
    [False, None, 1, "true"],
)
def test_authorization_required(
    execution,
    authorization,
):
    with pytest.raises(r.JobReconciliationError):
        prepare(
            execution,
            response("TERMINATED", "SUCCESS"),
            authorized=authorization,
        )

    execution["execute"].assert_not_called()


@pytest.mark.parametrize(
    "field",
    [
        "expected_request_sha256",
        "expected_plan_sha256",
    ],
)
def test_checksum_mismatch(execution, field):
    with pytest.raises(
        r.JobReconciliationError,
        match="checksum mismatch",
    ):
        prepare(
            execution,
            response("TERMINATED", "SUCCESS"),
            **{field: "0" * 64},
        )

    execution["execute"].assert_not_called()


def test_wrong_run_id(execution):
    with pytest.raises(m.JobMonitorError):
        prepare(
            execution,
            response(
                "TERMINATED",
                "SUCCESS",
                run_id=RUN_ID + 1,
            ),
        )

    execution["execute"].assert_not_called()


def test_uncertain_execution(execution):
    ledger = execution["submission"].ledger

    ledger.mark_uncertain(
        run_id=RUN_ID,
        authorized=True,
    )

    before = ledger.snapshot()

    outcome = prepare(
        execution,
        response("TERMINATED", "SUCCESS"),
    )

    assert outcome.previous_status == "UNCERTAIN"
    assert outcome.proposed_status == "COMPLETED"

    assert ledger.snapshot() == before

    execution["execute"].assert_not_called()


def test_cancellation_acknowledgement(execution):
    ledger = execution["submission"].ledger

    ledger.reserve_cancel(
        RUN_ID,
        authorized=True,
    )

    ledger.confirm_cancel(
        RUN_ID,
        authorized=True,
    )

    before = ledger.snapshot()

    outcome = prepare(
        execution,
        response("TERMINATED", "CANCELED"),
    )

    assert outcome.previous_status == "CANCEL_REQUESTED"
    assert outcome.proposed_status == "FAILED"

    assert ledger.snapshot() == before

    execution["execute"].assert_not_called()


def test_inspect_unresolved_execution(execution):
    ledger = j.DatabricksJobLedger(execution["ledger_path"])

    before = ledger.snapshot()

    unresolved = r.inspect_unresolved_executions(ledger)

    assert len(unresolved) == 1
    assert unresolved[0]["run_id"] == RUN_ID
    assert unresolved[0]["status"] == "SUBMITTED"
    assert unresolved[0]["requires_manual_review"] is True

    assert ledger.owner is None
    assert ledger.scope is None
    assert ledger.pid is None

    assert ledger.snapshot() == before

    execution["execute"].assert_not_called()


def record(execution, payload, **overrides):
    import hashlib

    submission = execution["submission"]

    arguments = {
        "date_scope": submission.date_scope,
        "expected_request_sha256": submission.request_sha256,
        "expected_plan_sha256": submission.plan_sha256,
        "response": payload,
        "expected_evidence_sha256": hashlib.sha256(
            payload
        ).hexdigest(),
        "operator_attested": True,
        "authorized": True,
    }

    arguments.update(overrides)

    ledger = j.DatabricksJobLedger(
        execution["ledger_path"]
    )

    return r.record_reconciliation(
        ledger,
        **arguments,
    )


@pytest.mark.parametrize(
    "result,expected",
    [
        ("SUCCESS", "COMPLETED"),
        ("FAILED", "FAILED"),
        ("CANCELED", "FAILED"),
    ],
)
def test_persistent_reconciliation(
    execution,
    result,
    expected,
):
    ledger = execution["submission"].ledger
    scope = execution["submission"].date_scope

    before = ledger.snapshot()

    outcome = record(
        execution,
        response("TERMINATED", result),
    )

    reopened = j.DatabricksJobLedger(
        execution["ledger_path"]
    )

    after = reopened.snapshot()

    current = after["jobs"][scope]
    review = current["manual_reconciliation"]

    assert outcome.ledger_modified is True
    assert outcome.provider_authenticated is False
    assert review["proposed_status"] == expected

    assert review["evidence_sha256"] == (
        outcome.evidence_sha256
    )

    assert review["execution_block_released"] is False
    assert current["status"] == "SUBMITTED"

    for field in (
        "owner",
        "run_id",
        "submission_attempts",
        "monitor_attempts",
        "cancel_attempts",
        "monitor_pending",
        "cancel_pending",
    ):
        assert current[field] == before["jobs"][scope][field]

    assert after["usage"] == before["usage"]

    assert reopened.owner is None
    assert reopened.scope is None
    assert reopened.pid is None

    execution["execute"].assert_not_called()


def test_persistent_uncertain_reconciliation(execution):
    ledger = execution["submission"].ledger
    scope = execution["submission"].date_scope

    ledger.mark_uncertain(
        run_id=RUN_ID,
        authorized=True,
    )

    before = ledger.snapshot()

    outcome = record(
        execution,
        response("TERMINATED", "SUCCESS"),
    )

    after = ledger.snapshot()

    assert outcome.ledger_modified is True
    assert after["jobs"][scope]["status"] == "UNCERTAIN"
    assert after["usage"] == before["usage"]

    execution["execute"].assert_not_called()


def test_duplicate_reconciliation_rejected(execution):
    ledger = execution["submission"].ledger

    payload = response("TERMINATED", "SUCCESS")

    record(execution, payload)

    before = ledger.snapshot()

    with pytest.raises(
        r.JobReconciliationError,
        match="already recorded",
    ):
        record(execution, payload)

    assert ledger.snapshot() == before

    execution["execute"].assert_not_called()


@pytest.mark.parametrize(
    "overrides",
    [
        {"authorized": False},
        {"operator_attested": False},
        {"operator_attested": 1},
        {"expected_evidence_sha256": "0" * 64},
    ],
)
def test_persistent_reconciliation_safety(
    execution,
    overrides,
):
    ledger = execution["submission"].ledger

    before = ledger.snapshot()

    with pytest.raises(r.JobReconciliationError):
        record(
            execution,
            response("TERMINATED", "SUCCESS"),
            **overrides,
        )

    assert ledger.snapshot() == before

    execution["execute"].assert_not_called()
