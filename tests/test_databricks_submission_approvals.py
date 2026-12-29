"""Offline tests for independent Databricks submission approvals."""

from unittest.mock import Mock

import pytest

from databricks_integration import job_transport as t

PLAN_CHECKSUM = "a" * 64
REQUEST_CHECKSUM = "b" * 64
REPORT_CHECKSUM = "c" * 64

LIVE_MANIFEST = "synthetic-live.json"


class OfflineBoundaryReached(Exception):
    """Stop execution before persistent ledger access."""


@pytest.fixture
def approval_dependencies(monkeypatch):

    handoff = {
        "plan_sha256": PLAN_CHECKSUM,
        "request_sha256": REQUEST_CHECKSUM,
        "report_sha256": REPORT_CHECKSUM,
    }

    request = {"synthetic": True}

    authorization = Mock()
    executable = Mock()
    environment = Mock()

    prepare = Mock(return_value=handoff)
    validate = Mock(return_value=request)

    command = Mock(side_effect=OfflineBoundaryReached)

    ledger = Mock(side_effect=AssertionError("Persistent ledger access forbidden."))

    execute = Mock(side_effect=AssertionError("Cloud execution forbidden."))

    monkeypatch.setattr(
        t,
        "authorize",
        authorization,
    )

    monkeypatch.setattr(
        t,
        "validate_executable",
        executable,
    )

    monkeypatch.setattr(
        t,
        "build_environment",
        environment,
    )

    monkeypatch.setattr(
        t.h,
        "prepare_daily_handoff",
        prepare,
    )

    monkeypatch.setattr(
        t.j,
        "validate_handoff",
        validate,
    )

    monkeypatch.setattr(
        t,
        "build_command",
        command,
    )

    monkeypatch.setattr(
        t.j,
        "DatabricksJobLedger",
        ledger,
    )

    monkeypatch.setattr(
        t,
        "execute_cli",
        execute,
    )

    yield {
        "handoff": handoff,
        "request": request,
        "authorization": authorization,
        "executable": executable,
        "environment": environment,
        "prepare": prepare,
        "validate": validate,
        "command": command,
        "ledger": ledger,
        "execute": execute,
    }

    ledger.assert_not_called()
    execute.assert_not_called()


def submit_with_approvals(
    request_checksum=REQUEST_CHECKSUM,
    report_checksum=REPORT_CHECKSUM,
):

    return t.submit_daily_job(
        LIVE_MANIFEST,
        expected_plan_sha256=PLAN_CHECKSUM,
        expected_request_sha256=request_checksum,
        expected_report_sha256=report_checksum,
        authorized=True,
    )


# ============================================================
# APPROVAL PAIR VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "request_checksum,report_checksum",
    [
        (REQUEST_CHECKSUM, None),
        (None, REPORT_CHECKSUM),
    ],
)
def test_approvals_must_be_supplied_together(
    approval_dependencies,
    request_checksum,
    report_checksum,
):

    d = approval_dependencies

    with pytest.raises(
        t.JobTransportError,
        match="Request and report approvals must be supplied together",
    ):

        submit_with_approvals(
            request_checksum,
            report_checksum,
        )

    d["prepare"].assert_not_called()
    d["validate"].assert_not_called()
    d["executable"].assert_not_called()
    d["environment"].assert_not_called()
    d["command"].assert_not_called()


# ============================================================
# CHECKSUM FORMAT VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "invalid_checksum",
    [
        "",
        "a" * 63,
        "a" * 65,
        "A" * 64,
        "g" * 64,
        " " * 64,
        123,
        True,
        [],
        {},
    ],
)
@pytest.mark.parametrize(
    "field",
    ["request", "report"],
)
def test_invalid_approval_checksum_rejected(
    approval_dependencies,
    invalid_checksum,
    field,
):

    d = approval_dependencies

    request_checksum = REQUEST_CHECKSUM
    report_checksum = REPORT_CHECKSUM

    if field == "request":
        request_checksum = invalid_checksum
    else:
        report_checksum = invalid_checksum

    # The existing checksum validator owns the
    # exception type for malformed checksums.

    with pytest.raises(t.h.DailyHandoffError):

        submit_with_approvals(
            request_checksum,
            report_checksum,
        )

    d["prepare"].assert_not_called()
    d["validate"].assert_not_called()
    d["executable"].assert_not_called()
    d["environment"].assert_not_called()
    d["command"].assert_not_called()


# ============================================================
# INDEPENDENT APPROVAL MATCHING
# ============================================================


@pytest.mark.parametrize(
    "request_checksum,report_checksum,message",
    [
        (
            "d" * 64,
            REPORT_CHECKSUM,
            "Approved request checksum mismatch",
        ),
        (
            REQUEST_CHECKSUM,
            "d" * 64,
            "Approved report checksum mismatch",
        ),
        (
            "d" * 64,
            "e" * 64,
            "Approved request checksum mismatch",
        ),
    ],
)
def test_mismatched_approvals_block_submission(
    approval_dependencies,
    request_checksum,
    report_checksum,
    message,
):

    d = approval_dependencies

    with pytest.raises(
        t.JobTransportError,
        match=message,
    ):

        submit_with_approvals(
            request_checksum,
            report_checksum,
        )

    d["prepare"].assert_called_once()

    d["validate"].assert_called_once_with(d["handoff"])

    d["command"].assert_not_called()


@pytest.mark.parametrize(
    "field",
    [
        "request_sha256",
        "report_sha256",
    ],
)
def test_changed_reconstructed_evidence_rejected(
    approval_dependencies,
    field,
):

    d = approval_dependencies

    d["handoff"][field] = "f" * 64

    with pytest.raises(t.JobTransportError):

        submit_with_approvals()

    d["prepare"].assert_called_once()
    d["command"].assert_not_called()


# ============================================================
# SUCCESSFUL APPROVAL VALIDATION
# ============================================================


def test_matching_approvals_reach_command_preparation(
    approval_dependencies,
):

    d = approval_dependencies

    with pytest.raises(OfflineBoundaryReached):

        submit_with_approvals()

    d["prepare"].assert_called_once()

    d["validate"].assert_called_once_with(d["handoff"])

    d["command"].assert_called_once_with(d["request"])


def test_legacy_call_without_approvals(
    approval_dependencies,
):

    d = approval_dependencies

    with pytest.raises(OfflineBoundaryReached):

        t.submit_daily_job(
            LIVE_MANIFEST,
            expected_plan_sha256=PLAN_CHECKSUM,
            authorized=True,
        )

    d["prepare"].assert_called_once()

    d["command"].assert_called_once_with(d["request"])


# ============================================================
# FAILURE PROPAGATION
# ============================================================


def test_handoff_reconstruction_failure_blocks_submission(
    approval_dependencies,
):

    d = approval_dependencies

    d["prepare"].side_effect = RuntimeError("Synthetic reconstruction failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic reconstruction failure",
    ):

        submit_with_approvals()

    d["prepare"].assert_called_once()
    d["validate"].assert_not_called()
    d["command"].assert_not_called()


def test_handoff_validation_failure_blocks_submission(
    approval_dependencies,
):

    d = approval_dependencies

    d["validate"].side_effect = RuntimeError("Synthetic validation failure")

    with pytest.raises(
        RuntimeError,
        match="Synthetic validation failure",
    ):

        submit_with_approvals()

    d["prepare"].assert_called_once()
    d["validate"].assert_called_once()
    d["command"].assert_not_called()


def test_authorization_failure_blocks_submission(
    approval_dependencies,
):

    d = approval_dependencies

    d["authorization"].side_effect = t.JobTransportError("Authorization denied")

    with pytest.raises(
        t.JobTransportError,
        match="Authorization denied",
    ):

        submit_with_approvals()

    d["prepare"].assert_not_called()
    d["executable"].assert_not_called()
    d["environment"].assert_not_called()
    d["command"].assert_not_called()


# ============================================================
# ACTUAL DEVELOPMENT INTERLOCK
# ============================================================


def test_submission_approvals_cannot_bypass_interlock(
    monkeypatch,
):

    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    monkeypatch.setenv(
        t.AUTHORIZATION_ENV,
        "true",
    )

    prepare = Mock()
    execute = Mock()

    monkeypatch.setattr(
        t.h,
        "prepare_daily_handoff",
        prepare,
    )

    monkeypatch.setattr(
        t,
        "execute_cli",
        execute,
    )

    with pytest.raises(
        t.JobTransportError,
        match="Live Databricks transport is not ready",
    ):

        submit_with_approvals()

    prepare.assert_not_called()
    execute.assert_not_called()
