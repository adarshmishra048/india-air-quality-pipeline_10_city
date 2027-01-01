"""Explicit, detached, single-attempt terminal verification of a recovered job.

The caller must establish an authorized Batch 5 OAuth session separately.
No token acquisition, submission, cancellation, polling, or pause changes occur.
"""
from dataclasses import dataclass
import os

from databricks_integration import job_ledger as j, job_monitor as m, job_transport as t
from notifications import pipeline_control as pc
from supabase_integration import daily_ingestion as p

LIVE_TERMINAL_VERIFICATION_READY = False
AUTHORIZATION_ENV = "DATABRICKS_TERMINAL_VERIFICATION_ENABLED"


class TerminalVerificationError(RuntimeError):
    """Sanitized verification failure."""


@dataclass(frozen=True)
class TerminalVerificationResult:
    job_id: int
    run_id: int
    date_scope: str
    lifecycle_state: str
    result_state: str | None
    status: str
    evidence_sha256: str
    provider_authenticated: bool = True
    jobs_api_requests: int = 1
    automatic_retry_enabled: bool = False
    automatic_resume_enabled: bool = False


def require(condition, message):
    if not condition:
        raise TerminalVerificationError(message)


def _authorize(authorized, terminal_authorized, owner_exited):
    require(
        authorized is True and terminal_authorized is True and owner_exited is True,
        "Explicit terminal verification and previous owner exit approvals required.",
    )
    require(
        LIVE_TERMINAL_VERIFICATION_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true",
        "Detached terminal verification is disabled.",
    )
    t.authorize(authorized)
    require(pc.PipelineControlStore().snapshot().paused is True,
            "Pipeline must remain paused.")


def verify_terminal_once(
    ledger, *, date_scope, expected_run_id, expected_plan_sha256,
    expected_request_sha256, expected_report_sha256, authorized=False,
    terminal_authorized=False, owner_exited=False,
):
    """Consume one existing monitor allowance, never start or resume execution.

    Only the authenticated HTTPS response can reach the internal result writer.
    The previous process exit is an explicit operator attestation; no PID was
    stored by Batch 5, so the ledger cannot independently prove process exit.
    """
    require(type(ledger) is j.DatabricksJobLedger, "Invalid job ledger.")
    _authorize(authorized, terminal_authorized, owner_exited)
    j.validate_scope(date_scope)
    j.validate_run_id(expected_run_id)
    for checksum in (expected_plan_sha256, expected_request_sha256, expected_report_sha256):
        t.h.validate_checksum(checksum)
    command = t.build_monitor_command(expected_run_id)
    t.validate_command(command)
    t.validate_executable()  # Batch 5: only validates the private OAuth session.
    _authorize(authorized, terminal_authorized, owner_exited)
    ledger.reserve_terminal_verification(
        date_scope, expected_run_id, expected_plan_sha256=expected_plan_sha256,
        expected_request_sha256=expected_request_sha256,
        expected_report_sha256=expected_report_sha256, authorized=True,
        owner_exited=owner_exited,
    )
    try:
        _authorize(authorized, terminal_authorized, owner_exited)
        t.validate_executable()
        response = t.execute_cli(command, authorized=authorized)
        status = m.parse_monitor_response(response, expected_run_id=expected_run_id)
        require(status.terminal, "Remote execution is not terminal.")
        _authorize(authorized, terminal_authorized, owner_exited)
        result = TerminalVerificationResult(
            job_id=status.job_id, run_id=status.run_id, date_scope=date_scope,
            lifecycle_state=status.lifecycle_state, result_state=status.result_state,
            status="COMPLETED" if status.successful else "FAILED",
            evidence_sha256=p.sha256(response),
        )
        ledger._finish_terminal_verification(expected_run_id, response=response, authorized=True)
        return result
    except BaseException as error:
        try:
            ledger._finish_terminal_verification(expected_run_id, authorized=True)
        except BaseException:
            pass  # Committed reservation remains blocking, even after interruption.
        if isinstance(error, KeyboardInterrupt):
            raise KeyboardInterrupt("Terminal verification interrupted; do not retry.") from None
        if isinstance(error, SystemExit):
            raise SystemExit("Terminal verification stopped; do not retry.") from None
        raise TerminalVerificationError(
            "Terminal verification outcome requires manual review. Do not retry."
        ) from None
