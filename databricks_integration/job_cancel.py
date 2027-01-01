"""Budget-protected cancellation for daily Databricks jobs."""

from __future__ import annotations

from dataclasses import dataclass

from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from databricks_integration import job_transport as t
from supabase_integration import daily_ingestion as p

# ============================================================
# CANCELLATION LIMITS
# ============================================================

MAX_CANCEL_ATTEMPTS = j.MAX_CANCEL_REQUESTS_PER_RUN

CANCELLABLE_STATES = frozenset(
    {
        "SUBMITTED",
        "MONITORING",
    }
)


class JobCancelError(RuntimeError):
    """Raised when cancellation cannot safely proceed."""


@dataclass(frozen=True)
class CancellationResult:
    """Cancellation acknowledgement, not termination evidence."""

    job_id: int
    run_id: int
    date_scope: str
    status: str
    cancel_attempts: int

    cancellation_acknowledged: bool = True
    termination_confirmed: bool = False

    automatic_retry_enabled: bool = False
    automatic_resume_enabled: bool = False


def require(condition, message):
    if not condition:
        raise JobCancelError(message)


# ============================================================
# RESPONSE VALIDATION
# ============================================================


def parse_cancel_response(response):
    """Validate a successful cancellation CLI response."""

    require(
        type(response) is bytes and len(response) <= t.MAX_STDOUT_BYTES,
        "Invalid Databricks cancellation response.",
    )

    # The transport permits an empty response for cancel-run.
    if response == b"":
        return True

    try:
        document = p.parse_json(
            response,
            "Databricks cancellation response",
        )

    except Exception:
        raise JobCancelError("Invalid Databricks cancellation JSON.") from None

    # Accept only an empty JSON object.
    # Unexpected response schemas require investigation.
    require(
        type(document) is dict and not document,
        "Unexpected cancellation response schema.",
    )

    return True


# ============================================================
# EXECUTION OWNERSHIP
# ============================================================


def validate_submission(submission):
    """Validate cancellation eligibility and retained ownership."""

    require(
        type(submission) is t.SubmissionResult,
        "Invalid submission evidence.",
    )

    require(
        type(submission.job_id) is int and submission.job_id == h.JOB_ID,
        "Unexpected Databricks job ID.",
    )

    j.validate_run_id(submission.run_id)
    j.validate_scope(submission.date_scope)

    require(
        submission.status == "SUBMITTED",
        "Submission is not confirmed.",
    )

    require(
        submission.automatic_retry_enabled is False,
        "Automatic retries are prohibited.",
    )

    ledger = submission.ledger

    require(
        type(ledger) is j.DatabricksJobLedger,
        "Invalid execution ledger.",
    )

    ledger._require_owner()

    require(
        ledger.scope == submission.date_scope,
        "Execution scope mismatch.",
    )

    snapshot = ledger.snapshot()

    current = snapshot["jobs"].get(submission.date_scope)

    require(
        isinstance(current, dict),
        "Submitted job is missing from the ledger.",
    )

    require(
        current["owner"] == ledger.owner,
        "Persistent execution owner mismatch.",
    )

    require(
        current["run_id"] == submission.run_id,
        "Persistent run ID mismatch.",
    )

    require(
        current["plan_sha256"] == submission.plan_sha256,
        "Submission plan checksum mismatch.",
    )

    require(
        current["request_sha256"] == submission.request_sha256,
        "Submission request checksum mismatch.",
    )

    require(
        current["status"] in CANCELLABLE_STATES,
        "Job is not eligible for cancellation.",
    )

    require(
        current["cancel_attempts"] == 0,
        "Cancellation has already been reserved.",
    )

    require(
        not current["monitor_pending"] and not current["cancel_pending"],
        "Unresolved operation blocks cancellation.",
    )

    return current


# ============================================================
# UNCERTAIN OUTCOME HANDLING
# ============================================================


def preserve_uncertain(submission):
    """Preserve an ambiguous cancellation outcome."""

    ledger = submission.ledger

    try:
        current = ledger.snapshot()["jobs"][submission.date_scope]

        if (
            current["owner"] == ledger.owner
            and current["run_id"] == submission.run_id
            and current["status"] == "CANCEL_REQUESTED"
            and current["cancel_pending"] is True
        ):
            ledger.mark_uncertain(
                run_id=submission.run_id,
                authorized=True,
            )

    except BaseException:
        # Preserve existing reservations.
        # Never refund or retry an ambiguous operation.
        pass


# ============================================================
# CANCELLATION COORDINATION
# ============================================================


def cancel_daily_job(
    submission,
    *,
    authorized=False,
):
    """Request one explicitly authorized cancellation."""

    t.authorize(authorized)

    validate_submission(submission)

    ledger = submission.ledger
    run_id = submission.run_id

    command = t.build_cancel_command(run_id)

    t.validate_command(command)
    t.validate_executable()
    t.build_environment()

    # Recheck authorization before consuming budget.
    t.authorize(authorized)

    t.validate_executable()
    ledger.reserve_cancel(
        run_id,
        authorized=True,
    )

    # The cancellation allowance is now consumed.
    # Never refund or automatically retry it.

    try:
        t.authorize(authorized)

        response = t.execute_cli(
            command,
            authorized=authorized,
        )

        parse_cancel_response(response)

        # Record acknowledgement even if environment
        # authorization changed during CLI execution.
        ledger.confirm_cancel(
            run_id,
            authorized=True,
        )

        return CancellationResult(
            job_id=submission.job_id,
            run_id=run_id,
            date_scope=submission.date_scope,
            status="CANCEL_REQUESTED",
            cancel_attempts=1,
        )

    except BaseException as error:

        preserve_uncertain(submission)

        if isinstance(error, KeyboardInterrupt):
            raise KeyboardInterrupt(
                "Databricks cancellation interrupted. "
                "Inspect the ledger; do not retry."
            ) from None

        if isinstance(error, SystemExit):
            raise SystemExit(
                "Databricks cancellation stopped. " "Inspect the ledger; do not retry."
            ) from None

        raise JobCancelError(
            "Databricks cancellation outcome requires "
            "investigation. Inspect the ledger; do not retry."
        ) from None
