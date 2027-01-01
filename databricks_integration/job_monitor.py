"""Budget-protected monitoring for daily Databricks jobs."""

from __future__ import annotations

import time

from dataclasses import dataclass

from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from databricks_integration import job_transport as t
from supabase_integration import daily_ingestion as p

# ============================================================
# MONITORING LIMITS
# ============================================================

POLL_INTERVAL_SECONDS = 30
MONITOR_TIMEOUT_SECONDS = j.MONITOR_TIMEOUT_SECONDS

MAX_MONITOR_ATTEMPTS = j.MAX_MONITOR_REQUESTS_PER_RUN

ACTIVE_STATES = frozenset(
    {
        "QUEUED",
        "PENDING",
        "RUNNING",
        "TERMINATING",
        "BLOCKED",
        "WAITING_FOR_RETRY",
    }
)

TERMINAL_STATES = frozenset(
    {
        "TERMINATED",
        "SKIPPED",
        "INTERNAL_ERROR",
    }
)

UNSUCCESSFUL_RESULTS = frozenset(
    {
        "FAILED",
        "TIMEDOUT",
        "CANCELED",
        "MAXIMUM_CONCURRENT_RUNS_REACHED",
        "UPSTREAM_FAILED",
        "UPSTREAM_CANCELED",
        "EXCLUDED",
        "SUCCESS_WITH_FAILURES",
        "DISABLED",
    }
)


class JobMonitorError(RuntimeError):
    """Raised when monitoring cannot safely proceed."""


@dataclass(frozen=True)
class RunStatus:
    """Validated Databricks run status."""

    job_id: int
    run_id: int
    lifecycle_state: str
    result_state: str | None
    terminal: bool
    successful: bool


@dataclass(frozen=True)
class MonitoringResult:
    """Final monitoring evidence."""

    job_id: int
    run_id: int
    date_scope: str
    lifecycle_state: str
    result_state: str | None
    status: str
    monitor_attempts: int
    elapsed_seconds: float

    automatic_retry_enabled: bool = False
    automatic_resume_enabled: bool = False


def require(condition, message):
    if not condition:
        raise JobMonitorError(message)


# ============================================================
# RESPONSE VALIDATION
# ============================================================


def parse_monitor_response(response, *, expected_run_id):
    """Validate one Databricks status response."""

    j.validate_run_id(expected_run_id)

    require(
        type(response) is bytes and 0 < len(response) <= t.MAX_STDOUT_BYTES,
        "Invalid Databricks monitoring response.",
    )

    try:
        document = p.parse_json(
            response,
            "Databricks monitoring response",
        )

    except Exception:
        raise JobMonitorError("Invalid Databricks monitoring JSON.") from None

    require(
        isinstance(document, dict),
        "Monitoring response must be an object.",
    )

    job_id = document.get("job_id")
    run_id = document.get("run_id")

    require(
        type(job_id) is int and job_id == h.JOB_ID,
        "Unexpected Databricks job ID.",
    )

    try:
        j.validate_run_id(run_id)

    except j.JobLedgerError:
        raise JobMonitorError("Invalid monitoring run ID.") from None

    require(
        run_id == expected_run_id,
        "Monitoring run ID mismatch.",
    )

    state = document.get("state")

    require(
        isinstance(state, dict),
        "Missing or invalid Databricks state.",
    )

    lifecycle = state.get("life_cycle_state")
    result = state.get("result_state")

    require(
        type(lifecycle) is str,
        "Invalid lifecycle state.",
    )

    require(
        lifecycle in ACTIVE_STATES or lifecycle in TERMINAL_STATES,
        "Unknown Databricks lifecycle state.",
    )

    require(
        result is None or type(result) is str,
        "Invalid Databricks result state.",
    )

    require(
        result is None or result == "SUCCESS" or result in UNSUCCESSFUL_RESULTS,
        "Unknown Databricks result state.",
    )

    terminal = lifecycle in TERMINAL_STATES

    if not terminal:
        require(
            result is None or lifecycle == "TERMINATING",
            "Unexpected result for an active run.",
        )

    if lifecycle == "TERMINATED":
        require(
            result is not None,
            "Terminated run has no result state.",
        )

    if lifecycle in {"SKIPPED", "INTERNAL_ERROR"}:
        require(
            result != "SUCCESS",
            "Contradictory terminal result.",
        )

    successful = lifecycle == "TERMINATED" and result == "SUCCESS"

    return RunStatus(
        job_id=job_id,
        run_id=run_id,
        lifecycle_state=lifecycle,
        result_state=result,
        terminal=terminal,
        successful=successful,
    )


# ============================================================
# EXECUTION OWNERSHIP
# ============================================================


def validate_submission(submission):
    """Validate retained submission evidence and ownership."""

    require(
        type(submission) is t.SubmissionResult,
        "Invalid submission evidence.",
    )

    require(
        type(submission.job_id) is int and submission.job_id == h.JOB_ID,
        "Unexpected submission job ID.",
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
        current["status"] == "SUBMITTED",
        "Job cannot start a new monitoring session.",
    )

    require(
        current["monitor_attempts"] == 0 and current["cancel_attempts"] == 0,
        "Previous operations prohibit automatic resume.",
    )

    require(
        not current["monitor_pending"] and not current["cancel_pending"],
        "Unresolved operation blocks monitoring.",
    )

    return current


# ============================================================
# UNCERTAIN OUTCOME HANDLING
# ============================================================


def preserve_uncertain(submission):
    """Best-effort recording of an unresolved execution."""

    ledger = submission.ledger

    try:
        current = ledger.snapshot()["jobs"][submission.date_scope]

        if (
            current["owner"] == ledger.owner
            and current["run_id"] == submission.run_id
            and current["status"]
            in {
                "SUBMITTED",
                "MONITORING",
                "CANCEL_REQUESTED",
            }
        ):
            ledger.mark_uncertain(
                run_id=submission.run_id,
                authorized=True,
            )

    except BaseException:
        # Never refund reservations, recreate the ledger
        # or retry an ambiguous cloud operation.
        pass


# ============================================================
# MONITORING COORDINATION
# ============================================================


def monitor_daily_job(
    submission,
    *,
    authorized=False,
):
    """Monitor one confirmed daily Databricks job."""

    t.authorize(authorized)

    current = validate_submission(submission)

    ledger = submission.ledger
    run_id = submission.run_id

    command = t.build_monitor_command(run_id)

    t.validate_command(command)
    t.validate_executable()
    t.build_environment()

    # Anchor the deadline to the original persistent
    # submission reservation, not a new monitoring session.
    reserved_at = j.parse_timestamp(current["submission_reserved_at"])

    current_time = j.parse_timestamp(j.now())

    elapsed_before_monitoring = (current_time - reserved_at).total_seconds()

    require(
        elapsed_before_monitoring >= 0,
        "Invalid submission reservation timestamp.",
    )

    started = time.monotonic()

    deadline = started + max(
        0,
        MONITOR_TIMEOUT_SECONDS - elapsed_before_monitoring,
    )

    attempts = 0

    try:
        while attempts < MAX_MONITOR_ATTEMPTS:

            remaining = deadline - time.monotonic()

            # Leave enough time for the complete bounded
            # CLI invocation before reserving its budget.
            require(
                remaining >= t.SUBPROCESS_TIMEOUT_SECONDS,
                "Monitoring deadline reached.",
            )

            t.authorize(authorized)

            t.validate_executable()
            ledger.reserve_monitor(
                run_id,
                authorized=True,
            )

            attempts += 1

            # Recheck the deadline after the reservation.
            require(
                deadline - time.monotonic() >= t.SUBPROCESS_TIMEOUT_SECONDS,
                "Insufficient time for monitoring request.",
            )

            t.authorize(authorized)

            response = t.execute_cli(
                command,
                authorized=authorized,
            )

            status = parse_monitor_response(
                response,
                expected_run_id=run_id,
            )

            # Terminal transitions consume the outstanding
            # reservation directly. Do not confirm first.
            if status.terminal:

                if status.successful:
                    ledger.complete(
                        run_id,
                        authorized=True,
                    )

                    final_status = "COMPLETED"

                else:
                    ledger.fail(
                        run_id,
                        authorized=True,
                    )

                    final_status = "FAILED"

                return MonitoringResult(
                    job_id=status.job_id,
                    run_id=status.run_id,
                    date_scope=submission.date_scope,
                    lifecycle_state=status.lifecycle_state,
                    result_state=status.result_state,
                    status=final_status,
                    monitor_attempts=attempts,
                    elapsed_seconds=round(
                        time.monotonic() - started,
                        3,
                    ),
                )

            # Only nonterminal responses use confirmation.
            ledger.confirm_monitor(
                run_id,
                authorized=True,
            )

            require(
                attempts < MAX_MONITOR_ATTEMPTS,
                "Monitoring invocation limit reached.",
            )

            remaining = deadline - time.monotonic()

            require(
                remaining >= POLL_INTERVAL_SECONDS + t.SUBPROCESS_TIMEOUT_SECONDS,
                "Insufficient time for another poll.",
            )

            time.sleep(POLL_INTERVAL_SECONDS)

        raise JobMonitorError("Monitoring invocation limit reached.")

    except BaseException as error:

        preserve_uncertain(submission)

        if isinstance(error, KeyboardInterrupt):
            raise KeyboardInterrupt(
                "Databricks monitoring interrupted. "
                "Inspect the ledger; do not retry."
            ) from None

        if isinstance(error, SystemExit):
            raise SystemExit(
                "Databricks monitoring stopped. " "Inspect the ledger; do not retry."
            ) from None

        raise JobMonitorError(
            "Databricks monitoring outcome requires "
            "investigation. Inspect the ledger; do not retry."
        ) from None
