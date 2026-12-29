"""Offline, operator-attested Databricks execution reconciliation."""

from __future__ import annotations

from dataclasses import dataclass

from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from databricks_integration import job_monitor as m
from supabase_integration import daily_ingestion as p

RECONCILABLE_STATES = frozenset(
    {
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "UNCERTAIN",
    }
)


class JobReconciliationError(RuntimeError):
    """Raised when reconciliation cannot safely proceed."""


@dataclass(frozen=True)
class ReconciliationResult:
    """Validated operator-attested reconciliation evidence."""

    job_id: int
    run_id: int
    date_scope: str
    previous_status: str
    proposed_status: str
    lifecycle_state: str
    result_state: str | None
    request_sha256: str
    plan_sha256: str
    evidence_sha256: str
    last_event_at: str

    evidence_source: str = "operator_supplied"
    provider_authenticated: bool = False
    ledger_modified: bool = False
    cloud_requests_made: int = 0
    automatic_retry_enabled: bool = False
    automatic_resume_enabled: bool = False


def require(condition, message):
    if not condition:
        raise JobReconciliationError(message)


def inspect_unresolved_executions(ledger):
    """Inspect unresolved executions without modifying the ledger."""

    require(
        type(ledger) is j.DatabricksJobLedger,
        "Invalid execution ledger.",
    )

    snapshot = ledger.snapshot()

    return tuple(
        {
            "date_scope": scope,
            "status": job["status"],
            "run_id": job["run_id"],
            "request_sha256": job["request_sha256"],
            "plan_sha256": job["plan_sha256"],
            "submission_attempts": job["submission_attempts"],
            "monitor_attempts": job["monitor_attempts"],
            "cancel_attempts": job["cancel_attempts"],
            "monitor_pending": job["monitor_pending"],
            "cancel_pending": job["cancel_pending"],
            "last_event_at": job["last_event_at"],
            "requires_manual_review": True,
        }
        for scope, job in sorted(snapshot["jobs"].items())
        if job["status"] in j.BLOCKING_STATES
    )


def prepare_reconciliation(
    ledger,
    *,
    date_scope,
    expected_request_sha256,
    expected_plan_sha256,
    response,
    authorized=False,
):
    """Validate terminal evidence without changing execution state."""

    require(
        authorized is True,
        "Explicit reconciliation authorization required.",
    )

    require(
        type(ledger) is j.DatabricksJobLedger,
        "Invalid execution ledger.",
    )

    j.validate_scope(date_scope)

    h.validate_checksum(expected_request_sha256)
    h.validate_checksum(expected_plan_sha256)

    snapshot = ledger.snapshot()

    current = snapshot["jobs"].get(date_scope)

    require(
        isinstance(current, dict),
        "Execution is not registered.",
    )

    require(
        current["status"] in RECONCILABLE_STATES,
        "Execution cannot be reconciled.",
    )

    require(
        current["submission_attempts"] == 1,
        "Execution submission was not reserved.",
    )

    require(
        current["request_sha256"] == expected_request_sha256,
        "Execution request checksum mismatch.",
    )

    require(
        current["plan_sha256"] == expected_plan_sha256,
        "Execution plan checksum mismatch.",
    )

    run_id = current["run_id"]

    require(
        run_id is not None,
        "Unknown remote run ID requires manual investigation.",
    )

    j.validate_run_id(run_id)

    status = m.parse_monitor_response(
        response,
        expected_run_id=run_id,
    )

    require(
        status.terminal,
        "Remote execution is not terminal.",
    )

    proposed_status = "COMPLETED" if status.successful else "FAILED"

    return ReconciliationResult(
        job_id=status.job_id,
        run_id=status.run_id,
        date_scope=date_scope,
        previous_status=current["status"],
        proposed_status=proposed_status,
        lifecycle_state=status.lifecycle_state,
        result_state=status.result_state,
        request_sha256=current["request_sha256"],
        plan_sha256=current["plan_sha256"],
        evidence_sha256=p.sha256(response),
        last_event_at=current["last_event_at"],
    )


def record_reconciliation(
    ledger,
    *,
    date_scope,
    expected_request_sha256,
    expected_plan_sha256,
    response,
    expected_evidence_sha256,
    operator_attested=False,
    authorized=False,
):
    """Persist an operator-attested terminal execution review."""

    from dataclasses import replace

    require(
        authorized is True,
        "Explicit reconciliation authorization required.",
    )

    require(
        operator_attested is True,
        "Explicit operator attestation required.",
    )

    h.validate_checksum(expected_evidence_sha256)

    prepared = prepare_reconciliation(
        ledger,
        date_scope=date_scope,
        expected_request_sha256=expected_request_sha256,
        expected_plan_sha256=expected_plan_sha256,
        response=response,
        authorized=authorized,
    )

    require(
        prepared.evidence_sha256 == expected_evidence_sha256,
        "Reconciliation evidence checksum mismatch.",
    )

    with j.transaction(ledger.path, write=True) as db:

        jobs, usage_before = j.read_state(db)

        current = jobs.get(date_scope)

        require(
            isinstance(current, dict),
            "Execution is not registered.",
        )

        require(
            current["status"] == prepared.previous_status
            and current["run_id"] == prepared.run_id
            and current["last_event_at"] == prepared.last_event_at,
            "Execution changed during reconciliation.",
        )

        require(
            current["request_sha256"] == prepared.request_sha256
            and current["plan_sha256"] == prepared.plan_sha256,
            "Execution checksum changed.",
        )

        require(
            "manual_reconciliation" not in current,
            "Execution reconciliation already recorded.",
        )

        kind = (
            f"RECONCILIATION:"
            f"{prepared.proposed_status}:"
            f"{prepared.evidence_sha256}"
        )

        j.DatabricksJobLedger._append(
            db,
            date_scope,
            kind,
            current["owner"],
            prepared.run_id,
        )

        updated_jobs, usage_after = j.read_state(db)

        updated = updated_jobs[date_scope]

        require(
            usage_after == usage_before,
            "Reconciliation modified budget accounting.",
        )

        for field in (
            "owner",
            "status",
            "run_id",
            "submission_attempts",
            "monitor_attempts",
            "cancel_attempts",
            "monitor_pending",
            "cancel_pending",
        ):
            require(
                updated[field] == current[field],
                "Reconciliation modified protected execution state.",
            )

        review = updated["manual_reconciliation"]

        require(
            review["evidence_sha256"] == prepared.evidence_sha256
            and review["proposed_status"] == prepared.proposed_status
            and review["provider_authenticated"] is False
            and review["execution_block_released"] is False,
            "Persistent reconciliation evidence mismatch.",
        )

    return replace(
        prepared,
        ledger_modified=True,
        last_event_at=updated["last_event_at"],
    )
