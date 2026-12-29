"""Read-only diagnosis and explicitly authorized local report recovery."""

import argparse
import json
from collections import Counter
from datetime import datetime, timezone

from . import daily_ingestion as planner
from . import daily_transport as transport
from .daily_ingestion_ledger import DEFAULT_PATH, DailyIngestionLedger, validate_plan


class DailyRecoveryError(RuntimeError):
    """Recovery inspection failed or execution is unsafe."""


RECOVERY_ACTIONS = {
    "AVAILABLE": "VALIDATE_AND_EXPLICITLY_CLAIM",
    "IN_PROGRESS": "BLOCK_AND_INVESTIGATE",
    "FAILED": "BLOCK_AND_INVESTIGATE",
    "COMPLETED": "VALIDATE_EXECUTION_REPORT",
}
OBJECT_STATES = (
    "AVAILABLE",
    "PUT_RESERVED",
    "PUT_CONFIRMED",
    "GET_RESERVED",
    "VERIFIED",
)


def inspect_recovery(ledger_path=DEFAULT_PATH):
    """Inspect validated ledger state without changing it."""
    try:
        snapshot = DailyIngestionLedger(ledger_path).snapshot()
    except Exception:
        raise DailyRecoveryError(
            "Ledger inspection failed. Execution blocked; do not reset the ledger."
        ) from None
    batches, unresolved, unclaimed, completed = [], [], [], []
    for scope, batch in sorted(snapshot["batches"].items()):
        status = batch["status"]
        if status not in RECOVERY_ACTIONS:
            raise DailyRecoveryError("Unknown batch status. Execution blocked.")
        states = batch["object_states"]
        if any(state not in OBJECT_STATES for state in states.values()):
            raise DailyRecoveryError("Unknown object state. Execution blocked.")
        counts = Counter(states.values())
        batches.append(
            {
                "date_scope": scope,
                "plan_sha256": batch["plan_sha256"],
                "status": status,
                "recovery_action": RECOVERY_ACTIONS[status],
                "object_count": len(states),
                "object_state_counts": {
                    state: counts[state] for state in OBJECT_STATES
                },
                "uncertain_upload_keys": sorted(
                    k for k, s in states.items() if s == "PUT_RESERVED"
                ),
                "unverified_download_keys": sorted(
                    k for k, s in states.items() if s == "GET_RESERVED"
                ),
                "confirmed_upload_keys": sorted(
                    k
                    for k, s in states.items()
                    if s in ("PUT_CONFIRMED", "GET_RESERVED", "VERIFIED")
                ),
                "verified_object_keys": sorted(
                    k for k, s in states.items() if s == "VERIFIED"
                ),
                "automatic_retry_allowed": False,
                "automatic_takeover_allowed": False,
            }
        )
        if status in ("IN_PROGRESS", "FAILED"):
            unresolved.append(scope)
        elif status == "AVAILABLE":
            unclaimed.append(scope)
        elif status == "COMPLETED":
            completed.append(scope)
    instant = datetime.now(timezone.utc)
    day, month = instant.date().isoformat(), instant.strftime("%Y-%m")
    daily_limits, monthly_limits = list(snapshot["daily_limits"]), list(
        snapshot["monthly_limits"]
    )
    daily_used = snapshot["usage"].get(day, [0] * 5)
    monthly_used = snapshot["usage"].get(month, [0] * 5)
    daily_remaining = [a - b for a, b in zip(daily_limits, daily_used, strict=True)]
    monthly_remaining = [
        a - b for a, b in zip(monthly_limits, monthly_used, strict=True)
    ]
    effective_remaining = [
        min(a, b) for a, b in zip(daily_remaining, monthly_remaining, strict=True)
    ]
    return {
        "schema_version": 1,
        "inspection_mode": "read_only",
        "inspected_at_utc": instant.isoformat(),
        "batch_count": len(batches),
        "unresolved_count": len(unresolved),
        "unclaimed_count": len(unclaimed),
        "completed_count": len(completed),
        "unresolved_scopes": unresolved,
        "unclaimed_scopes": unclaimed,
        "completed_scopes": completed,
        "unresolved_execution_blocks_registration": bool(unresolved),
        "recovery_review_required": bool(unresolved or unclaimed or completed),
        "budget": {
            "utc_day": day,
            "utc_month": month,
            "dimensions": [
                "put_requests",
                "get_requests",
                "total_requests",
                "upload_bytes",
                "download_read_bytes",
            ],
            "daily_limits": daily_limits,
            "daily_used": daily_used,
            "daily_remaining": daily_remaining,
            "monthly_limits": monthly_limits,
            "monthly_used": monthly_used,
            "monthly_remaining": monthly_remaining,
            "effective_remaining": effective_remaining,
        },
        "batches": batches,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "execution_authorized": False,
        "databricks_ingestion_authorized": False,
        "cloud_requests_made": 0,
        "ledger_modified": False,
    }


def recover_completed_report(
    live_manifest, *, expected_plan_sha256, authorized=False, ledger_path=DEFAULT_PATH
):
    """Reconstruct local evidence only; never authorize downstream or network operations."""
    if authorized is not True:
        raise DailyRecoveryError("Explicit local report recovery approval required.")
    try:
        plan, _ = planner.prepare_daily_batch(live_manifest)
        plan = validate_plan(plan)
        checksum = planner.plan_sha256(plan)
        if checksum != expected_plan_sha256:
            raise DailyRecoveryError("Approved plan checksum mismatch.")
        snapshot = DailyIngestionLedger(ledger_path).snapshot()
        scope = plan["date_scope"]
        batch = snapshot["batches"].get(scope)
        if batch is None or batch["status"] != "COMPLETED":
            raise DailyRecoveryError("Only completed batches may recover reports.")
        if batch["plan_sha256"] != checksum:
            raise DailyRecoveryError("Stored plan checksum mismatch.")
        expected = {obj["key"]: "VERIFIED" for obj in plan["objects"]}
        if len(expected) != 10 or batch["object_states"] != expected:
            raise DailyRecoveryError("Verified object inventory mismatch.")
        path = transport.report_path_for(plan)
        report = {
            "schema_version": 1,
            "status": "success",
            "execution_mode": "reconstructed_completed_ledger_evidence",
            "report_reconstructed": True,
            "date_scope": scope,
            "plan_sha256": checksum,
            "extraction_run_id": plan["extraction_run_id"],
            "live_run_id": plan["live_run_id"],
            "started_at_utc": None,
            "completed_at_utc": None,
            "reconstructed_at_utc": datetime.now(timezone.utc).isoformat(),
            "failure_code": None,
            "ledger": snapshot,
            "automatic_retry_enabled": False,
            "production_enabled": False,
            "databricks_ingestion_eligible": False,
            "databricks_ingestion_authorized": False,
            "execution_authorized": False,
            "cloud_requests_made": 0,
            "ledger_modified": False,
        }
        transport.persist_report(path, report)
        return {**report, "report_path": str(path)}
    except DailyRecoveryError:
        raise
    except Exception:
        raise DailyRecoveryError(
            "Report recovery blocked or failed. Preserve existing evidence; do not retry cloud ingestion."
        ) from None


def main():
    parser = argparse.ArgumentParser(
        description="Inspect or recover local daily ingestion evidence."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--inspect", action="store_true")
    mode.add_argument("--recover-report", action="store_true")
    parser.add_argument("--ledger-path", default=str(DEFAULT_PATH))
    parser.add_argument("--live-manifest")
    parser.add_argument("--expected-plan-sha256")
    parser.add_argument("--authorize-report-recovery", action="store_true")
    args = parser.parse_args()
    if args.inspect and (
        args.live_manifest is not None
        or args.expected_plan_sha256 is not None
        or args.authorize_report_recovery
    ):
        parser.error("Report recovery options cannot be used with --inspect.")
    if args.recover_report and not (
        args.live_manifest
        and args.expected_plan_sha256
        and args.authorize_report_recovery
    ):
        parser.error(
            "Report recovery requires manifest, approved checksum and explicit authorization."
        )
    try:
        if args.inspect:
            report = inspect_recovery(args.ledger_path)
        else:
            report = recover_completed_report(
                args.live_manifest,
                expected_plan_sha256=args.expected_plan_sha256,
                authorized=args.authorize_report_recovery,
                ledger_path=args.ledger_path,
            )
        print(json.dumps(report, indent=2, ensure_ascii=False))
        return 2 if args.inspect and report["unresolved_count"] else 0
    except DailyRecoveryError as error:
        print(
            json.dumps(
                {
                    "status": "blocked",
                    "error": str(error),
                    "execution_authorized": False,
                    "cloud_requests_made": 0,
                },
                indent=2,
            )
        )
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
