"""Collect local evidence for daily Telegram reports."""

from __future__ import annotations

import os
import stat

from datetime import datetime, timezone
from pathlib import Path

from notifications import daily_report as report
from notifications import daily_report_evidence as evidence

# ==================================================
# CONFIGURATION
# ==================================================


PROJECT_ROOT = Path(__file__).resolve().parents[1]

METADATA_DIRECTORY = Path("data/metadata")

DATABRICKS_CATEGORY_INDICES = {
    "databricks_submissions": 0,
    "databricks_monitoring": 1,
    "databricks_cancellations": 2,
}

DATABRICKS_REVIEW_STATES = frozenset(
    {
        "FAILED",
        "UNCERTAIN",
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
    }
)

LIVE_REPORT_DELIVERY_READY = False


class DailyReportCollectorError(RuntimeError):
    """Raised when local evidence cannot be collected safely."""


def require(condition, message):

    if not condition:

        raise DailyReportCollectorError(message)


# ==================================================
# SAFE ARTIFACT READING
# ==================================================


def resolve_artifact_path(
    path,
    *,
    project_root=PROJECT_ROOT,
):

    root = Path(project_root).absolute()

    candidate = Path(path)

    if not candidate.is_absolute():

        candidate = root / candidate

    require(
        ".." not in candidate.parts,
        "Parent traversal is not allowed.",
    )

    require(
        not any(
            item.is_symlink()
            for item in (
                candidate,
                *candidate.parents,
            )
        ),
        "Symbolic links are not allowed.",
    )

    resolved = candidate.resolve(strict=True)

    data_root = (root / "data").resolve(strict=True)

    require(
        resolved.is_relative_to(data_root),
        "Artifact outside project data directory.",
    )

    require(
        resolved.is_file(),
        "Artifact is not a regular file.",
    )

    return resolved


def read_artifact(
    path,
    *,
    project_root=PROJECT_ROOT,
):

    resolved = resolve_artifact_path(
        path,
        project_root=project_root,
    )

    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK

    descriptor = os.open(
        resolved,
        flags,
    )

    try:

        before = os.fstat(descriptor)

        require(
            stat.S_ISREG(before.st_mode),
            "Invalid artifact file type.",
        )

        require(
            0 < before.st_size <= evidence.MAX_ARTIFACT_BYTES,
            "Invalid artifact size.",
        )

        with os.fdopen(
            descriptor,
            "rb",
            closefd=False,
        ) as handle:

            payload = handle.read(evidence.MAX_ARTIFACT_BYTES + 1)

        after = os.fstat(descriptor)

        require(
            len(payload) == before.st_size
            and before.st_size == after.st_size
            and before.st_mtime_ns == after.st_mtime_ns
            and before.st_ctime_ns == after.st_ctime_ns,
            "Artifact changed during collection.",
        )

        evidence.sha256_bytes(payload)

        return payload

    finally:

        os.close(descriptor)


def read_json_artifact(
    path,
    *,
    project_root=PROJECT_ROOT,
):

    return evidence.parse_artifact(
        read_artifact(
            path,
            project_root=project_root,
        )
    )


# ==================================================
# PIPELINE ARTIFACT COLLECTION
# ==================================================


def collect_processing_evidence(
    *,
    measurement_date,
    daily_manifest_path,
    project_root=PROJECT_ROOT,
):

    report.validate_date(measurement_date)

    daily = read_json_artifact(
        daily_manifest_path,
        project_root=project_root,
    )

    require(
        daily.get("date_utc") == measurement_date,
        "Daily manifest date mismatch.",
    )

    live = read_json_artifact(
        daily["live_run_manifest"],
        project_root=project_root,
    )

    extraction_payload = read_artifact(
        live["extraction_manifest"],
        project_root=project_root,
    )

    require(
        evidence.require_sha256(live.get("extraction_manifest_sha256"))
        == evidence.sha256_bytes(extraction_payload),
        "Extraction manifest checksum mismatch.",
    )

    extraction = evidence.parse_artifact(extraction_payload)

    silver_payload = read_artifact(
        live["silver_file"],
        project_root=project_root,
    )

    gold_payload = read_artifact(
        live["gold_file"],
        project_root=project_root,
    )

    processing = evidence.normalize_processing_evidence(
        measurement_date=measurement_date,
        daily_manifest=daily,
        live_manifest=live,
        extraction_manifest=extraction,
        silver_payload=silver_payload,
        gold_payload=gold_payload,
    )

    return {
        "processing": processing,
        "daily_manifest": daily,
        "live_manifest": live,
        "extraction_manifest": extraction,
    }


# ==================================================
# CURRENT LOCAL BUDGET COLLECTION
# ==================================================


def collect_budget_snapshots(
    *,
    project_root=PROJECT_ROOT,
):

    from openaq_request_ledger import (
        OpenAQRequestLedger,
        DEFAULT_LEDGER_PATH,
    )

    from supabase_integration.daily_ingestion_ledger import (
        DailyIngestionLedger,
        DEFAULT_PATH as SUPABASE_LEDGER_PATH,
    )

    from databricks_integration.job_ledger import (
        DatabricksJobLedger,
        DEFAULT_PATH as DATABRICKS_LEDGER_PATH,
    )

    root = Path(project_root).absolute()

    require(
        root == PROJECT_ROOT,
        "Budget collection requires the project root.",
    )

    started = datetime.now(timezone.utc)

    snapshots = {
        "openaq_snapshot": None,
        "supabase_snapshot": None,
        "databricks_snapshot": None,
    }

    collection_status = {}

    sources = (
        (
            "openaq_snapshot",
            DEFAULT_LEDGER_PATH,
            lambda path: OpenAQRequestLedger(
                path=path,
                authorized=False,
            ),
        ),
        (
            "supabase_snapshot",
            SUPABASE_LEDGER_PATH,
            DailyIngestionLedger,
        ),
        (
            "databricks_snapshot",
            DATABRICKS_LEDGER_PATH,
            DatabricksJobLedger,
        ),
    )

    for key, path, factory in sources:

        try:

            safe_path = resolve_artifact_path(
                path,
                project_root=root,
            )

            ledger = factory(safe_path)

            snapshots[key] = ledger.snapshot()

            collection_status[key] = "AVAILABLE"

        except Exception:

            # Missing or invalid evidence must not
            # be reported as zero usage.

            snapshots[key] = None

            collection_status[key] = "UNAVAILABLE"

    finished = datetime.now(timezone.utc)

    require(
        started.date() == finished.date(),
        "UTC budget period changed during collection.",
    )

    observed_at = finished.isoformat()

    # Validate each snapshot independently.

    validators = {
        "openaq_snapshot": (
            lambda snapshot: evidence.normalize_openaq_budget(
                snapshot,
                observed_at,
            )
        ),
        "supabase_snapshot": (
            lambda snapshot: evidence.normalize_supabase_budget(
                snapshot,
                observed_at,
            )
        ),
        "databricks_snapshot": (
            lambda snapshot: evidence.normalize_databricks_budget(
                snapshot,
                observed_at,
                category_indices=(DATABRICKS_CATEGORY_INDICES),
            )
        ),
    }

    for key, validator in validators.items():

        if snapshots[key] is None:

            continue

        try:

            validator(snapshots[key])

        except Exception:

            snapshots[key] = None

            collection_status[key] = "UNAVAILABLE"

    return {
        **snapshots,
        "observed_at_utc": observed_at,
        "collection_status": collection_status,
    }


# ==================================================
# NOTIFICATION PREFERENCES
# ==================================================


def collect_notification_preferences():

    from notifications.preferences import (
        NotificationPreferenceStore,
    )

    try:

        preferences = NotificationPreferenceStore().snapshot()

        return {
            "notifications_enabled": (preferences.notifications_enabled),
            "resource_monitoring_enabled": (preferences.resource_monitoring_enabled),
            "budget_protection_enabled": (preferences.budget_protection_enabled),
            "automatic_resend_enabled": (preferences.automatic_resend_enabled),
        }

    except Exception:

        # Do not initialize a missing preferences
        # database or invent its current settings.

        return {
            "notifications_enabled": None,
            "resource_monitoring_enabled": None,
            "budget_protection_enabled": None,
            "automatic_resend_enabled": None,
        }


# ==================================================
# UNRESOLVED EXECUTION ACCOUNTING
# ==================================================


def collect_unresolved_execution_count(
    databricks_snapshot,
):

    if databricks_snapshot is None:

        return None

    jobs = evidence.require_dict(
        databricks_snapshot.get("jobs"),
        "Databricks jobs",
    )

    unresolved = 0

    for scope, job in jobs.items():

        evidence.require_dict(
            job,
            "Databricks job",
        )

        status = job.get("status")

        require(
            status in (DATABRICKS_REVIEW_STATES | {"AVAILABLE", "COMPLETED"}),
            "Unknown Databricks execution state.",
        )

        if status in DATABRICKS_REVIEW_STATES:

            unresolved += 1

    return unresolved


# ==================================================
# COMPLETE DAILY REPORT COLLECTION
# ==================================================


def collect_daily_report(
    *,
    measurement_date,
    daily_manifest_path,
    execution_report_path,
    project_root=PROJECT_ROOT,
):

    report.validate_date(measurement_date)

    artifacts = collect_processing_evidence(
        measurement_date=measurement_date,
        daily_manifest_path=daily_manifest_path,
        project_root=project_root,
    )

    execution = read_json_artifact(
        execution_report_path,
        project_root=project_root,
    )

    evidence.normalize_execution_report(
        execution,
        measurement_date,
    )

    ingestion_path = (
        METADATA_DIRECTORY
        / "supabase_daily_ingestion_reports"
        / f"{measurement_date}.json"
    )

    ingestion_payload = read_artifact(
        ingestion_path,
        project_root=project_root,
    )

    ingestion = evidence.parse_artifact(ingestion_payload)

    verified = evidence.normalize_supabase_ingestion_evidence(
        measurement_date=measurement_date,
        ingestion_report=ingestion,
        live_manifest=artifacts["live_manifest"],
        extraction_manifest=(artifacts["extraction_manifest"]),
        execution_report=execution,
        ingestion_payload=ingestion_payload,
    )

    processing = evidence.merge_ingestion_evidence(
        artifacts["processing"],
        verified,
    )

    budgets = collect_budget_snapshots(
        project_root=project_root,
    )

    result = evidence.build_report_evidence(
        measurement_date=measurement_date,
        processing_evidence=processing,
        execution_report=execution,
        openaq_snapshot=budgets["openaq_snapshot"],
        supabase_snapshot=budgets["supabase_snapshot"],
        databricks_snapshot=(budgets["databricks_snapshot"]),
        databricks_category_indices=(DATABRICKS_CATEGORY_INDICES),
        observed_at_utc=budgets["observed_at_utc"],
    )

    preferences = collect_notification_preferences()

    result["safety"] = {
        **preferences,
        "unresolved_executions": (
            collect_unresolved_execution_count(budgets["databricks_snapshot"])
        ),
        "automatic_retry_enabled": (execution.get("automatic_retry_enabled")),
        "automatic_resume_enabled": (execution.get("automatic_resume_enabled")),
        "heartbeat": "UNKNOWN",
    }

    # Keep provider evidence separate from local request budgets.
    from notifications import resource_monitor as rm
    from notifications import resource_collector as rc
    from notifications.provider_resource_adapters import (
        read_stored_observation,
        read_github_resource_observation,
        read_github_billing_summary,
        build_unknown_github_billing_summary,
    )
    from notifications.pipeline_control import PipelineControlStore
    from notifications.telegram_budget import TelegramRequestLedger
    from notifications.github_actions_usage_budget import (
        GitHubUsageRequestLedger,
        DEFAULT_PATH as GITHUB_PATH,
    )
    from notifications.supabase_usage_budget import (
        SupabaseUsageRequestLedger,
        DEFAULT_PATH as SUPABASE_MANAGEMENT_PATH,
    )
    from notifications.resource_evidence_store import ResourceEvidenceStore

    result["supabase_resources"] = {}
    result["other_resources"] = {}
    result["provider_resource_details"] = {}
    status = dict(budgets["collection_status"])
    now = rm.utc_now()
    budget_day = rm.parse_utc_timestamp(budgets["observed_at_utc"]).date()
    require(now.date() == budget_day, "UTC budget period changed.")
    result["github_billing"] = build_unknown_github_billing_summary(
        year=now.year, month=now.month
    )

    # Never read production ledgers when collecting fixture reports.
    local_root = Path(project_root).absolute() == PROJECT_ROOT
    for period in ("daily", "monthly"):
        entries = result.setdefault(f"{period}_budgets", {})
        entries["telegram_requests"] = None
        entries["github_actions_requests"] = None
        for key in (
            "supabase_management_requests",
            "supabase_catalog_requests",
            "supabase_usage_requests",
        ):
            entries[key] = None
    status["telegram_snapshot"] = "UNAVAILABLE"
    status["github_actions_snapshot"] = "UNAVAILABLE"
    status["supabase_management_snapshot"] = "UNAVAILABLE"
    status["github_billing"] = "UNAVAILABLE"
    result["safety"]["pipeline_paused"] = None

    if local_root:
        try:
            snapshot = TelegramRequestLedger().snapshot()
            observed = rm.utc_now()
            require(observed.date() == budget_day, "UTC budget period changed.")
            daily, monthly = rc.normalize_telegram_budget(
                snapshot, observed.isoformat()
            )
            result["daily_budgets"].update(daily)
            result["monthly_budgets"].update(monthly)
            status["telegram_snapshot"] = "AVAILABLE"
        except Exception:
            pass
        try:
            safe_path = resolve_artifact_path(GITHUB_PATH, project_root=project_root)
            snapshot = GitHubUsageRequestLedger(safe_path).snapshot()
            observed = rm.utc_now()
            require(observed.date() == budget_day, "UTC budget period changed.")
            daily, monthly = rc.normalize_github_budget(snapshot, observed.isoformat())
            result["daily_budgets"].update(daily)
            result["monthly_budgets"].update(monthly)
            status["github_actions_snapshot"] = "AVAILABLE"
        except Exception:
            pass
        try:
            safe_path = resolve_artifact_path(
                SUPABASE_MANAGEMENT_PATH, project_root=project_root
            )
            snapshot = SupabaseUsageRequestLedger(safe_path).snapshot()
            observed = rm.utc_now()
            require(observed.date() == budget_day, "UTC budget period changed.")
            daily, monthly = rc.normalize_supabase_management_budget(
                snapshot, observed.isoformat()
            )
            expected = {
                "supabase_management_requests",
                "supabase_catalog_requests",
                "supabase_usage_requests",
            }
            require(
                set(daily) == set(monthly) == expected,
                "Unexpected Management budget categories.",
            )
            result["daily_budgets"].update(daily)
            result["monthly_budgets"].update(monthly)
            status["supabase_management_snapshot"] = "AVAILABLE"
        except Exception:
            pass
        try:
            result["github_billing"] = read_github_billing_summary(now=rm.utc_now())
            status["github_billing"] = result["github_billing"]["status"]
        except Exception:
            status["github_billing"] = "EVIDENCE_UNAVAILABLE_OR_INVALID"
            result["github_billing"]["status"] = status["github_billing"]
        try:
            result["safety"]["pipeline_paused"] = (
                PipelineControlStore().snapshot().paused
            )
        except Exception:
            pass

    now = rm.utc_now()
    require(now.date() == budget_day, "UTC budget period changed.")
    store = ResourceEvidenceStore() if local_root else None
    for provider, names in rm.PROVIDER_METRICS.items():
        target = (
            result["supabase_resources"]
            if provider is rm.Provider.SUPABASE
            else result["other_resources"]
        )
        for name in names:
            target[name] = None
            try:
                if store is None:
                    raise DailyReportCollectorError("Nonproduction report root.")
                if provider is rm.Provider.GITHUB_ACTIONS:
                    metric = read_github_resource_observation(name, store=store)
                else:
                    metric = read_stored_observation(provider, name, store=store)
                decision = rm.evaluate_metric(metric, now=now)
                result["provider_resource_details"][name] = {
                    "status": decision.status.value,
                    "source": (
                        metric.source.value if metric.source is not None else None
                    ),
                    "observed_at_utc": metric.observed_at_utc,
                    "billing_period_start": metric.billing_period_start,
                    "billing_period_end": metric.billing_period_end,
                    "provider_billing_verified": False,
                }
                if decision.status not in (
                    rm.UsageStatus.UNKNOWN,
                    rm.UsageStatus.UNAVAILABLE,
                    rm.UsageStatus.STALE,
                ) and metric.source in (
                    rm.EvidenceSource.PROVIDER_API,
                    rm.EvidenceSource.PROVIDER_DASHBOARD,
                ):
                    usage = {
                        "status": "AVAILABLE",
                        "used": metric.used,
                        "limit": metric.limit,
                        "unit": metric.unit,
                        "observed_at_utc": metric.observed_at_utc,
                    }
                    report.format_usage(name, usage)
                    target[name] = usage
            except Exception:
                result["provider_resource_details"][name] = {
                    "status": "UNAVAILABLE",
                    "provider_billing_verified": False,
                }

    result["provider_billing_verified"] = False

    require(rm.utc_now().date() == budget_day, "UTC budget period changed.")
    messages = report.build_daily_report(result)

    require(
        bool(messages),
        "No report messages generated.",
    )

    require(
        all(
            0 < report.message_units(message) <= report.MAX_MESSAGE_UNITS
            for message in messages
        ),
        "Invalid report message length.",
    )

    return {
        "evidence": result,
        "messages": messages,
        "collection_status": status,
        "live_delivery_ready": (LIVE_REPORT_DELIVERY_READY),
        "delivery_attempted": False,
    }
