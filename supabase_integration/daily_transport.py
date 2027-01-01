"""Explicitly authorized recurring Supabase transport; no automatic recovery."""

import os
import json
from datetime import datetime, timezone
from pathlib import Path

import boto3
from botocore.config import Config

from . import daily_ingestion as planner
from .daily_ingestion_ledger import DailyIngestionLedger, validate_plan
from .s3_config import load_supabase_config
from .s3_storage import PreparedUpload, SupabaseS3StorageAdapter
from .batch_transport import (
    SingleRequestGuard,
    validate_config,
    upload_object,
    download_and_verify,
)

from notifications.pipeline_control import require_pipeline_unpaused

AUTHORIZATION_ENV = "SUPABASE_DAILY_INGESTION_ENABLED"
REPORT_DIR = planner.PROJECT_ROOT / "data/metadata/supabase_daily_ingestion_reports"


class DailyTransportError(RuntimeError):
    """Daily execution blocked or failed; never automatically retry."""


def require(condition, message):
    if not condition:
        raise DailyTransportError(message)


def authorize(authorized):
    require(
        authorized is True and os.environ.get(AUTHORIZATION_ENV) == "true",
        "Explicit daily execution authorization required.",
    )


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def build_client(config, *, authorized=False):
    authorize(authorized)
    validate_config(config)
    client = boto3.client(
        "s3",
        endpoint_url=config.endpoint,
        region_name=config.region,
        aws_access_key_id=config.access_key_id,
        aws_secret_access_key=config.secret_access_key,
        verify=True,
        config=Config(
            signature_version="s3v4",
            connect_timeout=10,
            read_timeout=20,
            retries={"total_max_attempts": 1, "mode": "standard"},
            s3={"addressing_style": "path"},
            proxies={},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    try:
        guard = SingleRequestGuard(config.endpoint, config.bucket)
        client.meta.events.register_first("before-send.s3", guard.check)
        return client, guard
    except BaseException:
        client.close()
        raise


def convert_objects(plan, objects, config):
    """Revalidate every prepared payload before any reservation or network call."""
    validate_config(config)
    plan = validate_plan(plan)
    adapter = SupabaseS3StorageAdapter(config)
    require(len(objects) == len(plan["objects"]), "Inventory size mismatch.")
    result = []
    for obj, expected in zip(objects, plan["objects"], strict=True):
        require(type(obj) is planner.PreparedObject, "Invalid prepared object.")
        prepared = PreparedUpload(
            bucket=config.bucket,
            key=obj.key,
            body=obj.body,
            content_type="application/gzip",
            compression="gzip",
            size_bytes=obj.size_bytes,
            original_size_bytes=obj.original_size_bytes,
            sha256_hex=obj.sha256_hex,
            original_sha256_hex=obj.original_sha256_hex,
        )
        require(
            type(prepared.original_size_bytes) is int
            and prepared.key == expected["key"]
            and prepared.size_bytes == expected["compressed_size_bytes"]
            and prepared.original_size_bytes == expected["original_size_bytes"]
            and prepared.sha256_hex == expected["compressed_sha256"]
            and prepared.original_sha256_hex == expected["original_sha256"],
            "Prepared payload differs from plan.",
        )
        result.append(adapter.validate_prepared_upload(prepared))
    return tuple(result)


def report_path_for(plan):
    directory = REPORT_DIR.absolute()
    require(
        not any(p.is_symlink() for p in (directory, *directory.parents)),
        "Unsafe report directory.",
    )
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / (plan["measurement_date_utc"] + ".json")
    require(
        not path.exists() and not path.is_symlink(), "Execution report already exists."
    )
    return path


def persist_report(path, report):
    """Exclusive report creation; a partial report blocks subsequent execution."""
    data = (
        json.dumps(report, ensure_ascii=False, sort_keys=True, indent=2) + "\n"
    ).encode()
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
    with os.fdopen(fd, "wb") as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def execute_daily(
    live_manifest,
    *,
    expected_plan_sha256,
    authorized=False,
    recover_unclaimed=False,
):
    """Execute a fresh or explicitly approved unclaimed plan."""
    authorize(authorized)
    # Persistent pipeline pause protection.
    require_pipeline_unpaused()
    try:
        require(type(recover_unclaimed) is bool, "Invalid recovery authorization.")
        plan, objects = planner.prepare_daily_batch(live_manifest)
        plan = validate_plan(plan)
        checksum = planner.plan_sha256(plan)
        require(checksum == expected_plan_sha256, "Approved plan checksum mismatch.")
        config = load_supabase_config()
        prepared = convert_objects(plan, objects, config)
        ledger = DailyIngestionLedger()
        before = ledger.snapshot()
        scope = plan["date_scope"]
        require(
            not any(
                b["status"] in ("IN_PROGRESS", "FAILED")
                for b in before["batches"].values()
            ),
            "Unresolved execution blocks daily transport.",
        )
        existing = before["batches"].get(scope)
        if recover_unclaimed:
            require(existing is not None, "No registered plan available for recovery.")
            require(
                existing["status"] == "AVAILABLE",
                "Only unclaimed plans may be recovered.",
            )
            require(
                existing["plan_sha256"] == checksum, "Recovery plan checksum mismatch."
            )
            expected_states = {obj["key"]: "AVAILABLE" for obj in plan["objects"]}
            require(
                existing["object_states"] == expected_states,
                "Recovery object states mismatch.",
            )
        else:
            require(existing is None, "Date already registered.")

        instant = datetime.now(timezone.utc)
        daily_used = before["usage"].get(instant.date().isoformat(), [0] * 5)
        monthly_used = before["usage"].get(instant.strftime("%Y-%m"), [0] * 5)
        required_budget = (
            plan["max_upload_attempts"],
            plan["max_download_attempts"],
            plan["max_cloud_requests"],
            plan["max_upload_bytes"],
            plan["max_download_read_bytes"],
        )
        for used, limits in (
            (daily_used, before["daily_limits"]),
            (monthly_used, before["monthly_limits"]),
        ):
            require(
                all(
                    consumed + required <= limit
                    for consumed, required, limit in zip(
                        used, required_budget, limits, strict=True
                    )
                ),
                "Insufficient remaining ingestion budget.",
            )

        path = report_path_for(plan)
        authorize(authorized)
        if not recover_unclaimed:
            require(
                ledger.register(plan, authorized=True) == checksum,
                "Registration checksum mismatch.",
            )
        ledger.claim(scope, expected_plan_sha256=checksum, authorized=True)
    except Exception:
        raise DailyTransportError(
            "Daily preflight or claim failed; inspect ledger before proceeding."
        ) from None

    started = utc_now()
    client = None
    snapshot = None
    status = "uncertain"
    failure = None
    stage = "CLIENT_INITIALIZATION_FAILED"
    interrupted = False
    try:
        client, guard = build_client(config, authorized=authorized)
        for obj in prepared:
            stage = "AUTHORIZATION_FAILED"
            authorize(authorized)
            stage = "UPLOAD_FAILED"
            upload_object(client, guard, ledger, obj)
            stage = "AUTHORIZATION_FAILED"
            authorize(authorized)
            stage = "DOWNLOAD_VERIFICATION_FAILED"
            download_and_verify(client, guard, ledger, obj)
        stage = "CLIENT_CLEANUP_FAILED"
        client.close()
        client = None
        stage = "LEDGER_FINALIZATION_FAILED"
        ledger.complete()
        snapshot = ledger.snapshot()
        require(
            snapshot["batches"][plan["date_scope"]]["status"] == "COMPLETED",
            "Completion not confirmed.",
        )
        status = "success"
    except BaseException as error:
        interrupted = not isinstance(error, Exception)
        failure = "EXECUTION_INTERRUPTED" if interrupted else stage
        try:
            ledger.fail()
            status = "failed"
        except Exception:
            status = "uncertain"
        try:
            snapshot = ledger.snapshot()
        except Exception:
            snapshot = None
    finally:
        if client is not None:
            try:
                client.close()
            except Exception:
                failure = failure or "CLIENT_CLEANUP_FAILED"
                status = "uncertain"

    report = {
        "schema_version": 1,
        "status": status,
        "execution_mode": "controlled_daily_cloud_ingestion",
        "date_scope": plan["date_scope"],
        "plan_sha256": checksum,
        "extraction_run_id": plan["extraction_run_id"],
        "live_run_id": plan["live_run_id"],
        "started_at_utc": started,
        "completed_at_utc": utc_now(),
        "failure_code": failure,
        "ledger": snapshot,
        "automatic_retry_enabled": False,
        "production_enabled": False,
        "databricks_ingestion_eligible": status == "success",
    }
    try:
        persist_report(path, report)
    except Exception:
        raise DailyTransportError(
            "Report persistence failed; downstream blocked. Inspect ledger; do not retry."
        ) from None
    if interrupted:
        raise KeyboardInterrupt(
            "Daily execution interrupted; inspect ledger; do not retry."
        ) from None
    if status != "success":
        raise DailyTransportError(
            f"Daily execution stopped: {failure}. Inspect ledger; do not retry."
        ) from None
    return {**report, "report_path": str(path)}
