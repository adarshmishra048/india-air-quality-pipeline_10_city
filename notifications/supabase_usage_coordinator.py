"""Budget-protected Supabase usage collection coordinator."""

from __future__ import annotations

import fcntl
import os
import stat
import time

from contextlib import contextmanager
from pathlib import Path

from notifications import supabase_usage_collector as uc
from notifications import supabase_usage_budget as ub
from notifications import supabase_usage_catalog_cache as cc
from notifications import supabase_usage_evidence as ue

# ==================================================
# CONFIGURATION
# ==================================================

PROJECT_ROOT = Path(__file__).resolve().parents[1]

LOCK_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "locks" / "supabase_usage_coordinator.lock"
)

SCHEMA_VERSION = 1

LIVE_COORDINATOR_READY = False

AUTHORIZATION_ENV = "PIPELINE_SUPABASE_USAGE_COORDINATOR_ENABLED"

EXPECTED_METRIC_COUNT = 11
EXPECTED_METER_COUNT = 9

REQUEST_INTERVAL_SECONDS = 2


# ==================================================
# ERRORS AND AUTHORIZATION
# ==================================================


class SupabaseUsageCoordinatorError(RuntimeError):
    pass


def require(condition, message):

    if not condition:
        raise SupabaseUsageCoordinatorError(message)


def coordinator_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_COORDINATOR_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and uc.collection_authorized(authorized=True)
        and ub.budget_authorized(authorized=True)
        and cc.cache_authorized(authorized=True)
        and ue.evidence_authorized(authorized=True)
    )


# ==================================================
# EXCLUSIVE EXECUTION LOCK
# ==================================================


@contextmanager
def coordinator_lock():

    LOCK_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    require(
        LOCK_PATH.parent.resolve() == LOCK_PATH.parent,
        "Unsafe coordinator lock directory.",
    )

    descriptor = os.open(
        LOCK_PATH,
        os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_NONBLOCK,
        0o600,
    )

    locked = False

    try:

        metadata = os.fstat(descriptor)

        require(
            stat.S_ISREG(metadata.st_mode)
            and metadata.st_uid == os.getuid()
            and metadata.st_nlink == 1
            and stat.S_IMODE(metadata.st_mode) == 0o600,
            "Unsafe coordinator lock file.",
        )

        try:

            fcntl.flock(
                descriptor,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

            locked = True

        except BlockingIOError:

            raise SupabaseUsageCoordinatorError(
                "Another collection cycle is active."
            ) from None

        yield

    finally:

        try:

            if locked:

                fcntl.flock(
                    descriptor,
                    fcntl.LOCK_UN,
                )

        finally:

            os.close(descriptor)


# ==================================================
# COLLECTION PLAN
# ==================================================


def build_collection_plan(
    *,
    start_at,
    end_at,
):

    start, end = uc.validate_usage_window(
        start_at,
        end_at,
    )

    require(
        end <= uc.utc_now(),
        "Future collection windows are not permitted.",
    )

    require(
        len(uc.SUPPORTED_METRICS) == EXPECTED_METRIC_COUNT,
        "Unexpected resource count.",
    )

    meters = {}

    for metric_name, meter_id in uc.SUPPORTED_METRICS.items():

        uc.validate_meter_id(meter_id)

        meters.setdefault(
            meter_id,
            [],
        ).append(metric_name)

    require(
        len(meters) == EXPECTED_METER_COUNT,
        "Unexpected unique meter count.",
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "status": "PLANNED",
        "window_start_at": start.isoformat(),
        "window_end_at": end.isoformat(),
        "metric_count": EXPECTED_METRIC_COUNT,
        "meter_count": EXPECTED_METER_COUNT,
        "meters": {meter_id: tuple(metrics) for meter_id, metrics in meters.items()},
        "maximum_catalog_requests": 1,
        "maximum_usage_requests": EXPECTED_METER_COUNT,
        "maximum_total_requests": (EXPECTED_METER_COUNT + 1),
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# REQUEST PACING
# ==================================================


def wait_for_request_interval(previous_completed_at):

    require(
        type(REQUEST_INTERVAL_SECONDS) is int
        and 2 <= REQUEST_INTERVAL_SECONDS <= 60
        and REQUEST_INTERVAL_SECONDS >= ub.MIN_REQUEST_INTERVAL_SECONDS,
        "Invalid request interval.",
    )

    elapsed = time.monotonic() - previous_completed_at

    require(
        elapsed >= 0,
        "Monotonic clock regression detected.",
    )

    remaining = REQUEST_INTERVAL_SECONDS - elapsed

    if remaining > 0:
        time.sleep(remaining)


# ==================================================
# RESULT FOUNDATION
# ==================================================


def build_collection_result(plan):

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "status": "BLOCKED",
        "window_start_at": plan["window_start_at"],
        "window_end_at": plan["window_end_at"],
        "planned_meter_count": plan["meter_count"],
        "planned_metric_count": plan["metric_count"],
        "catalog_fetch_invoked": False,
        "catalog_cache_status": None,
        "catalog_payload_sha256": None,
        "catalog_fetched_at_utc": None,
        "catalog_additional_cloud_requests": None,
        "usage_fetch_invocation_count": 0,
        "successful_meter_count": 0,
        "failed_meter_count": 0,
        "parsed_meter_evidence": {},
        "resource_observations": {},
        "failure_code": None,
        "catalog_mapping_verified": False,
        "quota_verified": False,
        "billing_period_verified": False,
        "provider_freshness_verified": False,
        "provider_billing_verified": False,
        "evidence_persisted": False,
        "new_operations_allowed": False,
        "execution_authorized": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }


# ==================================================
# COLLECTION EXECUTION
# ==================================================


def collect_supabase_usage(
    *,
    start_at,
    end_at,
    authorized=False,
):

    plan = build_collection_plan(
        start_at=start_at,
        end_at=end_at,
    )

    result = build_collection_result(plan)

    if not coordinator_authorized(
        authorized=authorized,
    ):

        result["failure_code"] = "COORDINATOR_NOT_AUTHORIZED"

        return result

    active_meter = None

    try:

        with coordinator_lock():

            require(
                coordinator_authorized(
                    authorized=authorized,
                ),
                "Collection authorization changed.",
            )

            result["catalog_fetch_invoked"] = True

            catalog_result = cc.get_or_fetch_catalog(
                authorized=True,
            )

            previous_completed_at = time.monotonic()

            require(
                type(catalog_result) is dict,
                "Invalid catalog cache result.",
            )

            require(
                catalog_result.get("provider") == "supabase"
                and catalog_result.get("expired") is False
                and catalog_result.get("execution_authorized") is False,
                "Invalid or expired catalog evidence.",
            )

            cache_status = catalog_result.get("status")

            request_count = catalog_result.get("additional_cloud_requests")

            require(
                type(request_count) is int
                and (
                    (cache_status == "CACHE_HIT" and request_count == 0)
                    or (cache_status == "CATALOG_FETCHED" and request_count == 1)
                ),
                "Unexpected catalog cache status.",
            )

            catalog = catalog_result.get("catalog")

            require(
                type(catalog) is dict
                and len(catalog) > 0
                and len(catalog) == catalog_result.get("catalog_meter_count"),
                "Invalid cached catalog.",
            )

            fetched_at = uc.parse_usage_timestamp(catalog_result.get("fetched_at_utc"))

            now = uc.utc_now()

            require(
                fetched_at <= now and fetched_at.date() == now.date(),
                "Catalog evidence is no longer current.",
            )

            result["catalog_cache_status"] = cache_status

            result["catalog_payload_sha256"] = catalog_result["payload_sha256"]

            result["catalog_fetched_at_utc"] = fetched_at.isoformat()

            result["catalog_additional_cloud_requests"] = request_count

            mapping_report = uc.validate_all_resource_meter_mappings(catalog)

            require(
                mapping_report["metric_count"] == EXPECTED_METRIC_COUNT
                and mapping_report["meter_count"] == EXPECTED_METER_COUNT,
                "Catalog mapping count mismatch.",
            )

            result["catalog_mapping_verified"] = True

            for meter_id, metrics in plan["meters"].items():

                wait_for_request_interval(previous_completed_at)

                require(
                    coordinator_authorized(
                        authorized=authorized,
                    ),
                    "Collection authorization changed.",
                )

                active_meter = meter_id

                result["usage_fetch_invocation_count"] += 1

                parsed_usage = uc.fetch_meter_usage(
                    meter_id=meter_id,
                    catalog=catalog,
                    start_at=plan["window_start_at"],
                    end_at=plan["window_end_at"],
                    authorized=True,
                )

                previous_completed_at = time.monotonic()

                observations = {}

                for metric_name in metrics:

                    observations[metric_name] = uc.extract_resource_usage_quantity(
                        metric_name=metric_name,
                        parsed_usage=parsed_usage,
                        catalog=catalog,
                    )

                result["parsed_meter_evidence"][meter_id] = parsed_usage

                result["resource_observations"].update(observations)

                result["successful_meter_count"] += 1

                active_meter = None

            require(
                result["successful_meter_count"] == EXPECTED_METER_COUNT
                and len(result["resource_observations"]) == EXPECTED_METRIC_COUNT,
                "Incomplete resource collection.",
            )

            result["status"] = "COLLECTED_UNVERIFIED"

    except Exception:

        if active_meter is not None:

            result["failed_meter_count"] += 1

        result["status"] = (
            "PARTIAL" if result["successful_meter_count"] > 0 else "FAILED"
        )

        result["failure_code"] = "COLLECTION_STOPPED"

    return result


# ==================================================
# READINESS INVENTORY
# ==================================================


def coordinator_inventory():

    return {
        "schema_version": SCHEMA_VERSION,
        "provider": "supabase",
        "metric_count": EXPECTED_METRIC_COUNT,
        "unique_meter_count": EXPECTED_METER_COUNT,
        "request_deduplication_implemented": True,
        "exclusive_lock_implemented": True,
        "request_pacing_implemented": True,
        "authorization_checks_implemented": True,
        "collection_plan_implemented": True,
        "collection_execution_implemented": True,
        "catalog_cache_integrated": True,
        "persistent_evidence_integrated": True,
        "persistent_evidence_ready": False,
        "provider_contract_verified": False,
        "quota_verified": False,
        "provider_billing_verified": False,
        "offline_verification_completed": True,
        "live_coordinator_ready": (LIVE_COORDINATOR_READY),
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "execution_authorized": False,
    }


# ==================================================
# PERSISTENT COLLECTION
# ==================================================


def collect_and_record_supabase_usage(
    *,
    start_at,
    end_at,
    authorized=False,
    store=None,
):

    plan = build_collection_plan(
        start_at=start_at,
        end_at=end_at,
    )

    if not coordinator_authorized(
        authorized=authorized,
    ):

        result = build_collection_result(plan)

        result["failure_code"] = "COORDINATOR_NOT_AUTHORIZED"

        return result

    if store is None:
        store = ue.SupabaseUsageEvidenceStore()

    require(
        type(store) is ue.SupabaseUsageEvidenceStore,
        "Invalid Supabase usage evidence store.",
    )

    # Verify that the evidence database exists
    # and is readable before making cloud requests.

    store.snapshot()

    result = collect_supabase_usage(
        start_at=start_at,
        end_at=end_at,
        authorized=authorized,
    )

    if result["status"] == "BLOCKED":
        return result

    try:

        require(
            coordinator_authorized(
                authorized=authorized,
            ),
            "Evidence recording authorization revoked.",
        )

        evidence = store.record(
            result,
            authorized=True,
        )

        require(
            type(evidence) is dict
            and evidence.get("status") in ("RECORDED", "DUPLICATE")
            and evidence.get("evidence_persisted") is True
            and evidence.get("execution_authorized") is False,
            "Unexpected evidence recording result.",
        )

    except Exception:

        return {
            **result,
            "collection_status": result["status"],
            "status": "EVIDENCE_PERSISTENCE_UNCERTAIN",
            "failure_code": "EVIDENCE_RECORDING_FAILED",
            "evidence_persisted": False,
            "manual_review_required": True,
            "new_operations_allowed": False,
            "execution_authorized": False,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
        }

    return {
        **result,
        "evidence_persisted": True,
        "evidence_recording_status": evidence["status"],
        "evidence_id": evidence["evidence_id"],
        "evidence_payload_sha256": (evidence["payload_sha256"]),
        "evidence_recorded_at_utc": (evidence["recorded_at_utc"]),
        "manual_review_required": (result["status"] != "COLLECTED_UNVERIFIED"),
        "new_operations_allowed": False,
        "execution_authorized": False,
    }
