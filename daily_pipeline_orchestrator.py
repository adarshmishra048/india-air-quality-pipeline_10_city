import argparse
import hashlib
import json
import math
import os
import uuid

from datetime import date, datetime, timedelta, timezone
from pathlib import Path

from openaq_request_budget import OpenAQRequestBudget, RequestAuthorizationError

from openaq_request_ledger import (
    OpenAQRequestLedger,
    DEFAULT_LEDGER_PATH,
    RequestLedgerError,
)

from registry_loader import load_registries
from refresh_pilot_sensor_metadata import refresh_registry
from live_pipeline_orchestrator import run_live_pipeline
from pipeline_lock import (
    acquire_pipeline_lock,
    DEFAULT_LOCK_PATH,
)
from pipeline_recovery import (
    ensure_no_unresolved_runs,
    ensure_no_unresolved_extractions,
    EXTRACTION_DIR,
)

from notifications.pipeline_control import require_pipeline_unpaused

# ============================================================
# CONFIGURATION
# ============================================================

LIVE_RUN_DIR = Path("data/metadata/live_pipeline_runs")
DAILY_RUN_DIR = Path("data/metadata/daily_pipeline_runs")

PARAMETER = "pm25"
UNIT = "µg/m³"
DEFAULT_MIN_COVERAGE = 75.0

EXPECTED_CITIES = {
    "delhi",
    "mumbai",
    "kolkata",
    "chennai",
    "bengaluru",
    "hyderabad",
    "lucknow",
    "jaipur",
    "pune",
    "ahmedabad",
}


# ============================================================
# CUSTOM EXCEPTION
# ============================================================


class DailyPipelineError(RuntimeError):
    """Raised when daily pipeline validation fails."""


# ============================================================
# GENERAL UTILITIES
# ============================================================


def require(condition, message):
    if not condition:
        raise DailyPipelineError(message)


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def create_run_id():
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    return f"{timestamp}_{uuid.uuid4().hex[:12]}"


def read_json(path):
    path = Path(path)

    require(path.is_file(), f"Required file not found: {path}")

    with path.open(encoding="utf-8") as file:
        return json.load(file)


def sha256_file(path):
    path = Path(path)

    require(path.is_file(), f"Cannot calculate hash: {path}")

    digest = hashlib.sha256()

    with path.open("rb") as file:
        for chunk in iter(lambda: file.read(65536), b""):
            digest.update(chunk)

    return digest.hexdigest()


def verify_hash(path, expected_hash):
    require(
        isinstance(expected_hash, str) and len(expected_hash) == 64,
        f"Invalid expected hash: {path}",
    )

    require(
        sha256_file(path) == expected_hash, f"File integrity validation failed: {path}"
    )


def same_path(first, second):
    return Path(first).resolve() == Path(second).resolve()


def parse_timestamp(value):
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def write_daily_manifest(path, manifest):
    path = Path(path)

    path.parent.mkdir(parents=True, exist_ok=True)

    temporary_path = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")

    try:
        with temporary_path.open("x", encoding="utf-8") as file:
            json.dump(
                manifest,
                file,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            )

        os.replace(temporary_path, path)

    finally:
        temporary_path.unlink(missing_ok=True)


# ============================================================
# DATE AND COVERAGE VALIDATION
# ============================================================


def resolve_extraction_date(value=None):
    today = datetime.now(timezone.utc).date()

    if value is None:
        return (today - timedelta(days=1)).isoformat()

    try:
        selected = date.fromisoformat(value)

    except (ValueError, TypeError) as error:
        raise DailyPipelineError("Date must use YYYY-MM-DD format.") from error

    require(selected.isoformat() == value, "Date must use YYYY-MM-DD format.")

    require(selected < today, "Extraction date must be a completed UTC day.")

    return selected.isoformat()


def validate_coverage_threshold(value):
    require(not isinstance(value, bool), "Coverage threshold must be numeric.")

    try:
        threshold = float(value)

    except (ValueError, TypeError) as error:
        raise DailyPipelineError("Invalid coverage threshold.") from error

    require(
        math.isfinite(threshold) and 0 < threshold <= 100,
        "Coverage threshold must be greater than 0 " "and at most 100.",
    )

    return threshold


# ============================================================
# SENSOR IDENTITY VALIDATION
# ============================================================


def sensor_identity(record):
    return (
        record["city_id"],
        record["location_id"],
        record["sensor_id"],
        record["parameter"],
        record["unit"],
    )


def validate_sensor_identities(records):
    identities = [sensor_identity(record) for record in records]

    require(len(identities) == 10, "Exactly 10 pilot sensors are required.")

    require(len(set(identities)) == 10, "Duplicate sensor identities detected.")

    require(
        len({item[2] for item in identities}) == 10, "Duplicate sensor IDs detected."
    )

    require(
        {item[0] for item in identities} == EXPECTED_CITIES,
        "Pilot city coverage does not match.",
    )

    require(
        all(item[3] == PARAMETER and item[4] == UNIT for item in identities),
        "Unexpected pollutant parameter or unit.",
    )

    return set(identities)


def get_registry_identities(registry_dir):
    registries = load_registries(Path(registry_dir))

    require(
        registries["registry_type"] == "development_pilot",
        "A development pilot registry is required.",
    )

    sensors = registries["sensors"]

    if isinstance(sensors, dict):
        sensors = list(sensors.values())

    return validate_sensor_identities(sensors)


# ============================================================
# PIPELINE STAGE VALIDATION
# ============================================================


def validate_stages(manifest, expected_stages):
    stages = manifest["stages"]

    for stage in expected_stages:
        require(
            stages.get(stage, {}).get("status") == "success",
            f"Pipeline stage unsuccessful: {stage}",
        )


# ============================================================
# EXISTING SUCCESSFUL RUN VALIDATION
# ============================================================


def validate_successful_run(
    manifest_path,
    extraction_date,
    expected_identities,
    min_coverage,
):
    live = read_json(manifest_path)

    # --------------------------------------------------------
    # Validate live pipeline metadata
    # --------------------------------------------------------

    require(live["status"] == "success", "Live pipeline was not successful.")

    require(live["execution_mode"] == "live_development", "Unexpected execution mode.")

    require(
        live["production_approved"] is False, "Production safety validation failed."
    )

    require(live["date_utc"] == extraction_date, "Extraction date mismatch.")

    require(
        live["parameter"] == PARAMETER and live["unit"] == UNIT,
        "Pollutant parameter or unit mismatch.",
    )

    require(live["planned_sensors"] == 10, "Unexpected planned sensor count.")

    require(
        live["minimum_coverage_percentage"] == min_coverage,
        "Coverage threshold mismatch.",
    )

    validate_stages(live, ("preflight", "extraction", "processing"))

    require(live["error"] is None, "Successful run contains an error.")

    # --------------------------------------------------------
    # Resolve linked artifacts
    # --------------------------------------------------------

    extraction_path = Path(live["extraction_manifest"])

    processing_path = Path(live["processing_run_manifest"])

    silver_path = Path(live["silver_file"])
    gold_path = Path(live["gold_file"])

    extraction = read_json(extraction_path)
    processing = read_json(processing_path)
    silver = read_json(silver_path)
    gold = read_json(gold_path)

    # --------------------------------------------------------
    # Validate artifact hashes
    # --------------------------------------------------------

    verify_hash(extraction_path, live["extraction_manifest_sha256"])

    verify_hash(silver_path, processing["silver_sha256"])

    verify_hash(silver_path, gold["source_silver_sha256"])

    verify_hash(gold_path, live["summary"]["gold_file_sha256"])

    verify_hash(gold_path, processing["summary"]["gold_file_sha256"])

    # --------------------------------------------------------
    # Validate extraction lineage
    # --------------------------------------------------------

    extraction_id = extraction["run_id"]

    require(
        live["extraction_run_id"] == extraction_id
        and processing["source_extraction_run_id"] == extraction_id
        and silver["extraction_run_id"] == extraction_id
        and gold["source_extraction_run_id"] == extraction_id,
        "Extraction lineage mismatch.",
    )

    records = extraction["extractions"]

    actual_identities = validate_sensor_identities(records)

    require(
        actual_identities == expected_identities,
        "Existing run uses different sensor identities.",
    )

    require(
        extraction["total_sensors"] == 10 and extraction["processed_sensors"] == 10,
        "Incomplete sensor extraction.",
    )

    for field in (
        "failed_sensors",
        "interrupted_sensors",
        "unprocessed_sensors",
        "partial_measurements",
    ):
        require(extraction[field] == 0, f"Invalid extraction count: {field}")

    require(
        extraction["successful_sensors"] + extraction["no_data_sensors"] == 10,
        "Extraction status counts do not reconcile.",
    )

    # --------------------------------------------------------
    # Validate UTC extraction window
    # --------------------------------------------------------

    next_date = (date.fromisoformat(extraction_date) + timedelta(days=1)).isoformat()

    expected_from = f"{extraction_date}T00:00:00Z"

    expected_to = f"{next_date}T00:00:00Z"

    for record in records:
        require(
            record["status"] in {"success", "no_data"},
            "Unsuccessful sensor extraction.",
        )

        require(
            parse_timestamp(record["datetime_from"]) == parse_timestamp(expected_from)
            and parse_timestamp(record["datetime_to"]) == parse_timestamp(expected_to),
            "Sensor extraction window mismatch.",
        )

    # --------------------------------------------------------
    # Validate Bronze snapshot integrity
    # --------------------------------------------------------

    snapshot = processing["input_snapshot"]

    verify_hash(extraction_path, snapshot["extraction_manifest_sha256"])

    expected_raw_paths = {
        Path(path).resolve() for record in records for path in record["raw_file_paths"]
    }

    snapshot_paths = set()

    for item in snapshot["bronze_files"]:
        raw_path = Path(item["path"]).resolve()

        require(
            raw_path not in snapshot_paths, f"Duplicate Bronze snapshot: {raw_path}"
        )

        verify_hash(raw_path, item["sha256"])

        snapshot_paths.add(raw_path)

    require(
        expected_raw_paths == snapshot_paths,
        "Bronze snapshot does not match extraction files.",
    )

    # --------------------------------------------------------
    # Validate processing manifest
    # --------------------------------------------------------

    require(
        processing["status"] == "success"
        and processing["execution_mode"] == "offline_replay"
        and processing["production_approved"] is False
        and processing["api_requests_made"] == 0
        and processing["error"] is None,
        "Invalid processing manifest.",
    )

    validate_stages(
        processing,
        (
            "input_snapshot",
            "silver",
            "gold",
            "reconciliation",
        ),
    )

    require(
        processing["minimum_coverage_percentage"] == min_coverage,
        "Processing coverage threshold mismatch.",
    )

    # --------------------------------------------------------
    # Validate linked artifact paths
    # --------------------------------------------------------

    for source in (
        processing["source_extraction_manifest"],
        silver["source_manifest"],
        gold["source_extraction_manifest"],
    ):
        require(
            same_path(source, extraction_path), "Extraction manifest path mismatch."
        )

    require(
        same_path(processing["silver_file"], silver_path)
        and same_path(gold["source_silver_file"], silver_path)
        and same_path(processing["gold_file"], gold_path),
        "Silver or Gold artifact path mismatch.",
    )

    require(gold["source_silver_run_id"] == silver["run_id"], "Silver run ID mismatch.")

    # --------------------------------------------------------
    # Validate Silver and Gold safety
    # --------------------------------------------------------

    for artifact in (silver, gold):
        require(
            artifact["production_approved"] is False
            and artifact["registry_type"] == "development_pilot",
            "Development safety validation failed.",
        )

    require(
        validate_sensor_identities(silver["sensor_summaries"]) == expected_identities,
        "Silver sensor identities mismatch.",
    )

    require(
        validate_sensor_identities(gold["daily_summaries"]) == expected_identities,
        "Gold sensor identities mismatch.",
    )

    require(
        gold["date"] == extraction_date
        and gold["date_timezone"] == "UTC"
        and gold["minimum_coverage_percentage"] == min_coverage,
        "Gold aggregation policy mismatch.",
    )

    # --------------------------------------------------------
    # Validate record reconciliation
    # --------------------------------------------------------

    total = extraction["total_measurements"]

    accepted = silver["quality_counts"]["accepted"]

    require(
        sum(record["measurement_count"] for record in records) == total,
        "Extraction measurement counts do not reconcile.",
    )

    require(
        total
        == silver["total_bronze_records"]
        == silver["total_silver_records"]
        == len(silver["records"])
        == gold["total_silver_records"],
        "Bronze/Silver/Gold counts do not reconcile.",
    )

    require(
        sum(silver["quality_counts"].values()) == total,
        "Silver quality counts do not reconcile.",
    )

    require(
        accepted == gold["total_accepted_measurements"]
        and total - accepted == gold["total_excluded_records"],
        "Accepted/excluded counts do not reconcile.",
    )

    require(
        gold["total_summaries"] == len(gold["daily_summaries"]) == 10,
        "Gold summary count mismatch.",
    )

    # --------------------------------------------------------
    # Validate recorded reconciliation results
    # --------------------------------------------------------

    for summary in (
        live["summary"],
        processing["summary"],
    ):
        for field in (
            "lineage_validation",
            "count_reconciliation",
            "production_safety_validation",
        ):
            require(summary[field] == "passed", f"Recorded validation failed: {field}")

        require(
            summary["gold_date_utc"] == extraction_date
            and summary["bronze_records"] == total
            and summary["silver_records"] == total
            and summary["accepted_silver_records"] == accepted
            and summary["excluded_silver_records"] == total - accepted
            and summary["gold_daily_summaries"] == 10,
            "Pipeline summary mismatch.",
        )

    return live


# ============================================================
# DUPLICATE-RUN DETECTION
# ============================================================


def find_successful_run(
    registry_dir,
    extraction_date=None,
    min_coverage=DEFAULT_MIN_COVERAGE,
    run_dir=LIVE_RUN_DIR,
):
    extraction_date = resolve_extraction_date(extraction_date)

    min_coverage = validate_coverage_threshold(min_coverage)

    expected_identities = get_registry_identities(registry_dir)

    matches = []

    for path in sorted(Path(run_dir).glob("*.json")):
        manifest = read_json(path)

        if manifest.get("date_utc") != extraction_date:
            continue

        if manifest.get("status") != "success":
            continue

        validated = validate_successful_run(
            path,
            extraction_date,
            expected_identities,
            min_coverage,
        )

        matches.append((path, validated))

    require(
        len(matches) <= 1,
        "Multiple successful runs found for the same date. " "Manual review required.",
    )

    return matches[0] if matches else None


# ============================================================
# DAILY PIPELINE ORCHESTRATION
# ============================================================


def _run_daily_pipeline(
    registry_dir,
    extraction_date=None,
    min_coverage=DEFAULT_MIN_COVERAGE,
    *,
    execute=False,
    authorize_openaq=False,
    request_ledger_path=DEFAULT_LEDGER_PATH,
    live_run_dir=LIVE_RUN_DIR,
    daily_run_dir=DAILY_RUN_DIR,
    extraction_dir=EXTRACTION_DIR,
    lock_path=DEFAULT_LOCK_PATH,
):
    # Persistent pipeline pause protection.
    if execute:
        require_pipeline_unpaused()

    registry_dir = Path(registry_dir)

    extraction_date = resolve_extraction_date(extraction_date)

    min_coverage = validate_coverage_threshold(min_coverage)

    expected_identities = get_registry_identities(registry_dir)

    print("=" * 70)
    print("DAILY AIR QUALITY PIPELINE")
    print("=" * 70)

    print(f"Extraction date: {extraction_date}")
    print(f"Source registry: {registry_dir}")
    print(f"Planned sensors: {len(expected_identities)}")
    print(f"Parameter: {PARAMETER}")
    print(f"Unit: {UNIT}")
    print(f"Minimum coverage: {min_coverage}%")

    print(f"Execution mode: {'LIVE' if execute else 'DRY RUN'}")

    # --------------------------------------------------------
    # Previous run recovery protection
    # --------------------------------------------------------

    print("\nPREVIOUS RUN RECOVERY CHECK")
    print("-" * 70)

    recovery_report = ensure_no_unresolved_runs(
        extraction_date=extraction_date,
        live_run_dir=live_run_dir,
        daily_run_dir=daily_run_dir,
    )

    if recovery_report.get("reconciled_count"):
        # Do not use an approved receipt with a different ledger, extraction
        # history or lock than the one used to establish recovery eligibility.
        meta = Path(daily_run_dir).absolute().parent
        for actual, expected in (
            (request_ledger_path, meta / "openaq_request_ledger/usage.sqlite3"),
            (extraction_dir, meta / "extraction_manifests"),
            (lock_path, meta / "pipeline_locks/daily_pipeline.lock"),
        ):
            require(
                Path(actual).absolute() == expected
                and not any(p.is_symlink() for p in (expected, *expected.parents)),
                "Recovery receipt requires canonical execution paths.",
            )
        print(
            f"Explicitly reconciled failed runs: {recovery_report['reconciled_count']}"
        )

    print("Successful previous manifests: " f"{recovery_report['successful_count']}")

    print("Unresolved previous manifests: " f"{recovery_report['unresolved_count']}")

    print("Recovery safety check: PASSED")

    # --------------------------------------------------------
    # Check for existing successful run
    # --------------------------------------------------------

    existing = find_successful_run(
        registry_dir=registry_dir,
        extraction_date=extraction_date,
        min_coverage=min_coverage,
        run_dir=live_run_dir,
    )

    # --------------------------------------------------------
    # Extraction history protection
    # --------------------------------------------------------

    print("\nEXTRACTION HISTORY SAFETY CHECK")
    print("-" * 70)

    validated_extraction_manifest = None

    if existing is not None:
        _, existing_manifest = existing
        validated_extraction_manifest = existing_manifest["extraction_manifest"]

    extraction_history = ensure_no_unresolved_extractions(
        extraction_date=extraction_date,
        extraction_dir=extraction_dir,
        validated_extraction_manifest=validated_extraction_manifest,
        parameter=PARAMETER,
    )

    print(f"Matching extraction manifests: {extraction_history['matching_count']}")
    print(f"Validated extraction manifests: {extraction_history['protected_count']}")
    print(f"Unresolved extraction manifests: {extraction_history['unresolved_count']}")
    print("Extraction history safety check: PASSED")

    if existing is not None:
        existing_path, existing_manifest = existing

        print("\nEXISTING SUCCESSFUL RUN FOUND")
        print("-" * 70)

        print(f"Run ID: {existing_manifest['run_id']}")

        print(f"Manifest: {existing_path}")
        print("Artifact validation: PASSED")
        print("Decision: SKIP")
        print("API requests made: 0")
        print("Data files created: 0")
        print("\nDAILY PIPELINE SKIPPED")

        return {
            "status": "skipped",
            "date_utc": extraction_date,
            "reason": "already_processed",
            "live_run_manifest": str(existing_path),
            "api_requests_made": 0,
            "daily_run_manifest": None,
        }

    # --------------------------------------------------------
    # Dry-run execution
    # --------------------------------------------------------

    if not execute:
        print("\nDRY RUN SUMMARY")
        print("-" * 70)

        print("Existing successful run: NOT FOUND")
        print("Planned stage 1: Refresh sensor metadata")
        print("Planned stage 2: Execute live pipeline")
        print("Planned stage 3: Validate pipeline artifacts")
        print("Planned stage 4: Save daily run manifest")
        print("API requests made: 0")
        print("Data files created: 0")
        print("\nDRY RUN COMPLETED")

        return {
            "status": "dry_run",
            "date_utc": extraction_date,
            "api_requests_made": 0,
            "daily_run_manifest": None,
        }

    # --------------------------------------------------------
    # Initialize daily execution manifest
    # --------------------------------------------------------

    if authorize_openaq is not True:
        raise RequestAuthorizationError("Explicit OpenAQ authorization is required.")

    # Check presence only; no HTTP request and never print the credential.
    # Do this before creating any daily/refresh manifest or reserving requests.
    if not os.getenv("OPENAQ_API_KEY", "").strip():
        raise RuntimeError("OPENAQ_API_KEY environment variable is not set.")

    ledger = OpenAQRequestLedger(request_ledger_path, authorized=True)
    request_budget = OpenAQRequestBudget(authorized=True, request_ledger=ledger)
    budget_before = request_budget.snapshot()
    cumulative_before = request_budget.cumulative_snapshot()
    require(
        cumulative_before["effective_remaining"] >= 2 * len(expected_identities),
        "Insufficient cumulative allowance for minimum planned requests.",
    )

    run_id = create_run_id()

    manifest_path = Path(daily_run_dir) / f"{run_id}.json"

    manifest = {
        "run_id": run_id,
        "started_at": utc_now(),
        "completed_at": None,
        "execution_mode": "daily_development",
        "status": "running",
        "production_approved": False,
        "date_utc": extraction_date,
        "parameter": PARAMETER,
        "unit": UNIT,
        "minimum_coverage_percentage": min_coverage,
        "source_registry": str(registry_dir),
        "refreshed_registry": None,
        "planned_sensors": len(expected_identities),
        "metadata_refresh_run_id": None,
        "metadata_refresh_api_requests": None,
        "extraction_api_requests": None,
        "api_requests_made": None,
        "request_budget_protected": True,
        "persistent_accounting_enabled": True,
        "cumulative_request_budget_usage": {
            "before": cumulative_before,
            "after": None,
            "inspection_error": None,
        },
        "request_budget_reconciled": False,
        "request_budget_usage": {"before": budget_before, "after": budget_before},
        "live_run_manifest": None,
        "live_run_id": None,
        "silver_file": None,
        "gold_file": None,
        "summary": None,
        "stages": {
            stage: {
                "status": "pending",
                "started_at": None,
                "completed_at": None,
            }
            for stage in (
                "metadata_refresh",
                "live_pipeline",
                "artifact_validation",
            )
        },
        "error": None,
    }

    write_daily_manifest(manifest_path, manifest)

    active_stage = None

    # --------------------------------------------------------
    # Stage management
    # --------------------------------------------------------

    def start_stage(stage):
        nonlocal active_stage

        active_stage = stage

        manifest["stages"][stage].update(
            {
                "status": "running",
                "started_at": utc_now(),
            }
        )

        write_daily_manifest(manifest_path, manifest)

    def complete_stage(stage):
        nonlocal active_stage

        manifest["stages"][stage].update(
            {
                "status": "success",
                "completed_at": utc_now(),
            }
        )

        write_daily_manifest(manifest_path, manifest)

        active_stage = None

    try:

        # ====================================================
        # STAGE 1: SENSOR METADATA REFRESH
        # ====================================================

        print("\nSTAGE 1: SENSOR METADATA REFRESH")
        print("-" * 70)

        start_stage("metadata_refresh")

        refreshed_registry = refresh_registry(
            registry_dir,
            execute=True,
            request_budget=request_budget,
        )

        require(
            refreshed_registry is not None, "Metadata refresh returned no registry."
        )

        refreshed_registry = Path(refreshed_registry)

        manifest["refreshed_registry"] = str(refreshed_registry)

        require(
            get_registry_identities(refreshed_registry) == expected_identities,
            "Sensor identities changed during refresh.",
        )

        refreshed = load_registries(refreshed_registry)

        refresh_metadata = refreshed["manifest"]

        manifest["metadata_refresh_run_id"] = refresh_metadata[
            "metadata_refresh_run_id"
        ]

        manifest["metadata_refresh_api_requests"] = refresh_metadata[
            "api_requests_made"
        ]

        after_metadata = request_budget.snapshot()
        metadata_count = manifest["metadata_refresh_api_requests"]
        require(
            refresh_metadata.get("request_budget_protected") is True
            and refresh_metadata.get("request_budget_reconciled") is True
            and type(metadata_count) is int
            and 10 <= metadata_count <= 20
            and after_metadata["metadata_reserved"] == metadata_count
            and after_metadata["measurement_reserved"] == 0
            and after_metadata["total_reserved"] == metadata_count,
            "Metadata budget reconciliation failed.",
        )
        complete_stage("metadata_refresh")

        # ====================================================
        # STAGE 2: LIVE PIPELINE EXECUTION
        # ====================================================

        print("\nSTAGE 2: LIVE PIPELINE EXECUTION")
        print("-" * 70)

        start_stage("live_pipeline")

        live_path = run_live_pipeline(
            registry_dir=refreshed_registry,
            extraction_date=extraction_date,
            min_coverage=min_coverage,
            execute=True,
            run_dir=live_run_dir,
            request_budget=request_budget,
        )

        require(live_path is not None, "Live pipeline returned no manifest.")

        live_path = Path(live_path)

        manifest["live_run_manifest"] = str(live_path)

        live = read_json(live_path)

        manifest["live_run_id"] = live["run_id"]

        manifest["extraction_api_requests"] = live["api_requests_made"]

        manifest["api_requests_made"] = (
            manifest["metadata_refresh_api_requests"]
            + manifest["extraction_api_requests"]
        )

        after_live = request_budget.snapshot()
        measurement_count = manifest["extraction_api_requests"]
        require(
            live.get("request_budget_protected") is True
            and live.get("request_budget_reconciled") is True
            and type(measurement_count) is int
            and 10 <= measurement_count <= 30
            and after_live["metadata_reserved"] == metadata_count
            and after_live["measurement_reserved"] == measurement_count
            and after_live["total_reserved"] == metadata_count + measurement_count,
            "Live pipeline budget reconciliation failed.",
        )
        complete_stage("live_pipeline")

        # ====================================================
        # STAGE 3: ARTIFACT VALIDATION
        # ====================================================

        print("\nSTAGE 3: ARTIFACT VALIDATION")
        print("-" * 70)

        start_stage("artifact_validation")

        validated = validate_successful_run(
            manifest_path=live_path,
            extraction_date=extraction_date,
            expected_identities=expected_identities,
            min_coverage=min_coverage,
        )

        manifest["silver_file"] = validated["silver_file"]

        manifest["gold_file"] = validated["gold_file"]

        manifest["summary"] = validated["summary"]

        require(
            request_budget.snapshot() == after_live,
            "Budget changed during offline artifact validation.",
        )
        complete_stage("artifact_validation")
        # Inspect persistent accounting before declaring success.
        request_budget.cumulative_snapshot()
        manifest["request_budget_reconciled"] = True
        manifest["status"] = "success"

    # --------------------------------------------------------
    # Failure and interruption handling
    # --------------------------------------------------------

    except BaseException as error:
        status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"

        manifest["status"] = status

        manifest["error"] = {
            "type": type(error).__name__,
            "message": str(error),
        }

        if active_stage is not None:
            manifest["stages"][active_stage].update(
                {
                    "status": status,
                    "completed_at": utc_now(),
                }
            )

        raise

    # --------------------------------------------------------
    # Finalize daily manifest
    # --------------------------------------------------------

    finally:
        request_budget.revoke()
        budget_after = request_budget.snapshot()
        manifest["metadata_refresh_api_requests"] = budget_after["metadata_reserved"]
        manifest["extraction_api_requests"] = budget_after["measurement_reserved"]
        manifest["api_requests_made"] = budget_after["total_reserved"]
        manifest["request_budget_usage"] = {
            "before": budget_before,
            "after": budget_after,
            "metadata_requests_consumed": budget_after["metadata_reserved"],
            "measurement_requests_consumed": budget_after["measurement_reserved"],
            "total_requests_consumed": budget_after["total_reserved"],
        }
        # Global period totals are observational, not per-run deltas:
        # other cooperating processes and UTC rollover may change them.
        try:
            manifest["cumulative_request_budget_usage"][
                "after"
            ] = request_budget.cumulative_snapshot()
        except RequestLedgerError as error:
            manifest["cumulative_request_budget_usage"]["inspection_error"] = str(error)
            if manifest["status"] == "success":
                manifest["status"] = "failed"
                manifest["error"] = {
                    "type": type(error).__name__,
                    "message": str(error),
                }
        manifest["completed_at"] = utc_now()

        write_daily_manifest(manifest_path, manifest)

        print(f"\nDaily run manifest: {manifest_path}")

    if manifest["status"] == "failed":
        raise DailyPipelineError("Final persistent ledger inspection failed.")

    # --------------------------------------------------------
    # Daily pipeline summary
    # --------------------------------------------------------

    print("\n" + "=" * 70)
    print("DAILY PIPELINE SUMMARY")
    print("=" * 70)

    print(f"Status: {manifest['status']}")
    print(f"Extraction date: {extraction_date}")

    print(
        "Metadata refresh API requests: " f"{manifest['metadata_refresh_api_requests']}"
    )

    print("Extraction API requests: " f"{manifest['extraction_api_requests']}")

    print("Total API requests: " f"{manifest['api_requests_made']}")

    print(f"Gold file: {manifest['gold_file']}")
    print("Production approved: False")
    print("\nDAILY PIPELINE COMPLETED")

    return {
        **manifest,
        "daily_run_manifest": str(manifest_path),
    }


# ============================================================
# LOCK-PROTECTED DAILY PIPELINE
# ============================================================


def run_daily_pipeline(
    registry_dir,
    extraction_date=None,
    min_coverage=DEFAULT_MIN_COVERAGE,
    *,
    execute=False,
    authorize_openaq=False,
    request_ledger_path=DEFAULT_LEDGER_PATH,
    live_run_dir=LIVE_RUN_DIR,
    daily_run_dir=DAILY_RUN_DIR,
    extraction_dir=EXTRACTION_DIR,
    lock_path=DEFAULT_LOCK_PATH,
):
    """
    Run the daily pipeline with exclusive locking and recovery protection.

    Dry runs remain read-only and do not acquire a lock.

    Live executions acquire the lock before checking for
    existing successful runs and retain it until completion.
    """

    extraction_date = resolve_extraction_date(extraction_date)

    min_coverage = validate_coverage_threshold(min_coverage)

    # --------------------------------------------------------
    # Dry-run mode: no lock or filesystem changes
    # --------------------------------------------------------

    if not execute:
        return _run_daily_pipeline(
            registry_dir=registry_dir,
            extraction_date=extraction_date,
            min_coverage=min_coverage,
            execute=False,
            request_ledger_path=request_ledger_path,
            lock_path=lock_path,
            live_run_dir=live_run_dir,
            daily_run_dir=daily_run_dir,
            extraction_dir=extraction_dir,
        )

    # --------------------------------------------------------
    # Live mode: acquire exclusive execution lock
    # --------------------------------------------------------

    print("=" * 70)
    print("DAILY PIPELINE EXECUTION LOCK")
    print("=" * 70)

    print(f"Lock path: {Path(lock_path).resolve()}")
    if authorize_openaq is not True:
        raise RequestAuthorizationError("Explicit OpenAQ authorization is required.")

    print("Acquiring exclusive pipeline lock...")

    with acquire_pipeline_lock(
        lock_path=lock_path,
        extraction_date=extraction_date,
    ) as lock_metadata:

        print("Pipeline lock acquired: PASSED")
        print(f"Process ID: {lock_metadata['pid']}")
        print(f"Hostname: {lock_metadata['hostname']}")
        print(f"Acquired at: {lock_metadata['acquired_at']}")

        try:
            return _run_daily_pipeline(
                registry_dir=registry_dir,
                extraction_date=extraction_date,
                min_coverage=min_coverage,
                execute=True,
                authorize_openaq=authorize_openaq,
                request_ledger_path=request_ledger_path,
                lock_path=lock_path,
                live_run_dir=live_run_dir,
                daily_run_dir=daily_run_dir,
                extraction_dir=extraction_dir,
            )

        finally:
            print("\nReleasing pipeline execution lock...")


# ============================================================
# COMMAND-LINE INTERFACE
# ============================================================


def main():
    parser = argparse.ArgumentParser(
        description=(
            "Daily development air quality pipeline " "with duplicate-run prevention."
        )
    )

    parser.add_argument(
        "--registry-dir",
        required=True,
        type=Path,
        help="Source development pilot registry.",
    )

    parser.add_argument(
        "--date",
        default=None,
        help=(
            "Extraction date in YYYY-MM-DD format. " "Defaults to the previous UTC day."
        ),
    )

    parser.add_argument(
        "--min-coverage",
        type=float,
        default=DEFAULT_MIN_COVERAGE,
        help="Minimum development coverage percentage.",
    )

    mode = parser.add_mutually_exclusive_group()

    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Validate without API requests or data writes.",
    )

    mode.add_argument(
        "--execute",
        action="store_true",
        help="Execute the daily development pipeline.",
    )

    parser.add_argument(
        "--authorize-openaq",
        action="store_true",
        help="Explicitly authorize the bounded OpenAQ request budget.",
    )

    args = parser.parse_args()

    try:
        run_daily_pipeline(
            registry_dir=args.registry_dir,
            extraction_date=args.date,
            min_coverage=args.min_coverage,
            execute=args.execute,
            authorize_openaq=args.authorize_openaq,
        )

        return 0

    except KeyboardInterrupt:
        print("\nDAILY PIPELINE INTERRUPTED")

        return 130

    except Exception as error:
        print(f"\nDAILY PIPELINE FAILED: {error}")

        return 1


# ============================================================
# ENTRY POINT
# ============================================================

if __name__ == "__main__":
    raise SystemExit(main())
