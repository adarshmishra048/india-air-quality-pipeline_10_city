"""Normalize validated local evidence for daily Telegram reports."""

from __future__ import annotations

import hashlib
import json

from datetime import datetime, timezone

from notifications import daily_report as report

MAX_ARTIFACT_BYTES = 20_000_000


class DailyReportEvidenceError(ValueError):
    """Raised when report evidence cannot be safely reconciled."""


# ==================================================
# COMMON VALIDATION
# ==================================================


def require(condition, message):

    if not condition:
        raise DailyReportEvidenceError(message)


def require_dict(value, label):

    require(
        type(value) is dict,
        f"Invalid {label}.",
    )

    return value


def require_count(value, label):

    require(
        type(value) is int and 0 <= value <= 2**63 - 1,
        f"Invalid {label}.",
    )

    return value


def require_sha256(value):

    require(
        type(value) is str
        and len(value) == 64
        and all(c in "0123456789abcdef" for c in value),
        "Invalid evidence checksum.",
    )

    return value


def sha256_bytes(payload):

    require(
        type(payload) is bytes,
        "Invalid artifact bytes.",
    )

    require(
        0 < len(payload) <= MAX_ARTIFACT_BYTES,
        "Invalid artifact size.",
    )

    return hashlib.sha256(payload).hexdigest()


def reject_duplicate_keys(pairs):

    result = {}

    for key, value in pairs:

        require(
            key not in result,
            "Duplicate JSON field.",
        )

        result[key] = value

    return result


def reject_constant(value):

    raise DailyReportEvidenceError("Nonfinite JSON constant.")


def parse_artifact(payload):

    sha256_bytes(payload)

    try:

        result = json.loads(
            payload.decode("utf-8"),
            object_pairs_hook=reject_duplicate_keys,
            parse_constant=reject_constant,
        )

    except (
        UnicodeError,
        ValueError,
        RecursionError,
    ):

        raise DailyReportEvidenceError("Invalid JSON artifact.") from None

    return require_dict(
        result,
        "JSON artifact",
    )


# ==================================================
# RESOURCE EVIDENCE
# ==================================================


def make_usage(
    used,
    limit,
    unit,
    observed_at_utc,
):

    used = require_count(
        used,
        "reserved usage",
    )

    limit = require_count(
        limit,
        "budget limit",
    )

    require(
        limit > 0,
        "Budget limit must be positive.",
    )

    require(
        used <= limit,
        "Reserved usage exceeds configured limit.",
    )

    evidence = {
        "status": "AVAILABLE",
        "used": used,
        "limit": limit,
        "unit": unit,
        "observed_at_utc": observed_at_utc,
    }

    report.format_usage(
        "Budget",
        evidence,
    )

    return evidence


# ==================================================
# OPENAQ BUDGET ACCOUNTING
# ==================================================


def normalize_openaq_budget(
    snapshot,
    observed_at_utc,
):

    require_dict(
        snapshot,
        "OpenAQ snapshot",
    )

    observed = report.validate_timestamp(observed_at_utc)

    utc_day = observed.date().isoformat()

    utc_month = observed.strftime("%Y-%m")

    require(
        snapshot.get("utc_day") == utc_day,
        "OpenAQ daily period mismatch.",
    )

    require(
        snapshot.get("utc_month") == utc_month,
        "OpenAQ monthly period mismatch.",
    )

    daily = make_usage(
        snapshot.get("daily_reserved"),
        snapshot.get("daily_limit"),
        "requests",
        observed_at_utc,
    )

    monthly = make_usage(
        snapshot.get("monthly_reserved"),
        snapshot.get("monthly_limit"),
        "requests",
        observed_at_utc,
    )

    require(
        daily["used"] <= monthly["used"],
        "OpenAQ cumulative usage mismatch.",
    )

    daily_remaining = daily["limit"] - daily["used"]

    monthly_remaining = monthly["limit"] - monthly["used"]

    require(
        require_count(
            snapshot.get("daily_remaining"),
            "daily remaining",
        )
        == daily_remaining,
        "OpenAQ daily remaining mismatch.",
    )

    require(
        require_count(
            snapshot.get("monthly_remaining"),
            "monthly remaining",
        )
        == monthly_remaining,
        "OpenAQ monthly remaining mismatch.",
    )

    require(
        require_count(
            snapshot.get("effective_remaining"),
            "effective remaining",
        )
        == min(
            daily_remaining,
            monthly_remaining,
        ),
        "OpenAQ effective remaining mismatch.",
    )

    return daily, monthly


# ==================================================
# VECTOR-BASED LEDGER ACCOUNTING
# ==================================================


def normalize_vector(
    values,
    expected_size,
    label,
):

    require(
        type(values) in (list, tuple) and len(values) == expected_size,
        f"Invalid {label} vector.",
    )

    return tuple(require_count(value, label) for value in values)


def normalize_vector_budget(
    snapshot,
    observed_at_utc,
    expected_size,
):

    require_dict(
        snapshot,
        "budget snapshot",
    )

    observed = report.validate_timestamp(observed_at_utc)

    usage = require_dict(
        snapshot.get("usage"),
        "ledger usage",
    )

    daily_limits = normalize_vector(
        snapshot.get("daily_limits"),
        expected_size,
        "daily limits",
    )

    monthly_limits = normalize_vector(
        snapshot.get("monthly_limits"),
        expected_size,
        "monthly limits",
    )

    utc_day = observed.date().isoformat()

    utc_month = observed.strftime("%Y-%m")

    daily_usage = normalize_vector(
        usage.get(
            utc_day,
            [0] * expected_size,
        ),
        expected_size,
        "daily usage",
    )

    monthly_usage = normalize_vector(
        usage.get(
            utc_month,
            [0] * expected_size,
        ),
        expected_size,
        "monthly usage",
    )

    for index in range(expected_size):

        require(
            0 < daily_limits[index] <= monthly_limits[index],
            "Invalid cumulative budget limits.",
        )

        require(
            daily_usage[index] <= daily_limits[index],
            "Daily budget exceeded.",
        )

        require(
            monthly_usage[index] <= monthly_limits[index],
            "Monthly budget exceeded.",
        )

        require(
            daily_usage[index] <= monthly_usage[index],
            "Cumulative usage mismatch.",
        )

    return (
        daily_usage,
        monthly_usage,
        daily_limits,
        monthly_limits,
    )


# ==================================================
# SUPABASE BUDGET ACCOUNTING
# ==================================================


SUPABASE_COUNTERS = (
    ("supabase_uploads", "requests"),
    ("supabase_downloads", "requests"),
    ("supabase_requests", "requests"),
    ("supabase_upload_bytes", "bytes"),
    ("supabase_download_allowance", "bytes"),
)


def normalize_supabase_budget(
    snapshot,
    observed_at_utc,
):

    (
        daily_usage,
        monthly_usage,
        daily_limits,
        monthly_limits,
    ) = normalize_vector_budget(
        snapshot,
        observed_at_utc,
        5,
    )

    for vector in (
        daily_usage,
        monthly_usage,
    ):

        require(
            vector[0] + vector[1] == vector[2],
            "Supabase request count mismatch.",
        )

    daily = {}

    monthly = {}

    for index, (key, unit) in enumerate(SUPABASE_COUNTERS):

        daily[key] = make_usage(
            daily_usage[index],
            daily_limits[index],
            unit,
            observed_at_utc,
        )

        monthly[key] = make_usage(
            monthly_usage[index],
            monthly_limits[index],
            unit,
            observed_at_utc,
        )

    return daily, monthly


# ==================================================
# DATABRICKS BUDGET ACCOUNTING
# ==================================================


DATABRICKS_COUNTERS = {
    "databricks_submissions": "runs",
    "databricks_monitoring": "requests",
    "databricks_cancellations": "requests",
}


def normalize_databricks_budget(
    snapshot,
    observed_at_utc,
    *,
    category_indices,
):

    require_dict(
        category_indices,
        "Databricks category mapping",
    )

    require(
        set(category_indices) == set(DATABRICKS_COUNTERS),
        "Incomplete Databricks category mapping.",
    )

    require(
        all(type(index) is int for index in category_indices.values())
        and set(category_indices.values()) == {0, 1, 2},
        "Invalid Databricks category indices.",
    )

    (
        daily_usage,
        monthly_usage,
        daily_limits,
        monthly_limits,
    ) = normalize_vector_budget(
        snapshot,
        observed_at_utc,
        3,
    )

    daily = {}

    monthly = {}

    for key, unit in DATABRICKS_COUNTERS.items():

        index = category_indices[key]

        daily[key] = make_usage(
            daily_usage[index],
            daily_limits[index],
            unit,
            observed_at_utc,
        )

        monthly[key] = make_usage(
            monthly_usage[index],
            monthly_limits[index],
            unit,
            observed_at_utc,
        )

    return daily, monthly


# ==================================================
# LOCAL SILVER AND GOLD EVIDENCE
# ==================================================


def normalize_processing_evidence(
    *,
    measurement_date,
    daily_manifest,
    live_manifest,
    extraction_manifest,
    silver_payload,
    gold_payload,
):

    report.validate_date(measurement_date)

    require_dict(
        daily_manifest,
        "daily manifest",
    )

    require_dict(
        live_manifest,
        "live manifest",
    )

    require_dict(
        extraction_manifest,
        "extraction manifest",
    )

    silver = parse_artifact(silver_payload)

    gold = parse_artifact(gold_payload)

    require(
        daily_manifest.get("date_utc") == measurement_date,
        "Daily manifest date mismatch.",
    )

    require(
        live_manifest.get("date_utc") == measurement_date,
        "Live manifest date mismatch.",
    )

    require(
        gold.get("date") == measurement_date,
        "Gold measurement date mismatch.",
    )

    require(
        daily_manifest.get("parameter") == "pm25"
        and live_manifest.get("parameter") == "pm25",
        "Unexpected measurement parameter.",
    )

    live_run_id = live_manifest.get("run_id")

    extraction_run_id = extraction_manifest.get("run_id")

    require(
        type(live_run_id) is str
        and bool(live_run_id)
        and type(extraction_run_id) is str
        and bool(extraction_run_id),
        "Missing execution identifiers.",
    )

    require(
        daily_manifest.get("live_run_id") == live_run_id,
        "Daily and live run mismatch.",
    )

    require(
        live_manifest.get("extraction_run_id") == extraction_run_id,
        "Live and extraction run mismatch.",
    )

    require(
        silver.get("extraction_run_id") == extraction_run_id,
        "Silver extraction lineage mismatch.",
    )

    require(
        gold.get("source_extraction_run_id") == extraction_run_id,
        "Gold extraction lineage mismatch.",
    )

    silver_run_id = silver.get("run_id")

    require(
        type(silver_run_id) is str
        and bool(silver_run_id)
        and gold.get("source_silver_run_id") == silver_run_id,
        "Silver and Gold run mismatch.",
    )

    require(
        require_sha256(gold.get("source_silver_sha256"))
        == sha256_bytes(silver_payload),
        "Silver artifact checksum mismatch.",
    )

    daily_summary = require_dict(
        daily_manifest.get("summary"),
        "daily processing summary",
    )

    live_summary = require_dict(
        live_manifest.get("summary"),
        "live processing summary",
    )

    gold_checksum = sha256_bytes(gold_payload)

    for summary in (
        daily_summary,
        live_summary,
    ):

        require(
            require_sha256(summary.get("gold_file_sha256")) == gold_checksum,
            "Gold artifact checksum mismatch.",
        )

    measurements = require_count(
        extraction_manifest.get("total_measurements"),
        "extracted measurements",
    )

    silver_count = require_count(
        silver.get("total_silver_records"),
        "Silver records",
    )

    bronze_count = require_count(
        silver.get("total_bronze_records"),
        "Bronze records",
    )

    require(
        measurements == bronze_count,
        "Extraction and Bronze count mismatch.",
    )

    require(
        silver_count == bronze_count,
        "Bronze and Silver count mismatch.",
    )

    quality_counts = require_dict(
        silver.get("quality_counts"),
        "Silver quality counts",
    )

    accepted = require_count(
        quality_counts.get("accepted"),
        "accepted measurements",
    )

    duplicates = require_count(
        quality_counts.get("duplicate"),
        "duplicate measurements",
    )

    invalid = require_count(
        quality_counts.get("invalid"),
        "invalid measurements",
    )

    quarantined = require_count(
        quality_counts.get("quarantined"),
        "quarantined measurements",
    )

    needs_review = require_count(
        quality_counts.get("needs_review"),
        "measurements needing review",
    )

    require(
        accepted + duplicates + invalid + quarantined + needs_review == silver_count,
        "Silver quality count mismatch.",
    )

    require(
        require_count(
            gold.get("total_silver_records"),
            "Gold source record count",
        )
        == silver_count,
        "Gold source count mismatch.",
    )

    require(
        require_count(
            gold.get("total_accepted_measurements"),
            "Gold accepted measurements",
        )
        == accepted,
        "Gold accepted count mismatch.",
    )

    summaries = gold.get("daily_summaries")

    require(
        type(summaries) is list and len(summaries) <= len(report.CITIES),
        "Invalid Gold daily summaries.",
    )

    require(
        require_count(
            gold.get("total_summaries"),
            "Gold summary count",
        )
        == len(summaries),
        "Gold summary count mismatch.",
    )

    cities = {}

    sufficient_count = 0

    summary_measurements = 0

    for item in summaries:

        require_dict(
            item,
            "Gold sensor summary",
        )

        city = item.get("city_name")

        require(
            type(city) is str and city in report.CITIES and city not in cities,
            "Invalid or duplicate city summary.",
        )

        require(
            item.get("date") == measurement_date,
            "Sensor summary date mismatch.",
        )

        require(
            item.get("parameter") == "pm25" and item.get("unit") == "µg/m³",
            "Unexpected sensor parameter or unit.",
        )

        status = item.get("quality_status")

        require(
            status
            in (
                "sufficient_coverage",
                "insufficient_coverage",
            ),
            "Invalid Gold coverage status.",
        )

        count = require_count(
            item.get("measurement_count"),
            "sensor measurement count",
        )

        summary_measurements += count

        sufficient = status == "sufficient_coverage"

        sufficient_count += int(sufficient)

        if count == 0:

            continue

        cities[city] = {
            "average": item.get("average_value"),
            "coverage": item.get("coverage_percentage"),
            "measurement_count": count,
            "coverage_sufficient": sufficient,
        }

    require(
        summary_measurements == accepted,
        "Sensor summary measurement count mismatch.",
    )

    report.build_city_section(cities)

    return {
        "quality": {
            "cities_covered": len(cities),
            "measurements": measurements,
            "accepted_measurements": accepted,
            "duplicates": duplicates,
            "invalid_measurements": invalid,
            "quarantined": quarantined,
            "sufficient_coverage": sufficient_count,
            "verified_objects": None,
        },
        "cities": cities,
    }


# ==================================================
# FINAL EXECUTION REPORT
# ==================================================


def normalize_execution_report(
    execution_report,
    measurement_date,
):

    require_dict(
        execution_report,
        "execution report",
    )

    require(
        execution_report.get("date_utc") == measurement_date,
        "Execution report date mismatch.",
    )

    require(
        execution_report.get("date_scope") == f"pm25:{measurement_date}",
        "Execution report scope mismatch.",
    )

    require(
        execution_report.get("parameter") == "pm25",
        "Execution report parameter mismatch.",
    )

    status = execution_report.get("status")

    report.format_status(status)

    raw_stages = require_dict(
        execution_report.get("stages"),
        "execution report stages",
    )

    stages = {}

    for key, _ in report.PIPELINE_STAGES:

        # Notebook execution is not inferred from
        # local processing or job-level completion.

        if key in (
            "bronze_processing",
            "silver_processing",
            "gold_processing",
        ):

            stages[key] = "UNKNOWN"

            continue

        stage = raw_stages.get(key)

        if stage is None:

            stages[key] = "UNKNOWN"

            continue

        require_dict(
            stage,
            "execution stage evidence",
        )

        stage_status = stage.get(
            "status",
            "UNKNOWN",
        )

        report.format_status(stage_status)

        stages[key] = stage_status

    failure_stage = execution_report.get("failure_stage")

    if status in ("FAILED", "UNCERTAIN") and failure_stage in stages:

        stages[failure_stage] = status

    return {
        "status": status,
        "stages": stages,
    }


# ==================================================
# COMPLETE NORMALIZED EVIDENCE
# ==================================================


def build_report_evidence(
    *,
    measurement_date,
    processing_evidence=None,
    execution_report=None,
    openaq_snapshot=None,
    supabase_snapshot=None,
    databricks_snapshot=None,
    databricks_category_indices=None,
    observed_at_utc=None,
):

    report.validate_date(measurement_date)

    generated = datetime.now(timezone.utc).isoformat()

    evidence = {
        "measurement_date": measurement_date,
        "generated_at_utc": generated,
        "pipeline": {},
        "quality": {},
        "cities": {},
        "daily_budgets": {},
        "monthly_budgets": {},
        "supabase_resources": {},
        "other_resources": {},
        "safety": {},
    }

    if processing_evidence is not None:

        require_dict(
            processing_evidence,
            "processing evidence",
        )

        evidence["quality"] = require_dict(
            processing_evidence.get("quality"),
            "quality evidence",
        ).copy()

        evidence["cities"] = require_dict(
            processing_evidence.get("cities"),
            "city evidence",
        ).copy()

    if execution_report is not None:

        evidence["pipeline"] = normalize_execution_report(
            execution_report,
            measurement_date,
        )

    if any(
        snapshot is not None
        for snapshot in (
            openaq_snapshot,
            supabase_snapshot,
            databricks_snapshot,
        )
    ):

        report.validate_timestamp(observed_at_utc)

    if openaq_snapshot is not None:

        daily, monthly = normalize_openaq_budget(
            openaq_snapshot,
            observed_at_utc,
        )

        evidence["daily_budgets"]["openaq_requests"] = daily

        evidence["monthly_budgets"]["openaq_requests"] = monthly

    if supabase_snapshot is not None:

        daily, monthly = normalize_supabase_budget(
            supabase_snapshot,
            observed_at_utc,
        )

        evidence["daily_budgets"].update(daily)

        evidence["monthly_budgets"].update(monthly)

    if databricks_snapshot is not None:

        daily, monthly = normalize_databricks_budget(
            databricks_snapshot,
            observed_at_utc,
            category_indices=(databricks_category_indices),
        )

        evidence["daily_budgets"].update(daily)

        evidence["monthly_budgets"].update(monthly)

    # Validate compatibility with the formatter.
    # No message is sent.

    report.build_daily_report(evidence)

    return evidence


# ==================================================
# SUPABASE INGESTION EVIDENCE
# ==================================================


def normalize_supabase_ingestion_evidence(
    *,
    measurement_date,
    ingestion_report,
    live_manifest,
    extraction_manifest,
    execution_report,
    ingestion_payload,
):

    report.validate_date(measurement_date)

    require_dict(
        ingestion_report,
        "Supabase ingestion report",
    )

    require_dict(
        live_manifest,
        "live manifest",
    )

    require_dict(
        extraction_manifest,
        "extraction manifest",
    )

    require_dict(
        execution_report,
        "execution report",
    )

    require(
        parse_artifact(ingestion_payload) == ingestion_report,
        "Supabase report payload mismatch.",
    )

    scope = f"pm25:{measurement_date}"

    require(
        type(ingestion_report.get("schema_version")) is int
        and ingestion_report["schema_version"] == 1,
        "Unsupported ingestion report schema.",
    )

    require(
        ingestion_report.get("status") == "success",
        "Supabase ingestion not successful.",
    )

    require(
        ingestion_report.get("execution_mode") == "controlled_daily_cloud_ingestion",
        "Unexpected ingestion execution mode.",
    )

    require(
        ingestion_report.get("date_scope") == scope
        and execution_report.get("date_scope") == scope
        and live_manifest.get("date_utc") == measurement_date,
        "Ingestion date scope mismatch.",
    )

    require(
        ingestion_report.get("databricks_ingestion_eligible") is True,
        "Ingestion not eligible for Databricks.",
    )

    require(
        ingestion_report.get("automatic_retry_enabled") is False,
        "Unexpected automatic retry policy.",
    )

    require(
        ingestion_report.get("production_enabled") is False,
        "Unexpected production mode.",
    )

    require(
        ingestion_report.get("failure_code") is None,
        "Ingestion failure evidence present.",
    )

    live_run_id = live_manifest.get("run_id")

    extraction_run_id = extraction_manifest.get("run_id")

    require(
        type(live_run_id) is str
        and bool(live_run_id)
        and type(extraction_run_id) is str
        and bool(extraction_run_id),
        "Missing ingestion lineage identifiers.",
    )

    require(
        ingestion_report.get("live_run_id") == live_run_id,
        "Ingestion live run mismatch.",
    )

    require(
        ingestion_report.get("extraction_run_id") == extraction_run_id
        and live_manifest.get("extraction_run_id") == extraction_run_id,
        "Ingestion extraction run mismatch.",
    )

    checksums = require_dict(
        execution_report.get("checksums"),
        "execution checksums",
    )

    plan_sha256 = require_sha256(ingestion_report.get("plan_sha256"))

    require(
        require_sha256(checksums.get("plan_sha256")) == plan_sha256,
        "Ingestion plan checksum mismatch.",
    )

    require(
        require_sha256(checksums.get("report_sha256"))
        == sha256_bytes(ingestion_payload),
        "Ingestion report checksum mismatch.",
    )

    ledger = require_dict(
        ingestion_report.get("ledger"),
        "ingestion ledger",
    )

    require(
        ledger.get("automatic_resume_enabled") is False,
        "Unexpected automatic resume policy.",
    )

    batches = require_dict(
        ledger.get("batches"),
        "ingestion batches",
    )

    batch = require_dict(
        batches.get(scope),
        "ingestion batch",
    )

    require(
        batch.get("status") == "COMPLETED",
        "Ingestion batch not completed.",
    )

    require(
        batch.get("plan_sha256") == plan_sha256,
        "Batch plan checksum mismatch.",
    )

    object_states = require_dict(
        batch.get("object_states"),
        "ingestion object states",
    )

    extractions = extraction_manifest.get("extractions")

    require(
        type(extractions) is list and len(extractions) == len(report.CITIES),
        "Unexpected extraction count.",
    )

    expected_objects = set()

    expected_cities = set()

    total_measurements = 0

    for item in extractions:

        require_dict(
            item,
            "sensor extraction evidence",
        )

        city = item.get("city_name")

        require(
            type(city) is str and city in report.CITIES and city not in expected_cities,
            "Invalid or duplicate extraction city.",
        )

        expected_cities.add(city)

        require(
            item.get("status") == "success",
            "Sensor extraction not successful.",
        )

        require(
            item.get("parameter") == "pm25",
            "Unexpected extraction parameter.",
        )

        sensor_id = require_count(
            item.get("sensor_id"),
            "sensor identifier",
        )

        require(
            sensor_id > 0,
            "Invalid sensor identifier.",
        )

        pages = require_count(
            item.get("pages_validated"),
            "validated page count",
        )

        require(
            1 <= pages <= 100,
            "Unexpected extraction page count.",
        )

        require(
            require_count(
                item.get("pages_retrieved"),
                "retrieved page count",
            )
            == pages,
            "Extraction page count mismatch.",
        )

        total_measurements += require_count(
            item.get("measurement_count"),
            "sensor measurement count",
        )

        for page in range(1, pages + 1):

            object_key = (
                "raw/openaq/measurements/"
                "parameter=pm25/"
                f"date={measurement_date}/"
                f"city={city.lower()}/"
                f"sensor_id={sensor_id}/"
                f"run_id={extraction_run_id}/"
                f"page_{page:04d}.json.gz"
            )

            require(
                object_key not in expected_objects,
                "Duplicate expected object.",
            )

            expected_objects.add(object_key)

    require(
        expected_cities == set(report.CITIES),
        "Incomplete extraction city coverage.",
    )

    require(
        set(object_states) == expected_objects,
        "Ingestion object set mismatch.",
    )

    require(
        all(state == "VERIFIED" for state in object_states.values()),
        "Unverified ingestion object present.",
    )

    require(
        require_count(
            extraction_manifest.get("total_measurements"),
            "extraction measurement count",
        )
        == total_measurements,
        "Extraction measurement count mismatch.",
    )

    data_summary = require_dict(
        execution_report.get("data_summary"),
        "execution data summary",
    )

    require(
        require_count(
            data_summary.get("verified_object_count"),
            "verified object count",
        )
        == len(expected_objects),
        "Execution object count mismatch.",
    )

    require(
        require_count(
            data_summary.get("total_measurements"),
            "execution measurement count",
        )
        == total_measurements,
        "Execution measurement count mismatch.",
    )

    return {
        "verified_objects": len(expected_objects),
        "measurements": total_measurements,
        "cities_covered": len(expected_cities),
    }


def merge_ingestion_evidence(
    processing_evidence,
    ingestion_evidence,
):

    require_dict(
        processing_evidence,
        "processing evidence",
    )

    require_dict(
        ingestion_evidence,
        "normalized ingestion evidence",
    )

    quality = require_dict(
        processing_evidence.get("quality"),
        "processing quality",
    ).copy()

    cities = require_dict(
        processing_evidence.get("cities"),
        "processing cities",
    )

    require(
        quality.get("measurements") == ingestion_evidence.get("measurements"),
        "Processing and ingestion count mismatch.",
    )

    require(
        quality.get("cities_covered") == ingestion_evidence.get("cities_covered"),
        "Processing and ingestion city mismatch.",
    )

    verified_objects = require_count(
        ingestion_evidence.get("verified_objects"),
        "verified ingestion objects",
    )

    require(
        verified_objects > 0,
        "No verified ingestion objects.",
    )

    quality["verified_objects"] = verified_objects

    return {
        "quality": quality,
        "cities": {city: item.copy() for city, item in cities.items()},
    }
