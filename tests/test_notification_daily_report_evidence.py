"""Offline tests for daily report evidence normalization."""

from __future__ import annotations

import copy
import json
import socket
import subprocess

from datetime import datetime, timedelta, timezone

import pytest

from notifications import daily_report as r
from notifications import daily_report_evidence as e

# ==================================================
# OFFLINE SAFETY
# ==================================================


@pytest.fixture(autouse=True)
def prevent_external_operations(monkeypatch):

    def blocked(*args, **kwargs):

        pytest.fail("External operation attempted.")

    monkeypatch.setattr(
        socket.socket,
        "connect",
        blocked,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        blocked,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        blocked,
    )

    monkeypatch.setattr(
        subprocess,
        "Popen",
        blocked,
    )


# ==================================================
# FIXTURES
# ==================================================


@pytest.fixture
def observed_at():

    return datetime.now(timezone.utc).isoformat()


@pytest.fixture
def measurement_date():

    return (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()


def encode(value):

    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
    ).encode("utf-8")


def periods(observed_at):

    instant = datetime.fromisoformat(observed_at)

    return (
        instant.date().isoformat(),
        instant.strftime("%Y-%m"),
    )


@pytest.fixture
def openaq_snapshot(observed_at):

    day, month = periods(observed_at)

    return {
        "utc_day": day,
        "utc_month": month,
        "daily_limit": 30,
        "daily_reserved": 20,
        "daily_remaining": 10,
        "monthly_limit": 930,
        "monthly_reserved": 40,
        "monthly_remaining": 890,
        "effective_remaining": 10,
    }


@pytest.fixture
def supabase_snapshot(observed_at):

    day, month = periods(observed_at)

    return {
        "usage": {
            day: [10, 10, 20, 15800, 15810],
            month: [10, 10, 20, 15800, 15810],
        },
        "daily_limits": [10, 10, 20, 100000, 100010],
        "monthly_limits": [310, 310, 620, 3100000, 3100310],
    }


@pytest.fixture
def databricks_snapshot(observed_at):

    day, month = periods(observed_at)

    return {
        "usage": {
            day: [1, 0, 0],
            month: [1, 0, 0],
        },
        "daily_limits": [1, 90, 1],
        "monthly_limits": [31, 2790, 31],
    }


@pytest.fixture
def category_indices():

    return {
        "databricks_submissions": 0,
        "databricks_monitoring": 1,
        "databricks_cancellations": 2,
    }


@pytest.fixture
def processing_artifacts(measurement_date):

    extraction = {
        "run_id": "extraction-test",
        "total_measurements": 100,
    }

    silver = {
        "run_id": "silver-test",
        "extraction_run_id": "extraction-test",
        "total_bronze_records": 100,
        "total_silver_records": 100,
        "quality_counts": {
            "accepted": 100,
            "duplicate": 0,
            "invalid": 0,
            "quarantined": 0,
            "needs_review": 0,
        },
    }

    silver_payload = encode(silver)

    summaries = []

    for index, city in enumerate(r.CITIES):

        summaries.append(
            {
                "city_name": city,
                "date": measurement_date,
                "parameter": "pm25",
                "unit": "µg/m³",
                "quality_status": (
                    "insufficient_coverage" if index == 9 else "sufficient_coverage"
                ),
                "measurement_count": 10,
                "average_value": 25.0 + index,
                "coverage_percentage": (65.0 if index == 9 else 95.0),
            }
        )

    gold = {
        "date": measurement_date,
        "source_extraction_run_id": ("extraction-test"),
        "source_silver_run_id": "silver-test",
        "source_silver_sha256": (e.sha256_bytes(silver_payload)),
        "total_silver_records": 100,
        "total_accepted_measurements": 100,
        "total_summaries": 10,
        "daily_summaries": summaries,
    }

    gold_payload = encode(gold)

    gold_hash = e.sha256_bytes(gold_payload)

    daily = {
        "date_utc": measurement_date,
        "parameter": "pm25",
        "live_run_id": "live-test",
        "summary": {
            "gold_file_sha256": gold_hash,
        },
    }

    live = {
        "date_utc": measurement_date,
        "parameter": "pm25",
        "run_id": "live-test",
        "extraction_run_id": "extraction-test",
        "summary": {
            "gold_file_sha256": gold_hash,
        },
    }

    return {
        "measurement_date": measurement_date,
        "daily_manifest": daily,
        "live_manifest": live,
        "extraction_manifest": extraction,
        "silver_payload": silver_payload,
        "gold_payload": gold_payload,
    }


@pytest.fixture
def execution_report(measurement_date):

    return {
        "date_utc": measurement_date,
        "date_scope": f"pm25:{measurement_date}",
        "parameter": "pm25",
        "status": "UNCERTAIN",
        "failure_stage": "databricks_submission",
        "stages": {
            "extraction": {
                "status": "COMPLETED",
            },
            "supabase_ingestion": {
                "status": "COMPLETED",
            },
            "databricks_handoff": {
                "status": "PREPARED",
            },
        },
    }


# ==================================================
# ARTIFACT VALIDATION
# ==================================================


def test_valid_json_artifact():

    assert e.parse_artifact(b'{"count":10}') == {"count": 10}


@pytest.mark.parametrize(
    "payload",
    [
        b"",
        b"not-json",
        b"[]",
        b"null",
        b"true",
        b"123",
        b'{"x":1,"x":2}',
        b'{"nested":{"x":1,"x":2}}',
        b'{"x":NaN}',
        b'{"x":Infinity}',
        b'{"x":-Infinity}',
        b"\xff\xfe",
        "not-bytes",
        None,
    ],
)
def test_invalid_json_artifact(payload):

    with pytest.raises(e.DailyReportEvidenceError):

        e.parse_artifact(payload)


def test_oversized_artifact(monkeypatch):

    monkeypatch.setattr(
        e,
        "MAX_ARTIFACT_BYTES",
        5,
    )

    with pytest.raises(e.DailyReportEvidenceError):

        e.parse_artifact(b'{"x":123}')


def test_sha256_consistency():

    first = e.sha256_bytes(b"hello")

    second = e.sha256_bytes(b"hello")

    third = e.sha256_bytes(b"world")

    assert first == second

    assert first != third

    assert len(first) == 64


@pytest.mark.parametrize(
    "value",
    [
        None,
        123,
        "",
        "a" * 63,
        "a" * 65,
        "g" * 64,
        "A" * 64,
    ],
)
def test_invalid_checksum(value):

    with pytest.raises(e.DailyReportEvidenceError):

        e.require_sha256(value)


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        None,
        -1,
        1.5,
        "10",
        2**63,
        float("nan"),
        float("inf"),
    ],
)
def test_invalid_count(value):

    with pytest.raises(e.DailyReportEvidenceError):

        e.require_count(value, "test")


# ==================================================
# OPENAQ BUDGET TESTS
# ==================================================


def test_openaq_budget(
    openaq_snapshot,
    observed_at,
):

    daily, monthly = e.normalize_openaq_budget(
        openaq_snapshot,
        observed_at,
    )

    assert daily["used"] == 20

    assert daily["limit"] == 30

    assert monthly["used"] == 40

    assert monthly["limit"] == 930

    assert daily["unit"] == "requests"

    assert daily["status"] == "AVAILABLE"


@pytest.mark.parametrize(
    "field,value",
    [
        ("utc_day", "2000-01-01"),
        ("utc_month", "2000-01"),
        ("daily_reserved", -1),
        ("daily_reserved", 31),
        ("daily_reserved", True),
        ("daily_limit", 0),
        ("daily_remaining", 11),
        ("monthly_remaining", 891),
        ("effective_remaining", 9),
        ("monthly_reserved", 10),
        ("monthly_limit", 0),
        ("monthly_reserved", 931),
    ],
)
def test_invalid_openaq_budget(
    openaq_snapshot,
    observed_at,
    field,
    value,
):

    openaq_snapshot[field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_openaq_budget(
            openaq_snapshot,
            observed_at,
        )


# ==================================================
# SUPABASE BUDGET TESTS
# ==================================================


def test_supabase_all_counters(
    supabase_snapshot,
    observed_at,
):

    daily, monthly = e.normalize_supabase_budget(
        supabase_snapshot,
        observed_at,
    )

    assert len(daily) == 5

    assert len(monthly) == 5

    assert daily["supabase_uploads"]["used"] == 10

    assert daily["supabase_downloads"]["used"] == 10

    assert daily["supabase_requests"]["used"] == 20

    assert daily["supabase_upload_bytes"]["used"] == 15800

    assert daily["supabase_download_allowance"]["used"] == 15810

    assert daily["supabase_upload_bytes"]["unit"] == "bytes"


@pytest.mark.parametrize(
    "vector",
    [
        [],
        [1, 2],
        [0, 0, 0, 0, 0, 0],
        [-1, 0, 0, 0, 0],
        [True, 0, 0, 0, 0],
        [11, 10, 21, 100, 100],
        [10, 10, 19, 100, 100],
        [10, 10, 20, 100001, 100],
        [10, 10, 20, 100, 100011],
    ],
)
def test_invalid_supabase_daily_usage(
    supabase_snapshot,
    observed_at,
    vector,
):

    day, _ = periods(observed_at)

    supabase_snapshot["usage"][day] = vector

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_supabase_budget(
            supabase_snapshot,
            observed_at,
        )


def test_supabase_cumulative_mismatch(
    supabase_snapshot,
    observed_at,
):

    _, month = periods(observed_at)

    supabase_snapshot["usage"][month] = [0, 0, 0, 0, 0]

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_supabase_budget(
            supabase_snapshot,
            observed_at,
        )


def test_empty_supabase_usage(
    supabase_snapshot,
    observed_at,
):

    supabase_snapshot["usage"] = {}

    daily, monthly = e.normalize_supabase_budget(
        supabase_snapshot,
        observed_at,
    )

    assert all(item["used"] == 0 for item in daily.values())

    assert all(item["used"] == 0 for item in monthly.values())


# ==================================================
# DATABRICKS BUDGET TESTS
# ==================================================


def test_databricks_budget(
    databricks_snapshot,
    observed_at,
    category_indices,
):

    daily, monthly = e.normalize_databricks_budget(
        databricks_snapshot,
        observed_at,
        category_indices=category_indices,
    )

    assert daily["databricks_submissions"]["used"] == 1

    assert daily["databricks_monitoring"]["used"] == 0

    assert daily["databricks_cancellations"]["used"] == 0

    assert monthly["databricks_submissions"]["limit"] == 31

    assert monthly["databricks_monitoring"]["limit"] == 2790

    assert monthly["databricks_cancellations"]["limit"] == 31


@pytest.mark.parametrize(
    "mapping",
    [
        None,
        {},
        {
            "databricks_submissions": 0,
        },
        {
            "databricks_submissions": 0,
            "databricks_monitoring": 0,
            "databricks_cancellations": 2,
        },
        {
            "databricks_submissions": True,
            "databricks_monitoring": 0,
            "databricks_cancellations": 2,
        },
        {
            "databricks_submissions": 0,
            "databricks_monitoring": 1,
            "databricks_cancellations": 3,
        },
    ],
)
def test_invalid_databricks_mapping(
    databricks_snapshot,
    observed_at,
    mapping,
):

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_databricks_budget(
            databricks_snapshot,
            observed_at,
            category_indices=mapping,
        )


@pytest.mark.parametrize(
    "vector",
    [
        [2, 0, 0],
        [1, 91, 0],
        [1, 0, 2],
        [1, -1, 0],
        [1, True, 0],
        [1, 0],
    ],
)
def test_invalid_databricks_usage(
    databricks_snapshot,
    observed_at,
    category_indices,
    vector,
):

    day, _ = periods(observed_at)

    databricks_snapshot["usage"][day] = vector

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_databricks_budget(
            databricks_snapshot,
            observed_at,
            category_indices=category_indices,
        )


# ==================================================
# PROCESSING EVIDENCE TESTS
# ==================================================


def replace_gold(artifacts, gold):

    payload = encode(gold)

    checksum = e.sha256_bytes(payload)

    artifacts["gold_payload"] = payload

    for key in (
        "daily_manifest",
        "live_manifest",
    ):

        artifacts[key]["summary"]["gold_file_sha256"] = checksum


def replace_silver(artifacts, silver):

    payload = encode(silver)

    artifacts["silver_payload"] = payload

    gold = json.loads(artifacts["gold_payload"])

    gold["source_silver_sha256"] = e.sha256_bytes(payload)

    replace_gold(artifacts, gold)


def test_processing_evidence(
    processing_artifacts,
):

    result = e.normalize_processing_evidence(**processing_artifacts)

    quality = result["quality"]

    assert quality["measurements"] == 100

    assert quality["accepted_measurements"] == 100

    assert quality["cities_covered"] == 10

    assert quality["sufficient_coverage"] == 9

    assert quality["duplicates"] == 0

    assert quality["invalid_measurements"] == 0

    assert quality["quarantined"] == 0

    assert quality["verified_objects"] is None

    assert len(result["cities"]) == 10

    assert result["cities"]["Ahmedabad"]["coverage_sufficient"] is False


@pytest.mark.parametrize(
    "manifest,field,value",
    [
        (
            "daily_manifest",
            "date_utc",
            "2000-01-01",
        ),
        (
            "live_manifest",
            "date_utc",
            "2000-01-01",
        ),
        (
            "daily_manifest",
            "parameter",
            "pm10",
        ),
        (
            "live_manifest",
            "parameter",
            "pm10",
        ),
        (
            "daily_manifest",
            "live_run_id",
            "wrong-run",
        ),
        (
            "live_manifest",
            "extraction_run_id",
            "wrong-run",
        ),
        (
            "extraction_manifest",
            "run_id",
            "wrong-run",
        ),
        (
            "extraction_manifest",
            "total_measurements",
            101,
        ),
    ],
)
def test_manifest_mismatch(
    processing_artifacts,
    manifest,
    field,
    value,
):

    processing_artifacts[manifest][field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


def test_tampered_silver(
    processing_artifacts,
):

    processing_artifacts["silver_payload"] += b" "

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


def test_tampered_gold(
    processing_artifacts,
):

    processing_artifacts["gold_payload"] += b" "

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


@pytest.mark.parametrize(
    "field,value",
    [
        ("source_silver_run_id", "wrong-run"),
        ("source_extraction_run_id", "wrong-run"),
        ("source_silver_sha256", "0" * 64),
        ("date", "2000-01-01"),
        ("total_silver_records", 101),
        ("total_accepted_measurements", 99),
        ("total_summaries", 9),
    ],
)
def test_gold_lineage_and_counts(
    processing_artifacts,
    field,
    value,
):

    gold = json.loads(processing_artifacts["gold_payload"])

    gold[field] = value

    replace_gold(
        processing_artifacts,
        gold,
    )

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


@pytest.mark.parametrize(
    "field,value",
    [
        ("extraction_run_id", "wrong-run"),
        ("total_bronze_records", 101),
        ("total_silver_records", 101),
    ],
)
def test_silver_lineage_and_counts(
    processing_artifacts,
    field,
    value,
):

    silver = json.loads(processing_artifacts["silver_payload"])

    silver[field] = value

    replace_silver(
        processing_artifacts,
        silver,
    )

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


def test_silver_quality_count_mismatch(
    processing_artifacts,
):

    silver = json.loads(processing_artifacts["silver_payload"])

    silver["quality_counts"]["duplicate"] = 1

    replace_silver(
        processing_artifacts,
        silver,
    )

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


@pytest.mark.parametrize(
    "field,value",
    [
        ("city_name", "Unknown City"),
        ("city_name", "Mumbai"),
        ("date", "2000-01-01"),
        ("parameter", "pm10"),
        ("unit", "mg/m³"),
        ("quality_status", "invalid-status"),
        ("measurement_count", -1),
        ("measurement_count", 11),
        ("measurement_count", True),
    ],
)
def test_invalid_sensor_summary(
    processing_artifacts,
    field,
    value,
):

    gold = json.loads(processing_artifacts["gold_payload"])

    gold["daily_summaries"][0][field] = value

    replace_gold(
        processing_artifacts,
        gold,
    )

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_processing_evidence(**processing_artifacts)


# ==================================================
# EXECUTION REPORT TESTS
# ==================================================


def test_uncertain_execution_report(
    execution_report,
    measurement_date,
):

    result = e.normalize_execution_report(
        execution_report,
        measurement_date,
    )

    assert result["status"] == "UNCERTAIN"

    stages = result["stages"]

    assert stages["extraction"] == "COMPLETED"

    assert stages["supabase_ingestion"] == "COMPLETED"

    assert stages["databricks_handoff"] == "PREPARED"

    assert stages["databricks_submission"] == "UNCERTAIN"

    assert stages["databricks_monitoring"] == "UNKNOWN"

    assert stages["bronze_processing"] == "UNKNOWN"

    assert stages["silver_processing"] == "UNKNOWN"

    assert stages["gold_processing"] == "UNKNOWN"


@pytest.mark.parametrize(
    "field,value",
    [
        ("date_utc", "2000-01-01"),
        ("date_scope", "pm10:2000-01-01"),
        ("parameter", "pm10"),
        ("stages", []),
        ("stages", None),
    ],
)
def test_invalid_execution_report(
    execution_report,
    measurement_date,
    field,
    value,
):

    execution_report[field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_execution_report(
            execution_report,
            measurement_date,
        )


def test_notebook_success_not_inferred(
    execution_report,
    measurement_date,
):

    execution_report["stages"]["gold_processing"] = {"status": "COMPLETED"}

    result = e.normalize_execution_report(
        execution_report,
        measurement_date,
    )

    assert result["stages"]["gold_processing"] == "UNKNOWN"


# ==================================================
# COMPLETE OFFLINE REPORT TESTS
# ==================================================


def test_complete_report(
    measurement_date,
    processing_artifacts,
    execution_report,
    openaq_snapshot,
    supabase_snapshot,
    databricks_snapshot,
    category_indices,
    observed_at,
):

    processing = e.normalize_processing_evidence(**processing_artifacts)

    evidence = e.build_report_evidence(
        measurement_date=measurement_date,
        processing_evidence=processing,
        execution_report=execution_report,
        openaq_snapshot=openaq_snapshot,
        supabase_snapshot=supabase_snapshot,
        databricks_snapshot=databricks_snapshot,
        databricks_category_indices=category_indices,
        observed_at_utc=observed_at,
    )

    assert evidence["pipeline"]["status"] == "UNCERTAIN"

    assert evidence["quality"]["measurements"] == 100

    assert len(evidence["cities"]) == 10

    assert len(evidence["daily_budgets"]) == 9

    assert len(evidence["monthly_budgets"]) == 9

    assert evidence["supabase_resources"] == {}

    assert evidence["other_resources"] == {}

    messages = r.build_daily_report(evidence)

    assert type(messages) is tuple

    assert len(messages) >= 1

    assert all(0 < r.message_units(message) <= 4096 for message in messages)

    combined = "\n".join(messages)

    for city in r.CITIES:

        assert city in combined

    for label in (
        "Supabase uploads",
        "Supabase downloads",
        "Supabase reserved upload bytes",
        "Supabase reserved download allowance",
    ):

        assert label in combined


def test_missing_evidence_remains_unknown(
    measurement_date,
):

    evidence = e.build_report_evidence(
        measurement_date=measurement_date,
    )

    assert evidence["daily_budgets"] == {}

    assert evidence["monthly_budgets"] == {}

    assert evidence["supabase_resources"] == {}

    assert evidence["other_resources"] == {}

    assert evidence["quality"] == {}

    assert evidence["cities"] == {}

    messages = r.build_daily_report(evidence)

    assert messages


def test_normalization_does_not_mutate_inputs(
    processing_artifacts,
):

    original = copy.deepcopy(processing_artifacts)

    e.normalize_processing_evidence(**processing_artifacts)

    assert processing_artifacts == original
