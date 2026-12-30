"""Offline regression tests for dynamic notebook parameters."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock

import socket
import subprocess

import pytest

from databricks_integration import notebook_parameters as n
from databricks_integration import job_transport
from databricks_integration import daily_handoff as h

from supabase_integration import daily_ingestion as p
from supabase_integration.daily_ingestion_ledger import (
    validate_plan,
)

# ============================================================
# SAFETY FIXTURE
# ============================================================


@pytest.fixture(autouse=True)
def prohibit_cloud_execution(monkeypatch):

    blocked = Mock(side_effect=AssertionError("External execution is prohibited."))

    monkeypatch.setattr(subprocess, "Popen", blocked)

    monkeypatch.setattr(socket, "create_connection", blocked)

    monkeypatch.setattr(socket.socket, "connect", blocked)

    monkeypatch.setattr(socket.socket, "connect_ex", blocked)

    yield

    blocked.assert_not_called()


# ============================================================
# SYNTHETIC PLAN FIXTURE
# ============================================================


@pytest.fixture
def plan():

    day = datetime.now(timezone.utc).date() - timedelta(days=1)

    while day.isoformat() in p.HISTORICAL_PILOT_DATES:

        day -= timedelta(days=1)

    day = day.isoformat()

    extraction_id = "20261230T010203123456Z_abcdef123456"

    live_id = "20261230T010204123456Z_abcdef123457"

    objects = []

    for index, city in enumerate(
        sorted(p.CITIES),
        start=1,
    ):

        sensor = 1000 + index

        objects.append(
            {
                "city_id": city,
                "sensor_id": sensor,
                "location_id": 2000 + index,
                "page_number": 1,
                "key": (
                    "raw/openaq/measurements/"
                    f"parameter=pm25/date={day}/"
                    f"city={city}/sensor_id={sensor}/"
                    f"run_id={extraction_id}/"
                    "page_0001.json.gz"
                ),
                "measurement_count": 96,
                "original_size_bytes": 50000,
                "compressed_size_bytes": 2000,
                "original_sha256": "a" * 64,
                "compressed_sha256": "b" * 64,
            }
        )

    return {
        "schema_version": 1,
        "plan_type": "daily_ingestion_candidate",
        "provider": "supabase",
        "endpoint": p.ENDPOINT,
        "region": p.REGION,
        "bucket": p.BUCKET,
        "extraction_run_id": extraction_id,
        "live_run_id": live_id,
        "measurement_date_utc": day,
        "parameter": p.PARAMETER,
        "unit": p.UNIT,
        "date_scope": f"pm25:{day}",
        "historical_pilot_date": False,
        "live_manifest_sha256": "c" * 64,
        "extraction_manifest_sha256": "d" * 64,
        "processing_manifest_sha256": "e" * 64,
        "registry_file_sha256": {
            "cities.json": "1" * 64,
            "locations.json": "2" * 64,
            "sensors.json": "3" * 64,
            "manifest.json": "4" * 64,
        },
        "total_measurements": 960,
        "total_original_bytes": 500000,
        "total_compressed_bytes": 20000,
        "max_upload_attempts": 10,
        "max_download_attempts": 10,
        "max_cloud_requests": 20,
        "max_upload_bytes": 20000,
        "max_download_read_bytes": 20010,
        "hard_ceilings": {
            "objects": 10,
            "measurements_per_object": 100,
            "raw_bytes_per_object": 100000,
            "compressed_bytes_per_object": 10000,
            "raw_bytes_total": 1000000,
            "compressed_bytes_total": 100000,
            "upload_attempts": 10,
            "download_attempts": 10,
            "cloud_requests": 20,
            "download_read_bytes": 100010,
        },
        "allow_overwrite": False,
        "allow_delete": False,
        "allow_automatic_retry": False,
        "execution_authorized": False,
        "production_enabled": False,
        "objects": objects,
    }


def make_parameters(plan):

    raw = n.canonical(plan)

    return {
        "measurement_date_utc": (plan["measurement_date_utc"]),
        "date_scope": plan["date_scope"],
        "plan_sha256": n.sha256(raw),
        "daily_ingestion_plan": raw.decode("utf-8"),
    }


@pytest.fixture
def parameters(plan):

    return make_parameters(plan)


def reject_plan(plan):

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(make_parameters(plan))


# ============================================================
# CONTRACT COMPATIBILITY
# ============================================================


def test_local_plan_compatibility(plan):

    assert validate_plan(plan) == plan

    assert n.canonical(plan) == p.canonical(plan)

    assert n.sha256(n.canonical(plan)) == p.plan_sha256(plan)


def test_actual_job_request_contract(plan):

    request = h.build_job_request(
        plan,
        p.plan_sha256(plan),
    )

    assert request["job_id"] == h.JOB_ID

    assert request["idempotency_token"] == p.plan_sha256(plan)

    result = n.validate_daily_notebook_request(request["job_parameters"])

    assert result["plan"] == plan


def test_provider_constants():

    assert n.EXPECTED_ENDPOINT == p.ENDPOINT
    assert n.EXPECTED_REGION == p.REGION
    assert n.EXPECTED_BUCKET == p.BUCKET
    assert n.EXPECTED_CITIES == p.CITIES
    assert n.EXPECTED_PARAMETER == p.PARAMETER
    assert n.EXPECTED_UNIT == p.UNIT

    assert n.HISTORICAL_PILOT_DATES == p.HISTORICAL_PILOT_DATES


def test_valid_combined_request(plan, parameters):

    result = n.validate_daily_notebook_request(parameters)

    assert result["status"] == ("DAILY_NOTEBOOK_REQUEST_VALIDATED")

    assert result["plan"] == plan

    assert result["inventory"]["object_count"] == 10

    assert result["inventory"]["total_measurements"] == 960

    assert result["budget"]["combined_supabase_request_allowance"] == 30


def test_validation_does_not_modify_parameters(parameters):

    original = deepcopy(parameters)

    n.validate_daily_notebook_request(parameters)

    assert parameters == original


def test_execution_safety(parameters):

    result = n.validate_daily_notebook_request(parameters)

    for field in (
        "artifact_provenance_verified",
        "payload_integrity_verified",
        "execution_authorization_verified",
        "live_download_authorized",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "production_enabled",
    ):

        assert result[field] is False

    assert result["cloud_requests_made"] == 0

    assert job_transport.LIVE_TRANSPORT_READY is False


# ============================================================
# PARAMETER ENVELOPE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field",
    sorted(n.PARAMETER_NAMES),
)
def test_missing_parameter(parameters, field):

    parameters.pop(field)

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


@pytest.mark.parametrize(
    "value",
    [None, True, 1, [], {}, "", "x" * 10001],
)
def test_invalid_parameter_value(parameters, value):

    parameters["daily_ingestion_plan"] = value

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


def test_unexpected_parameter(parameters):

    parameters["unexpected"] = "value"

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


@pytest.mark.parametrize(
    "value",
    [
        "",
        "invalid",
        "a" * 63,
        "a" * 65,
        "A" * 64,
        "g" * 64,
        "0" * 64,
    ],
)
def test_invalid_plan_checksum(parameters, value):

    parameters["plan_sha256"] = value

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


@pytest.mark.parametrize(
    "raw",
    [
        b'{"a":1,"a":2}',
        b'{"a":NaN}',
        b'{"a":Infinity}',
        b'{"a":-Infinity}',
        b'{"a":1e999}',
        b'{"a":',
        b"[]",
        b"null",
        b"true",
        b"123",
    ],
)
def test_invalid_json(parameters, raw):

    parameters["daily_ingestion_plan"] = raw.decode("utf-8")

    parameters["plan_sha256"] = n.sha256(raw)

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


def test_noncanonical_json(parameters):

    raw = (parameters["daily_ingestion_plan"] + " ").encode("utf-8")

    parameters["daily_ingestion_plan"] = raw.decode("utf-8")

    parameters["plan_sha256"] = n.sha256(raw)

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


# ============================================================
# DATE AND SCOPE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "value",
    [
        "2026-12-15",
        "2026-12-28",
        "2026-02-30",
        "20261229",
        "invalid",
        "2099-01-01",
        "",
    ],
)
def test_invalid_measurement_date(parameters, value):

    parameters["measurement_date_utc"] = value

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


def test_current_utc_date_rejected(parameters):

    parameters["measurement_date_utc"] = datetime.now(timezone.utc).date().isoformat()

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


def test_scope_mismatch(parameters):

    parameters["date_scope"] = "pm10:2026-12-29"

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


# ============================================================
# STRICT PLAN SCHEMA
# ============================================================


@pytest.mark.parametrize(
    "field",
    sorted(n.EXPECTED_PLAN_FIELDS),
)
def test_missing_plan_field(plan, parameters, field):

    plan.pop(field)

    raw = n.canonical(plan)

    parameters["daily_ingestion_plan"] = raw.decode("utf-8")

    parameters["plan_sha256"] = n.sha256(raw)

    with pytest.raises(n.NotebookParameterError):

        n.validate_daily_notebook_request(parameters)


def test_unexpected_plan_field(plan):

    plan["unexpected"] = True

    reject_plan(plan)


@pytest.mark.parametrize(
    "value",
    [True, False, 0, 2, 1.0, "1", None],
)
def test_invalid_schema_version(plan, value):

    plan["schema_version"] = value

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    [
        "historical_pilot_date",
        "allow_overwrite",
        "allow_delete",
        "allow_automatic_retry",
        "execution_authorized",
        "production_enabled",
    ],
)
@pytest.mark.parametrize(
    "value",
    [True, 0, 1, None, "false"],
)
def test_unsafe_plan_flags(plan, field, value):

    plan[field] = value

    reject_plan(plan)


# ============================================================
# PROVIDER VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field",
    [
        "provider",
        "endpoint",
        "region",
        "bucket",
        "parameter",
        "unit",
        "plan_type",
    ],
)
@pytest.mark.parametrize(
    "value",
    ["unexpected", "", None, True],
)
def test_invalid_provider_fields(plan, field, value):

    plan[field] = value

    reject_plan(plan)


@pytest.mark.parametrize(
    "suffix",
    ["/", "/unexpected", "?test=1", "#fragment"],
)
def test_modified_endpoint(plan, suffix):

    plan["endpoint"] += suffix

    reject_plan(plan)


# ============================================================
# LINEAGE VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field",
    sorted(n.EXPECTED_LINEAGE_FIELDS),
)
@pytest.mark.parametrize(
    "value",
    ["invalid", "", "A" * 64, None, True],
)
def test_invalid_lineage_checksum(plan, field, value):

    plan[field] = value

    reject_plan(plan)


@pytest.mark.parametrize(
    "filename",
    sorted(n.EXPECTED_REGISTRY_FILES),
)
@pytest.mark.parametrize(
    "value",
    ["invalid", "", "A" * 64, None, True],
)
def test_invalid_registry_checksum(
    plan,
    filename,
    value,
):

    plan["registry_file_sha256"][filename] = value

    reject_plan(plan)


@pytest.mark.parametrize(
    "filename",
    sorted(n.EXPECTED_REGISTRY_FILES),
)
def test_missing_registry_file(plan, filename):

    plan["registry_file_sha256"].pop(filename)

    reject_plan(plan)


def test_unexpected_registry_file(plan):

    plan["registry_file_sha256"]["unknown.json"] = "a" * 64

    reject_plan(plan)


@pytest.mark.parametrize(
    "value",
    [None, [], True, "invalid"],
)
def test_invalid_registry_inventory(plan, value):

    plan["registry_file_sha256"] = value

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    ["extraction_run_id", "live_run_id"],
)
@pytest.mark.parametrize(
    "value",
    ["invalid", "../unsafe", "", None, True],
)
def test_invalid_run_id(plan, field, value):

    plan[field] = value

    reject_plan(plan)


# ============================================================
# OBJECT INVENTORY VALIDATION
# ============================================================


def test_missing_object(plan):

    plan["objects"].pop()

    reject_plan(plan)


def test_extra_object(plan):

    plan["objects"].append(deepcopy(plan["objects"][0]))

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    sorted(n.EXPECTED_OBJECT_FIELDS),
)
def test_missing_object_field(plan, field):

    plan["objects"][0].pop(field)

    reject_plan(plan)


def test_unexpected_object_field(plan):

    plan["objects"][0]["unexpected"] = True

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    [
        "city_id",
        "sensor_id",
        "location_id",
        "key",
    ],
)
def test_duplicate_object_identity(plan, field):

    plan["objects"][1][field] = plan["objects"][0][field]

    reject_plan(plan)


@pytest.mark.parametrize(
    "field,value",
    [
        ("city_id", "unknown"),
        ("sensor_id", True),
        ("sensor_id", 0),
        ("sensor_id", -1),
        ("sensor_id", 2**63),
        ("location_id", True),
        ("location_id", 0),
        ("location_id", 2**63),
        ("page_number", 0),
        ("page_number", 2),
        ("page_number", True),
        ("measurement_count", 0),
        ("measurement_count", 101),
        ("measurement_count", True),
        ("measurement_count", 96.0),
        ("original_size_bytes", 0),
        ("original_size_bytes", 100001),
        ("original_size_bytes", True),
        ("compressed_size_bytes", 0),
        ("compressed_size_bytes", 10001),
        ("compressed_size_bytes", True),
        ("original_sha256", "invalid"),
        ("compressed_sha256", "invalid"),
        ("key", "../unsafe.json.gz"),
        ("key", ""),
    ],
)
def test_invalid_object_fields(plan, field, value):

    plan["objects"][0][field] = value

    reject_plan(plan)


def test_invalid_inventory_order(plan):

    plan["objects"].reverse()

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    [
        "total_measurements",
        "total_original_bytes",
        "total_compressed_bytes",
    ],
)
@pytest.mark.parametrize(
    "change",
    [-1, 1],
)
def test_inventory_total_mismatch(
    plan,
    field,
    change,
):

    plan[field] += change

    reject_plan(plan)


# ============================================================
# RESOURCE BUDGET VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field",
    [
        "max_upload_attempts",
        "max_download_attempts",
        "max_cloud_requests",
        "max_upload_bytes",
        "max_download_read_bytes",
    ],
)
@pytest.mark.parametrize(
    "change",
    [-1, 1],
)
def test_candidate_budget_mismatch(
    plan,
    field,
    change,
):

    plan[field] += change

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    [
        "max_upload_attempts",
        "max_download_attempts",
        "max_cloud_requests",
        "max_upload_bytes",
        "max_download_read_bytes",
    ],
)
@pytest.mark.parametrize(
    "value",
    [True, None, "10", 10.0],
)
def test_invalid_budget_type(plan, field, value):

    plan[field] = value

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    sorted(n.expected_hard_ceilings()),
)
@pytest.mark.parametrize(
    "change",
    [-1, 1],
)
def test_modified_hard_ceiling(
    plan,
    field,
    change,
):

    plan["hard_ceilings"][field] += change

    reject_plan(plan)


@pytest.mark.parametrize(
    "field",
    sorted(n.expected_hard_ceilings()),
)
def test_missing_hard_ceiling(plan, field):

    plan["hard_ceilings"].pop(field)

    reject_plan(plan)


def test_unexpected_hard_ceiling(plan):

    plan["hard_ceilings"]["unexpected"] = 1

    reject_plan(plan)


def test_notebook_budget_is_separate(plan):

    result = n.validate_resource_budget(plan)

    local = result["local_ingestion_budget"]

    notebook = result["notebook_download_budget"]

    assert local["max_cloud_requests"] == 20

    assert notebook["max_cloud_requests"] == 10

    assert notebook["max_upload_attempts"] == 0

    assert notebook["max_delete_attempts"] == 0

    assert notebook["max_download_read_bytes"] == 20010

    assert notebook["max_decompressed_bytes"] == 500010

    assert result["combined_supabase_request_allowance"] == 30


# ============================================================
# DYNAMIC VALID BATCHES
# ============================================================


@pytest.mark.parametrize(
    "count",
    [1, 50, 88, 96, 100],
)
def test_dynamic_measurement_counts(plan, count):

    for obj in plan["objects"]:

        obj["measurement_count"] = count

    plan["total_measurements"] = count * 10

    assert validate_plan(plan) == plan

    result = n.validate_daily_notebook_request(make_parameters(plan))

    assert result["inventory"]["total_measurements"] == count * 10


@pytest.mark.parametrize(
    "raw_size,compressed_size",
    [
        (1000, 100),
        (25000, 1500),
        (50000, 2000),
        (99999, 10000),
        (100000, 10000),
    ],
)
def test_dynamic_byte_budgets(
    plan,
    raw_size,
    compressed_size,
):

    for obj in plan["objects"]:

        obj["original_size_bytes"] = raw_size

        obj["compressed_size_bytes"] = compressed_size

    plan["total_original_bytes"] = raw_size * 10

    plan["total_compressed_bytes"] = compressed_size * 10

    plan["max_upload_bytes"] = compressed_size * 10

    plan["max_download_read_bytes"] = compressed_size * 10 + 10

    assert validate_plan(plan) == plan

    if raw_size * 10 + 10 > 1000000:

        with pytest.raises(
            n.NotebookParameterError,
            match="Notebook decompression read ceiling exceeded",
        ):
            n.validate_daily_notebook_request(make_parameters(plan))

        return

    result = n.validate_daily_notebook_request(make_parameters(plan))

    assert result["inventory"]["total_original_bytes"] == raw_size * 10

    assert (
        result["budget"]["notebook_download_budget"]["max_decompressed_bytes"]
        == raw_size * 10 + 10
    )

    assert (
        result["budget"]["notebook_download_budget"]["max_download_read_bytes"]
        == compressed_size * 10 + 10
    )
