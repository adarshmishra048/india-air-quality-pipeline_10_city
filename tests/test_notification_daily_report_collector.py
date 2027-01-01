"""Offline tests for daily report evidence collection."""

import copy
import hashlib
import json
import socket
import subprocess

from pathlib import Path

import pytest

from notifications import daily_report as report
from notifications import daily_report_collector as c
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


@pytest.fixture
def project(tmp_path):

    root = tmp_path / "project"

    (root / "data").mkdir(parents=True)

    return root


# ==================================================
# ARTIFACT READING TESTS
# ==================================================


def test_read_valid_artifact(project):

    path = project / "data" / "report.json"

    payload = b'{"status":"success"}'

    path.write_bytes(payload)

    assert (
        c.read_artifact(
            path,
            project_root=project,
        )
        == payload
    )


def test_read_relative_artifact(project):

    path = project / "data" / "report.json"

    path.write_text(
        '{"status":"success"}',
        encoding="utf-8",
    )

    result = c.read_json_artifact(
        "data/report.json",
        project_root=project,
    )

    assert result == {"status": "success"}


def test_missing_artifact(project):

    with pytest.raises((FileNotFoundError, c.DailyReportCollectorError)):

        c.read_artifact(
            "data/missing.json",
            project_root=project,
        )


def test_artifact_outside_data_directory(project):

    path = project / "outside.json"

    path.write_bytes(b"{}")

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            path,
            project_root=project,
        )


def test_parent_traversal_rejected(project):

    path = project / "data" / "report.json"

    path.write_bytes(b"{}")

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            "data/../data/report.json",
            project_root=project,
        )


def test_symbolic_link_rejected(project):

    target = project / "data" / "target.json"

    target.write_bytes(b"{}")

    link = project / "data" / "link.json"

    link.symlink_to(target)

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            link,
            project_root=project,
        )


def test_symbolic_link_parent_rejected(project):

    directory = project / "data" / "actual"

    directory.mkdir()

    (directory / "report.json").write_bytes(b"{}")

    link = project / "data" / "linked"

    link.symlink_to(
        directory,
        target_is_directory=True,
    )

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            link / "report.json",
            project_root=project,
        )


def test_directory_rejected(project):

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            project / "data",
            project_root=project,
        )


def test_empty_artifact_rejected(project):

    path = project / "data" / "empty.json"

    path.touch()

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            path,
            project_root=project,
        )


def test_oversized_artifact_rejected(
    project,
    monkeypatch,
):

    monkeypatch.setattr(
        e,
        "MAX_ARTIFACT_BYTES",
        10,
    )

    path = project / "data" / "large.json"

    path.write_bytes(b"x" * 11)

    with pytest.raises(c.DailyReportCollectorError):

        c.read_artifact(
            path,
            project_root=project,
        )


@pytest.mark.parametrize(
    "payload",
    [
        b"invalid json",
        b"[]",
        b'{"value":1,"value":2}',
        b'{"value":NaN}',
        b"\xff",
    ],
)
def test_invalid_json_artifact(project, payload):

    path = project / "data" / "invalid.json"

    path.write_bytes(payload)

    with pytest.raises(e.DailyReportEvidenceError):

        c.read_json_artifact(
            path,
            project_root=project,
        )


# ==================================================
# SUPABASE INGESTION FIXTURE
# ==================================================


@pytest.fixture
def ingestion_case():

    measurement_date = "2026-12-29"

    scope = f"pm25:{measurement_date}"

    plan_hash = "a" * 64

    live_id = "test-live-run"

    extraction_id = "test-extraction-run"

    extractions = []

    object_states = {}

    for index, city in enumerate(
        report.CITIES,
        start=1,
    ):

        extractions.append(
            {
                "city_name": city,
                "sensor_id": index,
                "status": "success",
                "parameter": "pm25",
                "pages_validated": 1,
                "pages_retrieved": 1,
                "measurement_count": 10,
            }
        )

        key = (
            "raw/openaq/measurements/"
            "parameter=pm25/"
            f"date={measurement_date}/"
            f"city={city.lower()}/"
            f"sensor_id={index}/"
            f"run_id={extraction_id}/"
            "page_0001.json.gz"
        )

        object_states[key] = "VERIFIED"

    ingestion = {
        "schema_version": 1,
        "status": "success",
        "execution_mode": ("controlled_daily_cloud_ingestion"),
        "date_scope": scope,
        "live_run_id": live_id,
        "extraction_run_id": extraction_id,
        "plan_sha256": plan_hash,
        "databricks_ingestion_eligible": True,
        "automatic_retry_enabled": False,
        "production_enabled": False,
        "failure_code": None,
        "ledger": {
            "automatic_resume_enabled": False,
            "batches": {
                scope: {
                    "status": "COMPLETED",
                    "plan_sha256": plan_hash,
                    "object_states": object_states,
                }
            },
        },
    }

    execution = {
        "date_scope": scope,
        "checksums": {
            "plan_sha256": plan_hash,
        },
        "data_summary": {
            "verified_object_count": 10,
            "total_measurements": 100,
        },
    }

    return {
        "measurement_date": measurement_date,
        "ingestion_report": ingestion,
        "live_manifest": {
            "run_id": live_id,
            "date_utc": measurement_date,
            "extraction_run_id": extraction_id,
        },
        "extraction_manifest": {
            "run_id": extraction_id,
            "total_measurements": 100,
            "extractions": extractions,
        },
        "execution_report": execution,
    }


def normalize_case(case):

    payload = json.dumps(
        case["ingestion_report"],
        sort_keys=True,
    ).encode("utf-8")

    case["execution_report"]["checksums"]["report_sha256"] = hashlib.sha256(
        payload
    ).hexdigest()

    return e.normalize_supabase_ingestion_evidence(
        **case,
        ingestion_payload=payload,
    )


def get_batch(case):

    scope = f"pm25:{case['measurement_date']}"

    return case["ingestion_report"]["ledger"]["batches"][scope]


# ==================================================
# SUPABASE RECONCILIATION TESTS
# ==================================================


def test_valid_supabase_ingestion(ingestion_case):

    result = normalize_case(ingestion_case)

    assert result == {
        "verified_objects": 10,
        "measurements": 100,
        "cities_covered": 10,
    }


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", 2),
        ("schema_version", True),
        ("status", "failed"),
        ("execution_mode", "dry_run"),
        ("date_scope", "pm25:2026-12-28"),
        ("live_run_id", "different-run"),
        ("extraction_run_id", "different-run"),
        ("plan_sha256", "b" * 64),
        ("databricks_ingestion_eligible", False),
        ("automatic_retry_enabled", True),
        ("production_enabled", True),
        ("failure_code", "UNEXPECTED_FAILURE"),
    ],
)
def test_invalid_ingestion_metadata(
    ingestion_case,
    field,
    value,
):

    ingestion_case["ingestion_report"][field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


@pytest.mark.parametrize(
    "status",
    [
        "AVAILABLE",
        "FAILED",
        "IN_PROGRESS",
        "UNKNOWN",
    ],
)
def test_incomplete_ingestion_batch(
    ingestion_case,
    status,
):

    get_batch(ingestion_case)["status"] = status

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_batch_plan_mismatch(ingestion_case):

    get_batch(ingestion_case)["plan_sha256"] = "b" * 64

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_automatic_resume_rejected(ingestion_case):

    ingestion_case["ingestion_report"]["ledger"]["automatic_resume_enabled"] = True

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


@pytest.mark.parametrize(
    "state",
    [
        "AVAILABLE",
        "PUT_RESERVED",
        "PUT_CONFIRMED",
        "GET_RESERVED",
        "UNKNOWN",
    ],
)
def test_unverified_object_rejected(
    ingestion_case,
    state,
):

    objects = get_batch(ingestion_case)["object_states"]

    key = next(iter(objects))

    objects[key] = state

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_missing_object_rejected(ingestion_case):

    objects = get_batch(ingestion_case)["object_states"]

    objects.pop(next(iter(objects)))

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_unexpected_object_rejected(ingestion_case):

    objects = get_batch(ingestion_case)["object_states"]

    objects["unexpected.json.gz"] = "VERIFIED"

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_duplicate_city_rejected(ingestion_case):

    items = ingestion_case["extraction_manifest"]["extractions"]

    items[1]["city_name"] = items[0]["city_name"]

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


@pytest.mark.parametrize(
    "field,value",
    [
        ("status", "failed"),
        ("parameter", "pm10"),
        ("sensor_id", 0),
        ("sensor_id", True),
        ("pages_validated", 0),
        ("pages_validated", 101),
        ("pages_retrieved", 2),
        ("measurement_count", -1),
    ],
)
def test_invalid_extraction_evidence(
    ingestion_case,
    field,
    value,
):

    item = ingestion_case["extraction_manifest"]["extractions"][0]

    item[field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_extraction_total_mismatch(ingestion_case):

    ingestion_case["extraction_manifest"]["total_measurements"] = 101

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


@pytest.mark.parametrize(
    "field,value",
    [
        ("verified_object_count", 9),
        ("total_measurements", 101),
    ],
)
def test_execution_summary_mismatch(
    ingestion_case,
    field,
    value,
):

    ingestion_case["execution_report"]["data_summary"][field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        normalize_case(ingestion_case)


def test_report_checksum_mismatch(ingestion_case):

    payload = json.dumps(ingestion_case["ingestion_report"]).encode("utf-8")

    ingestion_case["execution_report"]["checksums"]["report_sha256"] = "c" * 64

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_supabase_ingestion_evidence(
            **ingestion_case,
            ingestion_payload=payload,
        )


def test_report_payload_mismatch(ingestion_case):

    with pytest.raises(e.DailyReportEvidenceError):

        e.normalize_supabase_ingestion_evidence(
            **ingestion_case,
            ingestion_payload=b"{}",
        )


# ==================================================
# MERGED EVIDENCE TESTS
# ==================================================


def test_merge_ingestion_evidence():

    processing = {
        "quality": {
            "measurements": 100,
            "cities_covered": 10,
            "verified_objects": None,
        },
        "cities": {
            "Delhi": {
                "measurement_count": 10,
            },
        },
    }

    original = copy.deepcopy(processing)

    result = e.merge_ingestion_evidence(
        processing,
        {
            "measurements": 100,
            "cities_covered": 10,
            "verified_objects": 10,
        },
    )

    assert result["quality"]["verified_objects"] == 10

    assert processing == original

    assert result["cities"] == processing["cities"]

    assert result["cities"]["Delhi"] is not processing["cities"]["Delhi"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("measurements", 101),
        ("cities_covered", 9),
        ("verified_objects", 0),
        ("verified_objects", True),
    ],
)
def test_invalid_evidence_merge(field, value):

    processing = {
        "quality": {
            "measurements": 100,
            "cities_covered": 10,
        },
        "cities": {},
    }

    ingestion = {
        "measurements": 100,
        "cities_covered": 10,
        "verified_objects": 10,
    }

    ingestion[field] = value

    with pytest.raises(e.DailyReportEvidenceError):

        e.merge_ingestion_evidence(
            processing,
            ingestion,
        )


# ==================================================
# UNRESOLVED EXECUTION TESTS
# ==================================================


@pytest.mark.parametrize(
    "status",
    [
        "FAILED",
        "UNCERTAIN",
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
    ],
)
def test_unresolved_execution_states(status):

    snapshot = {
        "jobs": {
            "test-scope": {
                "status": status,
            },
        },
    }

    assert c.collect_unresolved_execution_count(snapshot) == 1


@pytest.mark.parametrize(
    "status",
    [
        "AVAILABLE",
        "COMPLETED",
    ],
)
def test_nonblocking_execution_states(status):

    snapshot = {
        "jobs": {
            "test-scope": {
                "status": status,
            },
        },
    }

    assert c.collect_unresolved_execution_count(snapshot) == 0


def test_missing_execution_snapshot():

    assert c.collect_unresolved_execution_count(None) is None


def test_empty_execution_snapshot():

    assert c.collect_unresolved_execution_count({"jobs": {}}) == 0


def test_multiple_unresolved_executions():

    snapshot = {
        "jobs": {
            "scope-1": {"status": "UNCERTAIN"},
            "scope-2": {"status": "FAILED"},
            "scope-3": {"status": "COMPLETED"},
        },
    }

    assert c.collect_unresolved_execution_count(snapshot) == 2


def test_unknown_execution_state_rejected():

    with pytest.raises(c.DailyReportCollectorError):

        c.collect_unresolved_execution_count(
            {
                "jobs": {
                    "scope": {
                        "status": "UNRECOGNIZED",
                    },
                },
            }
        )


# ==================================================
# MISSING PREFERENCES
# ==================================================


def test_missing_preferences_are_unknown(monkeypatch):

    from notifications.preferences import (
        NotificationPreferenceStore,
    )

    def unavailable(self):

        raise FileNotFoundError("Missing preference database.")

    monkeypatch.setattr(
        NotificationPreferenceStore,
        "snapshot",
        unavailable,
    )

    result = c.collect_notification_preferences()

    assert result == {
        "notifications_enabled": None,
        "resource_monitoring_enabled": None,
        "budget_protection_enabled": None,
        "automatic_resend_enabled": None,
    }


def test_preference_collection(monkeypatch):

    from types import SimpleNamespace

    from notifications.preferences import (
        NotificationPreferenceStore,
    )

    def snapshot(self):

        return SimpleNamespace(
            notifications_enabled=False,
            resource_monitoring_enabled=True,
            budget_protection_enabled=True,
            automatic_resend_enabled=False,
        )

    monkeypatch.setattr(
        NotificationPreferenceStore,
        "snapshot",
        snapshot,
    )

    result = c.collect_notification_preferences()

    assert result == {
        "notifications_enabled": False,
        "resource_monitoring_enabled": True,
        "budget_protection_enabled": True,
        "automatic_resend_enabled": False,
    }


# ==================================================
# OFFLINE REPORT ASSEMBLY
# ==================================================


def test_offline_report_assembly(
    monkeypatch,
    ingestion_case,
    project,
):

    from datetime import datetime, timezone
    from notifications import resource_monitor as rm

    observed_at = datetime.now(timezone.utc)

    monkeypatch.setattr(
        rm,
        "utc_now",
        lambda: observed_at,
    )

    case = ingestion_case

    payload = json.dumps(
        case["ingestion_report"],
        sort_keys=True,
    ).encode("utf-8")

    execution = case["execution_report"]

    execution["checksums"]["report_sha256"] = hashlib.sha256(payload).hexdigest()

    execution.update(
        {
            "date_utc": case["measurement_date"],
            "parameter": "pm25",
            "status": "UNCERTAIN",
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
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
                "databricks_submission": {
                    "status": "UNCERTAIN",
                },
            },
        }
    )

    processing = {
        "quality": {
            "cities_covered": 10,
            "measurements": 100,
            "accepted_measurements": 100,
            "duplicates": 0,
            "invalid_measurements": 0,
            "quarantined": 0,
            "sufficient_coverage": 10,
            "verified_objects": None,
        },
        "cities": {
            city: {
                "average": 50.0,
                "coverage": 95.0,
                "measurement_count": 10,
                "coverage_sufficient": True,
            }
            for city in report.CITIES
        },
    }

    monkeypatch.setattr(
        c,
        "collect_processing_evidence",
        lambda **kwargs: {
            "processing": processing,
            "live_manifest": case["live_manifest"],
            "extraction_manifest": (case["extraction_manifest"]),
        },
    )

    monkeypatch.setattr(
        c,
        "read_json_artifact",
        lambda *args, **kwargs: execution,
    )

    monkeypatch.setattr(
        c,
        "read_artifact",
        lambda *args, **kwargs: payload,
    )

    monkeypatch.setattr(
        c,
        "collect_budget_snapshots",
        lambda **kwargs: {
            "openaq_snapshot": None,
            "supabase_snapshot": None,
            "databricks_snapshot": None,
            "observed_at_utc": observed_at.isoformat(),
            "collection_status": {
                "openaq_snapshot": "UNAVAILABLE",
                "supabase_snapshot": "UNAVAILABLE",
                "databricks_snapshot": "UNAVAILABLE",
            },
        },
    )

    monkeypatch.setattr(
        c,
        "collect_notification_preferences",
        lambda: {
            "notifications_enabled": None,
            "resource_monitoring_enabled": None,
            "budget_protection_enabled": None,
            "automatic_resend_enabled": None,
        },
    )

    result = c.collect_daily_report(
        measurement_date=case["measurement_date"],
        daily_manifest_path=Path("unused-daily.json"),
        execution_report_path=Path("unused-execution.json"),
        project_root=project,
    )

    assert result["live_delivery_ready"] is False

    assert result["delivery_attempted"] is False

    evidence = result["evidence"]

    assert evidence["quality"]["verified_objects"] == 10

    assert evidence["quality"]["measurements"] == 100

    assert evidence["pipeline"]["status"] == "UNCERTAIN"

    expected_budget_keys = {
        "telegram_requests",
        "github_actions_requests",
        "supabase_management_requests",
        "supabase_catalog_requests",
        "supabase_usage_requests",
    }

    for period in ("daily_budgets", "monthly_budgets"):
        assert set(evidence[period]) == expected_budget_keys
        assert all(
            value is None
            for value in evidence[period].values()
        )

    expected_supabase = set(
        rm.PROVIDER_METRICS[rm.Provider.SUPABASE]
    )

    expected_other = {
        name
        for provider, names in rm.PROVIDER_METRICS.items()
        if provider is not rm.Provider.SUPABASE
        for name in names
    }

    assert set(evidence["supabase_resources"]) == expected_supabase
    assert set(evidence["other_resources"]) == expected_other

    assert all(
        value is None
        for value in evidence["supabase_resources"].values()
    )

    assert all(
        value is None
        for value in evidence["other_resources"].values()
    )

    assert evidence["provider_billing_verified"] is False
    assert evidence["safety"]["pipeline_paused"] is None

    assert evidence["safety"]["unresolved_executions"] is None

    assert result["messages"]

    combined = "\n".join(result["messages"])

    assert "Verified raw objects: 10" in combined

    assert "OpenAQ requests: Unknown" in combined

    assert r"\n" not in combined

    assert all(
        0 < report.message_units(message) <= report.MAX_MESSAGE_UNITS
        for message in result["messages"]
    )


def test_live_report_delivery_disabled():

    assert c.LIVE_REPORT_DELIVERY_READY is False
