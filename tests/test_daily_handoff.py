"""Offline security tests for the daily Databricks handoff."""

import copy
import json
import socket
import subprocess

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest

from databricks_integration import daily_handoff as h

from supabase_integration import daily_ingestion as p
from supabase_integration import daily_ingestion_ledger as l
from supabase_integration import daily_transport as t
from supabase_integration import daily_ingestion_recovery as r

from tests.test_daily_transport_advanced import (
    environment,
    execute,
    snapshot,
)

from tests.test_daily_report_recovery import (
    report_path,
    fingerprint,
    assert_no_additional_requests,
)

# ============================================================
# NETWORK PROTECTION
# ============================================================


@pytest.fixture(autouse=True)
def prohibit_external_operations(monkeypatch):
    """Prevent real network connections and CLI execution."""

    network_guard = Mock(side_effect=AssertionError("Network access prohibited."))

    process_guard = Mock(side_effect=AssertionError("External process prohibited."))

    monkeypatch.setattr(
        socket.socket,
        "connect",
        network_guard,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        network_guard,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        network_guard,
    )

    monkeypatch.setattr(
        subprocess,
        "Popen",
        process_guard,
    )

    monkeypatch.delenv(
        h.AUTHORIZATION_ENV,
        raising=False,
    )

    return network_guard, process_guard


# ============================================================
# REUSABLE COMPLETION FIXTURES
# ============================================================


@pytest.fixture
def successful_batch(environment, monkeypatch, tmp_path):
    """Generate a real completed ledger and original report."""

    env = environment

    result = execute(env)

    assert result["status"] == "success"

    assert result["databricks_ingestion_eligible"] is True

    assert_no_additional_requests(env)

    ledger_path = env["ledger"]().path

    monkeypatch.setattr(
        h,
        "LEDGER_RELATIVE_PATH",
        ledger_path.relative_to(tmp_path),
    )

    monkeypatch.setattr(
        h,
        "REPORT_DIRECTORY",
        t.REPORT_DIR.relative_to(tmp_path),
    )

    # The existing transport fixture accepts only a manifest
    # argument. Adapt it to the handoff's project_root argument.
    monkeypatch.setattr(
        h.planner,
        "prepare_daily_batch",
        lambda manifest, *, project_root: (
            copy.deepcopy(env["plan"]),
            tuple(env["prepared"]),
        ),
    )

    monkeypatch.setenv(
        h.AUTHORIZATION_ENV,
        "true",
    )

    env["root"] = tmp_path
    env["checksum"] = p.plan_sha256(env["plan"])
    env["report_path"] = report_path(env)
    env["ledger_path"] = ledger_path

    return env


def handoff(
    env,
    *,
    authorized=True,
    checksum=None,
    project_root=None,
):
    """Invoke the handoff using isolated test artifacts."""

    return h.prepare_daily_handoff(
        "offline-manifest.json",
        expected_plan_sha256=(env["checksum"] if checksum is None else checksum),
        authorized=authorized,
        project_root=(env["root"] if project_root is None else project_root),
    )


def read_report(env):
    return json.loads(env["report_path"].read_text(encoding="utf-8"))


def write_report(env, report):
    env["report_path"].write_text(
        json.dumps(report, ensure_ascii=False),
        encoding="utf-8",
    )


def assert_no_external_operations(guards):
    for guard in guards:
        guard.assert_not_called()


# ============================================================
# AUTHORIZATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "authorized, environment_value",
    [
        (False, None),
        (False, "true"),
        (True, None),
        (True, "false"),
        (True, "TRUE"),
        (True, "1"),
        (True, " true"),
        (True, "true "),
        (True, ""),
        (1, "true"),
        ("true", "true"),
        (None, "true"),
    ],
)
def test_invalid_authorization(
    monkeypatch,
    authorized,
    environment_value,
):
    if environment_value is not None:
        monkeypatch.setenv(
            h.AUTHORIZATION_ENV,
            environment_value,
        )

    with pytest.raises(h.DailyHandoffError):
        h.authorize(authorized)


def test_valid_authorization(monkeypatch):
    monkeypatch.setenv(h.AUTHORIZATION_ENV, "true")

    h.authorize(True)


def test_authorization_checked_before_planner(monkeypatch):
    planner = Mock(
        side_effect=AssertionError("Planner must not run without authorization.")
    )

    monkeypatch.setattr(
        h.planner,
        "prepare_daily_batch",
        planner,
    )

    with pytest.raises(h.DailyHandoffError):
        h.prepare_daily_handoff(
            "offline-manifest.json",
            expected_plan_sha256="a" * 64,
            authorized=False,
        )

    planner.assert_not_called()


# ============================================================
# CHECKSUM TESTS
# ============================================================


@pytest.mark.parametrize(
    "checksum",
    [
        None,
        "",
        "a" * 63,
        "a" * 65,
        "A" * 64,
        "g" * 64,
        " " + "a" * 64,
        "a" * 64 + "\n",
        123,
        True,
        b"a" * 64,
    ],
)
def test_invalid_checksum(checksum):
    with pytest.raises(h.DailyHandoffError):
        h.validate_checksum(checksum)


def test_valid_checksum():
    assert h.validate_checksum("a" * 64) == "a" * 64


def test_wrong_expected_checksum(successful_batch):
    env = successful_batch

    wrong = ("0" if env["checksum"][0] != "0" else "1") + env["checksum"][1:]

    with pytest.raises(
        h.DailyHandoffError,
        match="checksum mismatch",
    ):
        handoff(env, checksum=wrong)

    assert_no_additional_requests(env)


# ============================================================
# TIMESTAMP TESTS
# ============================================================


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        123,
        True,
        "not-a-timestamp",
        "2026-12-29",
        "2026-12-29T12:00:00",
        "2026-12-29T12:00:00+05:30",
        "2026-12-29T12:00:00-04:00",
        "2026-13-29T12:00:00Z",
    ],
)
def test_invalid_timestamp(value):
    with pytest.raises(h.DailyHandoffError):
        h.parse_utc_timestamp(value)


@pytest.mark.parametrize(
    "value",
    [
        "2026-12-29T12:00:00Z",
        "2026-12-29T12:00:00+00:00",
        "2026-12-29T12:00:00.123456+00:00",
    ],
)
def test_valid_timestamp(value):
    result = h.parse_utc_timestamp(value)

    assert result.utcoffset() == timedelta(0)


# ============================================================
# SUCCESSFUL HANDOFF
# ============================================================


def test_successful_handoff(
    successful_batch,
    prohibit_external_operations,
):
    env = successful_batch

    before_ledger = fingerprint(env["ledger_path"])
    before_report = fingerprint(env["report_path"])
    before_snapshot = snapshot(env)

    result = handoff(env)

    assert result["schema_version"] == 1
    assert result["status"] == "validated"

    assert result["execution_mode"] == "offline_databricks_handoff"

    assert result["job_id"] == h.JOB_ID
    assert result["auth_profile"] == h.AUTH_PROFILE

    assert result["date_scope"] == env["plan"]["date_scope"]

    assert result["measurement_date_utc"] == env["plan"]["measurement_date_utc"]

    assert result["plan_sha256"] == env["checksum"]

    assert result["report_sha256"] == before_report["sha256"]

    assert result["verified_object_count"] == 10

    assert result["total_measurements"] == env["plan"]["total_measurements"]

    assert result["cloud_requests_made"] == 0

    assert result["automatic_retry_enabled"] is False
    assert result["job_submission_authorized"] is False
    assert result["production_enabled"] is False

    assert fingerprint(env["ledger_path"]) == before_ledger
    assert fingerprint(env["report_path"]) == before_report
    assert snapshot(env) == before_snapshot

    assert_no_additional_requests(env)

    assert_no_external_operations(prohibit_external_operations)


def test_handoff_is_deterministic(successful_batch):
    first = handoff(successful_batch)
    second = handoff(successful_batch)

    assert first == second

    assert_no_additional_requests(successful_batch)


def test_job_request_contract(successful_batch):
    env = successful_batch

    result = handoff(env)
    request = result["request"]

    assert set(request) == {
        "job_id",
        "idempotency_token",
        "job_parameters",
    }

    assert request["job_id"] == h.JOB_ID

    assert request["idempotency_token"] == env["checksum"]
    assert len(request["idempotency_token"]) == 64

    parameters = request["job_parameters"]

    assert set(parameters) == {
        "measurement_date_utc",
        "date_scope",
        "plan_sha256",
        "daily_ingestion_plan",
    }

    assert parameters["daily_ingestion_plan"] == p.canonical(env["plan"]).decode(
        "utf-8"
    )

    assert json.loads(parameters["daily_ingestion_plan"]) == env["plan"]

    assert parameters["plan_sha256"] == env["checksum"]

    payload = p.canonical(request)

    assert result["request_size_bytes"] == len(payload)
    assert result["request_sha256"] == p.sha256(payload)

    assert len(payload) <= h.MAX_REQUEST_BYTES

    for value in parameters.values():
        assert len(value.encode("utf-8")) <= h.MAX_PARAMETER_BYTES


# ============================================================
# LEDGER VALIDATION TESTS
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        "AVAILABLE",
        "IN_PROGRESS",
        "FAILED",
        "UNKNOWN",
        None,
    ],
)
def test_incomplete_batch_rejected(successful_batch, status):
    env = successful_batch

    evidence = snapshot(env)

    evidence["batches"][env["plan"]["date_scope"]]["status"] = status

    with pytest.raises(h.DailyHandoffError):
        h.validate_ledger_snapshot(
            evidence,
            env["plan"],
            env["checksum"],
        )


@pytest.mark.parametrize(
    "status",
    [
        "IN_PROGRESS",
        "FAILED",
        "UNKNOWN",
    ],
)
def test_unresolved_other_batch_rejected(
    successful_batch,
    status,
):
    env = successful_batch

    evidence = snapshot(env)

    evidence["batches"]["synthetic-other-batch"] = {
        "status": status,
    }

    with pytest.raises(h.DailyHandoffError):
        h.validate_ledger_snapshot(
            evidence,
            env["plan"],
            env["checksum"],
        )


def test_missing_batch_rejected(successful_batch):
    env = successful_batch

    evidence = snapshot(env)

    evidence["batches"].clear()

    with pytest.raises(h.DailyHandoffError):
        h.validate_ledger_snapshot(
            evidence,
            env["plan"],
            env["checksum"],
        )


def test_automatic_resume_rejected(successful_batch):
    env = successful_batch

    evidence = snapshot(env)

    evidence["automatic_resume_enabled"] = True

    with pytest.raises(h.DailyHandoffError):
        h.validate_ledger_snapshot(
            evidence,
            env["plan"],
            env["checksum"],
        )


@pytest.mark.parametrize(
    "field, value",
    [
        ("plan_sha256", "0" * 64),
        ("owner", None),
        ("owner", "invalid"),
        ("owner", "A" * 32),
        ("created", "invalid"),
        ("object_states", None),
    ],
)
def test_invalid_batch_fields(
    successful_batch,
    field,
    value,
):
    env = successful_batch

    evidence = snapshot(env)

    batch = evidence["batches"][env["plan"]["date_scope"]]

    batch[field] = value

    with pytest.raises(h.DailyHandoffError):
        h.validate_ledger_snapshot(
            evidence,
            env["plan"],
            env["checksum"],
        )


# ============================================================
# OBJECT INVENTORY TESTS
# ============================================================


@pytest.mark.parametrize(
    "mutation",
    [
        "missing",
        "additional",
        "available",
        "put_reserved",
        "put_confirmed",
        "get_reserved",
        "unknown",
    ],
)
def test_invalid_object_inventory(
    successful_batch,
    mutation,
):
    env = successful_batch

    evidence = snapshot(env)

    states = evidence["batches"][env["plan"]["date_scope"]]["object_states"]

    key = next(iter(states))

    if mutation == "missing":
        states.pop(key)

    elif mutation == "additional":
        states["unexpected-object"] = "VERIFIED"

    else:
        states[key] = mutation.upper()

    with pytest.raises(h.DailyHandoffError):
        h.validate_ledger_snapshot(
            evidence,
            env["plan"],
            env["checksum"],
        )


def test_duplicate_plan_object_keys(successful_batch):
    env = successful_batch

    plan = copy.deepcopy(env["plan"])

    plan["objects"][1]["key"] = plan["objects"][0]["key"]

    batch = snapshot(env)["batches"][env["plan"]["date_scope"]]

    with pytest.raises(
        h.DailyHandoffError,
        match="Duplicate object keys",
    ):
        h.validate_batch_state(
            batch,
            plan,
            env["checksum"],
        )


# ============================================================
# EXECUTION REPORT VALIDATION
# ============================================================


@pytest.mark.parametrize(
    "field, value",
    [
        ("schema_version", 2),
        ("schema_version", True),
        ("schema_version", "1"),
        ("status", "failed"),
        ("status", "uncertain"),
        ("failure_code", "SIMULATED_FAILURE"),
        ("databricks_ingestion_eligible", False),
        ("databricks_ingestion_eligible", 1),
        ("automatic_retry_enabled", True),
        ("automatic_retry_enabled", 0),
        ("production_enabled", True),
        ("execution_mode", "reconstructed_completed_ledger_evidence"),
        ("date_scope", "pm25:1900-01-01"),
        ("extraction_run_id", "invalid"),
        ("live_run_id", "invalid"),
        ("plan_sha256", "0" * 64),
        ("started_at_utc", None),
        ("completed_at_utc", None),
        ("ledger", None),
    ],
)
def test_invalid_execution_report(
    successful_batch,
    field,
    value,
):
    env = successful_batch

    report = read_report(env)

    report[field] = value

    write_report(env, report)

    with pytest.raises(h.DailyHandoffError):
        handoff(env)

    assert_no_additional_requests(env)


@pytest.mark.parametrize(
    "field",
    sorted(h.EXPECTED_REPORT_FIELDS),
)
def test_missing_report_field(successful_batch, field):
    env = successful_batch

    report = read_report(env)

    report.pop(field)

    write_report(env, report)

    with pytest.raises(
        h.DailyHandoffError,
        match="report schema",
    ):
        handoff(env)


def test_additional_report_field(successful_batch):
    env = successful_batch

    report = read_report(env)

    report["unexpected_field"] = True

    write_report(env, report)

    with pytest.raises(
        h.DailyHandoffError,
        match="report schema",
    ):
        handoff(env)


def test_report_owner_mismatch(successful_batch):
    env = successful_batch

    report = read_report(env)

    batch = report["ledger"]["batches"][env["plan"]["date_scope"]]

    batch["owner"] = "0" * 32 if batch["owner"] != "0" * 32 else "1" * 32

    write_report(env, report)

    with pytest.raises(
        h.DailyHandoffError,
        match="evidence differ",
    ):
        handoff(env)


def test_future_report_completion(successful_batch):
    env = successful_batch

    report = read_report(env)

    report["completed_at_utc"] = (
        datetime.now(timezone.utc) + timedelta(days=1)
    ).isoformat()

    write_report(env, report)

    with pytest.raises(
        h.DailyHandoffError,
        match="chronology",
    ):
        handoff(env)


def test_report_completion_before_start(successful_batch):
    env = successful_batch

    report = read_report(env)

    started = datetime.fromisoformat(report["started_at_utc"])

    report["completed_at_utc"] = (started - timedelta(seconds=1)).isoformat()

    write_report(env, report)

    with pytest.raises(
        h.DailyHandoffError,
        match="chronology",
    ):
        handoff(env)


def test_report_predates_registration(successful_batch):
    env = successful_batch

    report = read_report(env)

    batch = snapshot(env)["batches"][env["plan"]["date_scope"]]

    created = datetime.fromisoformat(batch["created"])

    report["completed_at_utc"] = (created - timedelta(seconds=1)).isoformat()

    report["started_at_utc"] = (created - timedelta(seconds=2)).isoformat()

    write_report(env, report)

    with pytest.raises(
        h.DailyHandoffError,
        match="predates ledger registration",
    ):
        handoff(env)


def test_missing_original_report(successful_batch):
    env = successful_batch

    env["report_path"].unlink()

    with pytest.raises(FileNotFoundError):
        handoff(env)

    assert_no_additional_requests(env)


def test_actual_reconstructed_report_rejected(
    successful_batch,
    monkeypatch,
):
    env = successful_batch

    env["report_path"].unlink()

    # Recovery uses its own module-level authorization and
    # planner configuration. Restore the existing fixture
    # interface while reconstructing the report.
    with monkeypatch.context() as patch:
        patch.setattr(
            p,
            "prepare_daily_batch",
            lambda manifest, **kwargs: (
                env["plan"],
                tuple(env["prepared"]),
            ),
        )

        recovered = r.recover_completed_report(
            "offline-manifest.json",
            expected_plan_sha256=env["checksum"],
            authorized=True,
            ledger_path=env["ledger_path"],
        )

    assert recovered["status"] == "success"
    assert recovered["databricks_ingestion_eligible"] is False

    with pytest.raises(h.DailyHandoffError):
        handoff(env)

    assert_no_additional_requests(env)


# ============================================================
# JSON AND FILESYSTEM SAFETY
# ============================================================


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b"{invalid-json",
        b"[]",
        b'{"status":"success","status":"failed"}',
        b'{"value":NaN}',
        b'{"value":Infinity}',
        b'{"value":-Infinity}',
    ],
)
def test_invalid_report_json(successful_batch, content):
    env = successful_batch

    env["report_path"].write_bytes(content)

    with pytest.raises(
        (
            p.DailyIngestionError,
            json.JSONDecodeError,
        )
    ):
        handoff(env)


def test_oversized_report(successful_batch, monkeypatch):
    env = successful_batch

    monkeypatch.setattr(h, "MAX_REPORT_BYTES", 10)

    with pytest.raises(p.DailyIngestionError):
        handoff(env)


def test_symlink_report_rejected(successful_batch):
    env = successful_batch

    path = env["report_path"]

    target = path.with_name("original-report.json")

    path.rename(target)
    path.symlink_to(target)

    with pytest.raises(
        (
            OSError,
            p.DailyIngestionError,
            h.DailyHandoffError,
        )
    ):
        handoff(env)


def test_symlink_ledger_rejected(successful_batch):
    env = successful_batch

    path = env["ledger_path"]

    target = path.with_name("original-ledger.sqlite3")

    path.rename(target)
    path.symlink_to(target)

    with pytest.raises(
        h.DailyHandoffError,
        match="Unsafe persistent ledger path",
    ):
        handoff(env)


def test_missing_ledger_rejected(successful_batch):
    env = successful_batch

    env["ledger_path"].unlink()

    with pytest.raises(
        (
            l.DailyLedgerError,
            OSError,
        )
    ):
        handoff(env)


def test_symlink_project_root_rejected(successful_batch):
    env = successful_batch

    link = env["root"] / "linked-project"

    link.symlink_to(env["root"], target_is_directory=True)

    with pytest.raises(
        h.DailyHandoffError,
        match="Unsafe project root",
    ):
        handoff(env, project_root=link)


# ============================================================
# PLAN SAFETY
# ============================================================


@pytest.mark.parametrize(
    "historical_date",
    sorted(p.HISTORICAL_PILOT_DATES),
)
def test_historical_date_rejected(
    successful_batch,
    monkeypatch,
    historical_date,
):
    env = successful_batch

    plan = copy.deepcopy(env["plan"])

    plan["measurement_date_utc"] = historical_date
    plan["date_scope"] = f"pm25:{historical_date}"
    plan["historical_pilot_date"] = True

    # Isolate the handoff's independent historical-date gate.
    # The real ledger validator also rejects historical plans.
    monkeypatch.setattr(
        h,
        "validate_plan",
        lambda value: value,
    )

    monkeypatch.setattr(
        h.planner,
        "prepare_daily_batch",
        lambda manifest, *, project_root: (
            plan,
            tuple(env["prepared"]),
        ),
    )

    with pytest.raises(
        h.DailyHandoffError,
        match="Historical pilot batches",
    ):
        handoff(
            env,
            checksum=p.plan_sha256(plan),
        )


@pytest.mark.parametrize(
    "field",
    [
        "execution_authorized",
        "production_enabled",
    ],
)
def test_unexpected_plan_authorization(
    successful_batch,
    monkeypatch,
    field,
):
    env = successful_batch

    plan = copy.deepcopy(env["plan"])

    plan[field] = True

    # Exercise the independent handoff authorization gate.
    monkeypatch.setattr(
        h,
        "validate_plan",
        lambda value: value,
    )

    monkeypatch.setattr(
        h.planner,
        "prepare_daily_batch",
        lambda manifest, *, project_root: (
            plan,
            tuple(env["prepared"]),
        ),
    )

    with pytest.raises(
        h.DailyHandoffError,
        match="Unexpected ingestion plan authorization",
    ):
        handoff(
            env,
            checksum=p.plan_sha256(plan),
        )


# ============================================================
# REQUEST SIZE AND INTEGRITY TESTS
# ============================================================


def test_parameter_size_limit(
    successful_batch,
    monkeypatch,
):
    env = successful_batch

    monkeypatch.setattr(
        h,
        "MAX_PARAMETER_BYTES",
        32,
    )

    with pytest.raises(
        h.DailyHandoffError,
        match="parameter exceeds",
    ):
        handoff(env)


def test_request_size_limit(
    successful_batch,
    monkeypatch,
):
    env = successful_batch

    monkeypatch.setattr(
        h,
        "MAX_REQUEST_BYTES",
        100,
    )

    with pytest.raises(
        h.DailyHandoffError,
        match="request exceeds",
    ):
        handoff(env)


def test_request_checksum_mismatch(successful_batch):
    env = successful_batch

    plan = copy.deepcopy(env["plan"])

    plan["total_measurements"] += 1

    with pytest.raises(
        h.DailyHandoffError,
        match="checksum mismatch",
    ):
        h.build_job_request(
            plan,
            env["checksum"],
        )


def test_authorization_revoked_during_preparation(
    successful_batch,
    monkeypatch,
):
    env = successful_batch

    original_builder = h.build_job_request

    def revoke_authorization(plan, checksum):
        result = original_builder(plan, checksum)

        monkeypatch.delenv(
            h.AUTHORIZATION_ENV,
            raising=False,
        )

        return result

    monkeypatch.setattr(
        h,
        "build_job_request",
        revoke_authorization,
    )

    with pytest.raises(
        h.DailyHandoffError,
        match="environment authorization required",
    ):
        handoff(env)

    assert_no_additional_requests(env)
