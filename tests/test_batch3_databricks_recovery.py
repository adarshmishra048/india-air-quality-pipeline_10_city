"""Batch 3: offline recovery checks against isolated temporary ledgers."""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock

import pytest

from databricks_integration import job_ledger as j
from databricks_integration import job_transport as t

# Reuse the project's existing mocked submission/monitor setup.
from tests.test_databricks_job_monitor import clock, execution
from tests.test_databricks_job_transport import (
    prohibit_real_execution,
    authorized,
    submission_environment,
)
from tests.test_daily_transport_advanced import environment
from tests.test_daily_handoff import successful_batch
from tests.test_databricks_job_ledger import evidence, RUN_ID


@pytest.fixture
def recovery_case(execution, tmp_path, monkeypatch, request):
    # Obtain a validated, synthetic original request from the existing
    # execution fixture. Never read or modify the project's production DB.
    source = execution["submission"]
    scope = source.date_scope
    with j.transaction(Path(execution["ledger_path"])) as db:
        jobs, _ = j.read_state(db)
        original = jobs[scope]
        row = db.execute(
            "SELECT scope, request_json, request_sha256, report_sha256, "
            "plan_sha256, created FROM jobs WHERE scope = ?", (scope,)
        ).fetchone()

    now = datetime.now(timezone.utc).replace(
        hour=12, minute=0, second=0, microsecond=0
    )
    if getattr(request, "param", None) == "same_month":
        now = now.replace(day=15)

    old = now - timedelta(days=1)
    instants = [old]
    monkeypatch.setattr(j, "now", lambda: instants[0].isoformat(timespec="microseconds"))

    root = tmp_path / "batch3-isolated"
    path = root / "data" / "metadata" / "databricks_job_ledger" / "usage.sqlite3"
    path.parent.mkdir(parents=True, mode=0o700)
    j.initialize_job_ledger(path, authorized=True)

    with j.transaction(path, write=True) as db:
        db.execute(
            "INSERT INTO jobs (scope, request_json, request_sha256, "
            "report_sha256, plan_sha256, created) VALUES (?, ?, ?, ?, ?, ?)",
            (*row[:5], j.now()),
        )
        j.read_state(db)

    original_owner = j.DatabricksJobLedger(path)
    original_owner.reserve_submission(
        scope, expected_request_sha256=original["request_sha256"],
        authorized=True,
    )
    original_owner.mark_uncertain(authorized=True)
    before = original_owner.snapshot()
    instants[0] = now

    approvals = {
        "expected_plan_sha256": original["plan_sha256"],
        "expected_request_sha256": original["request_sha256"],
        "expected_report_sha256": original["report_sha256"],
    }

    request = original["request"]
    plan = t.p.parse_json(
        request["job_parameters"]["daily_ingestion_plan"].encode(),
        "synthetic recovery plan",
    )
    payload = t.p.canonical(request)
    handoff = {
        "schema_version": 1,
        "status": "validated",
        "execution_mode": "offline_databricks_handoff",
        "auth_profile": t.h.AUTH_PROFILE,
        "job_id": t.h.JOB_ID,
        "cloud_requests_made": 0,
        "automatic_retry_enabled": False,
        "job_submission_authorized": False,
        "production_enabled": False,
        "verified_object_count": t.h.EXPECTED_OBJECT_COUNT,
        "request": request,
        "request_size_bytes": len(payload),
        "request_sha256": original["request_sha256"],
        "report_sha256": original["report_sha256"],
        "plan_sha256": original["plan_sha256"],
        "report_path": str(
            t.h.REPORT_DIRECTORY / f"{plan['measurement_date_utc']}.json"
        ),
        **{key: plan[key] for key in (
            "date_scope", "measurement_date_utc", "extraction_run_id",
            "live_run_id", "total_measurements",
        )},
    }
    j.validate_handoff(handoff)

    return {
        "scope": scope, "root": root, "path": path, "before": before,
        "old_owner": original_owner, "approvals": approvals,
        "request": request, "handoff": handoff, "clock": instants,
        "old": old, "now": now,
    }


def reserve(case, **overrides):
    ledger = j.DatabricksJobLedger(case["path"])
    args = {**case["approvals"], "authorized": True, **overrides}
    request = ledger.reserve_recovery(case["scope"], **args)
    return ledger, request


def test_original_request_and_budget_preserved(recovery_case):
    c = recovery_case
    ledger, request = reserve(c)
    assert t.p.canonical(request) == t.p.canonical(c["request"])
    before = c["before"]["jobs"][c["scope"]]
    after = ledger.snapshot()
    job = after["jobs"][c["scope"]]

    assert job["status"] == "SUBMISSION_RESERVED"
    assert job["submission_attempts"] == 1
    assert job["recovery_attempts"] == 1
    assert job["owner"] != before["owner"]
    assert job["run_id"] is None
    for field in (
        "request_sha256", "plan_sha256", "report_sha256",
        "submission_reserved_at",
        "monitor_attempts", "cancel_attempts",
    ):
        assert job[field] == before[field]

    old_day = c["old"].date().isoformat()
    current_day = c["now"].date().isoformat()
    assert after["usage"][old_day] == [1, 0, 0]
    assert after["usage"][current_day] == [1, 0, 0]
    current_month = c["now"].strftime("%Y-%m")
    expected = 2 if c["old"].strftime("%Y-%m") == current_month else 1
    assert after["usage"][current_month] == [expected, 0, 0]

    with j.transaction(c["path"]) as db:
        kinds = [row[0] for row in db.execute(
            "SELECT kind FROM events ORDER BY seq"
        )]
    assert kinds == ["SUBMISSION_RESERVED", "UNCERTAIN", "RECOVERY_RESERVED"]

    # Old process ownership cannot record a result.
    with pytest.raises(j.JobLedgerError):
        c["old_owner"].confirm_submission(RUN_ID, authorized=True)

    # A second reservation is impossible while the recovery is in flight.
    with pytest.raises(j.JobLedgerError):
        reserve(c)

    ledger.confirm_submission(RUN_ID, authorized=True)
    ledger.reserve_monitor(RUN_ID, authorized=True)
    ledger.complete(RUN_ID, authorized=True)
    completed = ledger.snapshot()["jobs"][c["scope"]]
    assert completed["status"] == "COMPLETED"
    assert completed["run_id"] == RUN_ID
    assert completed["recovery_attempts"] == 1
    with pytest.raises(j.JobLedgerError):
        reserve(c)


@pytest.mark.parametrize("overrides", [
    {"authorized": False},
    {"authorized": 1},
    {"expected_plan_sha256": "0" * 64},
    {"expected_request_sha256": "0" * 64},
    {"expected_report_sha256": "0" * 64},
])
def test_invalid_approvals_do_not_reserve(recovery_case, overrides):
    c = recovery_case
    before = j.DatabricksJobLedger(c["path"]).snapshot()
    with pytest.raises((j.JobLedgerError, t.h.DailyHandoffError)):
        reserve(c, **overrides)
    assert j.DatabricksJobLedger(c["path"]).snapshot() == before


def test_daily_limit_blocks_recovery(recovery_case):
    c = recovery_case
    # Return to the original reservation day, without clock regression.
    c["clock"][0] = c["old"]
    before = j.DatabricksJobLedger(c["path"]).snapshot()
    with pytest.raises(j.JobLedgerError, match="budget exceeded"):
        reserve(c)
    assert j.DatabricksJobLedger(c["path"]).snapshot() == before


@pytest.mark.parametrize("recovery_case", ["same_month"], indirect=True)
def test_monthly_limit_blocks_recovery(recovery_case, monkeypatch):
    c = recovery_case
    assert c["old"].strftime("%Y-%m") == c["now"].strftime("%Y-%m")
    monkeypatch.setattr(j, "MONTHLY_LIMITS", (1, *j.MONTHLY_LIMITS[1:]))
    before = j.DatabricksJobLedger(c["path"]).snapshot()
    with pytest.raises(j.JobLedgerError, match="budget exceeded"):
        reserve(c)
    assert j.DatabricksJobLedger(c["path"]).snapshot() == before


def test_ambiguous_recovery_cannot_be_repeated(recovery_case):
    c = recovery_case
    ledger, _ = reserve(c)
    ledger.mark_uncertain(authorized=True)
    before = ledger.snapshot()
    assert before["jobs"][c["scope"]]["recovery_attempts"] == 1
    with pytest.raises(j.JobLedgerError):
        reserve(c)
    assert ledger.snapshot() == before


def test_known_run_not_eligible(execution):
    source = execution["submission"]
    ledger = j.DatabricksJobLedger(execution["ledger_path"])
    before = ledger.snapshot()
    job = before["jobs"][source.date_scope]
    with pytest.raises(j.JobLedgerError):
        ledger.reserve_recovery(
            source.date_scope,
            expected_plan_sha256=job["plan_sha256"],
            expected_request_sha256=job["request_sha256"],
            expected_report_sha256=job["report_sha256"],
            authorized=True,
        )
    assert ledger.snapshot() == before
    execution["execute"].assert_not_called()


def configure_mock_transport(c, monkeypatch, *, enable_recovery):
    # These test-only patches deliberately prevent all external operations.
    monkeypatch.setattr(t, "authorize", Mock())
    monkeypatch.setattr(t, "require_pipeline_unpaused", Mock())
    monkeypatch.setattr(t, "validate_executable", Mock())
    monkeypatch.setattr(t, "build_environment", Mock(return_value={}))
    monkeypatch.setattr(t, "LIVE_RECOVERY_READY", enable_recovery)
    monkeypatch.setenv(t.RECOVERY_AUTHORIZATION_ENV, "true")
    monkeypatch.setattr(t.h, "prepare_daily_handoff", Mock(return_value=c["handoff"]))
    execute = Mock(return_value=t.p.canonical({"run_id": RUN_ID}))
    monkeypatch.setattr(t, "execute_cli", execute)
    return execute


def recover(c, **extra):
    return t.recover_daily_job(
        None,
        **c["approvals"],
        project_root=c["root"],
        **{"authorized": True, "recovery_authorized": True, **extra},
    )


def test_disabled_transport_never_reserves(recovery_case, monkeypatch):
    c = recovery_case
    execute = configure_mock_transport(c, monkeypatch, enable_recovery=False)
    before = j.DatabricksJobLedger(c["path"]).snapshot()
    with pytest.raises(t.JobTransportError, match="not ready"):
        recover(c)
    execute.assert_not_called()
    assert j.DatabricksJobLedger(c["path"]).snapshot() == before


def test_explicit_recovery_approval_required(recovery_case, monkeypatch):
    c = recovery_case
    execute = configure_mock_transport(c, monkeypatch, enable_recovery=True)
    before = j.DatabricksJobLedger(c["path"]).snapshot()
    with pytest.raises(t.JobTransportError, match="Explicit"):
        recover(c, recovery_authorized=False)
    execute.assert_not_called()
    assert j.DatabricksJobLedger(c["path"]).snapshot() == before


def test_revoked_pause_guard_prevents_reservation(recovery_case, monkeypatch):
    c = recovery_case
    execute = configure_mock_transport(c, monkeypatch, enable_recovery=True)
    monkeypatch.setattr(
        t, "require_pipeline_unpaused", Mock(side_effect=RuntimeError("paused"))
    )
    before = j.DatabricksJobLedger(c["path"]).snapshot()
    with pytest.raises(RuntimeError, match="paused"):
        recover(c)
    execute.assert_not_called()
    assert j.DatabricksJobLedger(c["path"]).snapshot() == before


def test_changed_handoff_consumes_reservation_without_sending(recovery_case, monkeypatch):
    c = recovery_case
    execute = configure_mock_transport(c, monkeypatch, enable_recovery=True)
    changed = {**c["handoff"], "report_sha256": "0" * 64}
    monkeypatch.setattr(
        t.h, "prepare_daily_handoff", Mock(side_effect=[c["handoff"], changed])
    )
    with pytest.raises(t.JobTransportError, match="manual review"):
        recover(c)
    execute.assert_not_called()
    ledger = j.DatabricksJobLedger(c["path"])
    after = ledger.snapshot()
    assert after["jobs"][c["scope"]]["status"] == "UNCERTAIN"
    assert after["jobs"][c["scope"]]["recovery_attempts"] == 1
    with pytest.raises(j.JobLedgerError):
        reserve(c)
    assert ledger.snapshot() == after


@pytest.mark.parametrize("fail", [False, True])
def test_transport_uses_same_command_once(recovery_case, monkeypatch, fail):
    c = recovery_case
    execute = configure_mock_transport(c, monkeypatch, enable_recovery=True)
    ledger = j.DatabricksJobLedger(c["path"])

    def simulated_cli(command, *, authorized):
        assert authorized is True
        job = ledger.snapshot()["jobs"][c["scope"]]
        assert job["status"] == "SUBMISSION_RESERVED"
        assert job["recovery_attempts"] == 1
        assert command == t.build_command(c["request"])
        if fail:
            raise t.JobTransportError("simulated ambiguous response")
        return t.p.canonical({"run_id": RUN_ID})

    execute.side_effect = simulated_cli

    if fail:
        with pytest.raises(t.JobTransportError, match="manual review"):
            recover(c)
        assert ledger.snapshot()["jobs"][c["scope"]]["status"] == "UNCERTAIN"
    else:
        outcome = recover(c)
        assert outcome.run_id == RUN_ID
        assert outcome.status == "SUBMITTED"
        assert ledger.snapshot()["jobs"][c["scope"]]["run_id"] == RUN_ID

    execute.assert_called_once()
    before = ledger.snapshot()
    with pytest.raises(j.JobLedgerError):
        recover(c)
    execute.assert_called_once()
    assert ledger.snapshot() == before
