"""Offline tests for the persistent Databricks job ledger."""

import copy
import os
import sqlite3

from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from databricks_integration import job_ledger as j
from databricks_integration import daily_handoff as h

from supabase_integration import daily_ingestion as p
from supabase_integration import daily_ingestion_ledger as l

from tests.test_daily_transport_advanced import environment

from tests.test_daily_handoff import (
    successful_batch,
    handoff,
    prohibit_external_operations,
)

RUN_ID = 123456789


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "databricks.sqlite3"

    j.initialize_job_ledger(
        path,
        authorized=True,
    )

    return j.DatabricksJobLedger(path)


@pytest.fixture
def evidence(successful_batch):
    return handoff(successful_batch)


@pytest.fixture
def registered(ledger, evidence):
    checksum = ledger.register(
        evidence,
        authorized=True,
    )

    assert checksum == evidence["request_sha256"]

    return ledger, evidence


@pytest.fixture
def reserved(registered):
    ledger, evidence = registered

    request = ledger.reserve_submission(
        evidence["date_scope"],
        expected_request_sha256=evidence["request_sha256"],
        authorized=True,
    )

    assert request == evidence["request"]

    return ledger, evidence


@pytest.fixture
def submitted(reserved):
    ledger, evidence = reserved

    ledger.confirm_submission(
        RUN_ID,
        authorized=True,
    )

    return ledger, evidence


def state(pair):
    ledger, evidence = pair

    return ledger.snapshot()["jobs"][evidence["date_scope"]]


def daily_usage(ledger):
    day = datetime.now(timezone.utc).date().isoformat()

    return ledger.snapshot()["usage"].get(
        day,
        [0, 0, 0],
    )


# ============================================================
# INITIALIZATION
# ============================================================


def test_initialization(ledger):
    snapshot = ledger.snapshot()

    assert snapshot["schema_version"] == 1
    assert snapshot["jobs"] == {}
    assert snapshot["usage"] == {}

    assert snapshot["daily_limits"] == (1, 90, 1)
    assert snapshot["monthly_limits"] == (31, 2790, 31)

    assert snapshot["automatic_retry_enabled"] is False
    assert snapshot["automatic_resume_enabled"] is False

    assert ledger.path.stat().st_mode & 0o777 == 0o600


@pytest.mark.parametrize(
    "authorized",
    [False, None, 1, "true"],
)
def test_initialization_requires_authorization(
    tmp_path,
    authorized,
):
    path = tmp_path / "unauthorized.sqlite3"

    with pytest.raises(j.JobLedgerError):
        j.initialize_job_ledger(
            path,
            authorized=authorized,
        )

    assert not path.exists()


def test_initialization_cannot_overwrite(ledger):
    before = ledger.path.read_bytes()

    with pytest.raises(j.JobLedgerError):
        j.initialize_job_ledger(
            ledger.path,
            authorized=True,
        )

    assert ledger.path.read_bytes() == before


def test_missing_parent_rejected(tmp_path):
    path = tmp_path / "missing" / "ledger.sqlite3"

    with pytest.raises(j.JobLedgerError):
        j.initialize_job_ledger(
            path,
            authorized=True,
        )


def test_missing_ledger_not_created(tmp_path):
    path = tmp_path / "missing.sqlite3"

    with pytest.raises(j.JobLedgerError):
        j.DatabricksJobLedger(path).snapshot()

    assert not path.exists()


# ============================================================
# REQUEST AND HANDOFF VALIDATION
# ============================================================


def test_valid_request(evidence):
    assert j.validate_request(evidence["request"]) == evidence["request"]


def test_valid_handoff(evidence):
    assert j.validate_handoff(evidence) == evidence["request"]


@pytest.mark.parametrize(
    "field, value",
    [
        ("schema_version", True),
        ("schema_version", 2),
        ("status", "failed"),
        ("execution_mode", "live"),
        ("auth_profile", "unexpected"),
        ("job_id", 1),
        ("cloud_requests_made", 1),
        ("cloud_requests_made", False),
        ("automatic_retry_enabled", True),
        ("job_submission_authorized", True),
        ("production_enabled", True),
        ("verified_object_count", 9),
        ("total_measurements", -1),
        ("request_sha256", "0" * 64),
        ("request_size_bytes", 1),
        ("report_path", "/tmp/report.json"),
        ("date_scope", "pm25:1900-01-01"),
        ("measurement_date_utc", "1900-01-01"),
        ("extraction_run_id", "invalid"),
        ("live_run_id", "invalid"),
        ("plan_sha256", "0" * 64),
    ],
)
def test_invalid_handoff(evidence, field, value):
    invalid = copy.deepcopy(evidence)

    invalid[field] = value

    with pytest.raises(j.JobLedgerError):
        j.validate_handoff(invalid)


@pytest.mark.parametrize(
    "field, value",
    [
        ("job_id", 0),
        ("job_id", True),
        ("job_parameters", None),
        ("job_parameters", {}),
    ],
)
def test_invalid_request(evidence, field, value):
    request = copy.deepcopy(evidence["request"])

    request[field] = value

    with pytest.raises(j.JobLedgerError):
        j.validate_request(request)


def test_request_checksum_mismatch(evidence):
    request = copy.deepcopy(evidence["request"])

    request["job_parameters"]["plan_sha256"] = "0" * 64

    with pytest.raises(j.JobLedgerError):
        j.validate_request(request)


def test_noncanonical_plan_rejected(evidence):
    request = copy.deepcopy(evidence["request"])

    request["job_parameters"]["daily_ingestion_plan"] += " "

    with pytest.raises(
        j.JobLedgerError,
        match="not canonical",
    ):
        j.validate_request(request)


@pytest.mark.parametrize(
    "run_id",
    [None, False, True, 0, -1, "123", 1.5, 2**63],
)
def test_invalid_run_id(run_id):
    with pytest.raises(j.JobLedgerError):
        j.validate_run_id(run_id)


@pytest.mark.parametrize(
    "scope",
    [
        None,
        "",
        "pm10:2026-12-01",
        "pm25:2026-13-01",
        "pm25:2026-02-30",
        "pm25:9999-12-31",
        "pm25:2026-12-15",
        "pm25:2026-12-28",
    ],
)
def test_invalid_scope(scope):
    with pytest.raises(j.JobLedgerError):
        j.validate_scope(scope)


# ============================================================
# REGISTRATION
# ============================================================


def test_registration(registered):
    job = state(registered)

    assert job["status"] == "AVAILABLE"
    assert job["owner"] is None
    assert job["run_id"] is None

    assert job["submission_attempts"] == 0
    assert job["monitor_attempts"] == 0
    assert job["cancel_attempts"] == 0

    assert "request" not in job


def test_registration_requires_authorization(
    ledger,
    evidence,
):
    with pytest.raises(j.JobLedgerError):
        ledger.register(evidence)

    assert ledger.snapshot()["jobs"] == {}


def test_duplicate_registration(registered):
    ledger, evidence = registered

    with pytest.raises(
        j.JobLedgerError,
        match="already registered",
    ):
        ledger.register(
            evidence,
            authorized=True,
        )


# ============================================================
# SUBMISSION RESERVATION
# ============================================================


def test_submission_reservation(reserved):
    ledger, evidence = reserved

    job = state(reserved)

    assert job["status"] == "SUBMISSION_RESERVED"
    assert job["submission_attempts"] == 1
    assert job["run_id"] is None

    assert job["owner"] == ledger.owner
    assert ledger.pid == os.getpid()

    assert daily_usage(ledger) == [1, 0, 0]


def test_reservation_requires_authorization(registered):
    ledger, evidence = registered

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_submission(
            evidence["date_scope"],
            expected_request_sha256=evidence["request_sha256"],
        )

    assert state(registered)["status"] == "AVAILABLE"


def test_wrong_request_checksum(registered):
    ledger, evidence = registered

    with pytest.raises(
        j.JobLedgerError,
        match="checksum mismatch",
    ):
        ledger.reserve_submission(
            evidence["date_scope"],
            expected_request_sha256="0" * 64,
            authorized=True,
        )

    assert daily_usage(ledger) == [0, 0, 0]


def test_duplicate_submission_after_restart(reserved):
    ledger, evidence = reserved

    restarted = j.DatabricksJobLedger(ledger.path)

    with pytest.raises(j.JobLedgerError):
        restarted.reserve_submission(
            evidence["date_scope"],
            expected_request_sha256=evidence["request_sha256"],
            authorized=True,
        )

    assert daily_usage(restarted) == [1, 0, 0]


def test_submission_confirmation(submitted):
    job = state(submitted)

    assert job["status"] == "SUBMITTED"
    assert job["run_id"] == RUN_ID
    assert job["submission_attempts"] == 1


def test_duplicate_submission_confirmation(submitted):
    ledger, _ = submitted

    with pytest.raises(j.JobLedgerError):
        ledger.confirm_submission(
            RUN_ID,
            authorized=True,
        )


# ============================================================
# PROCESS OWNERSHIP
# ============================================================


def test_new_instance_cannot_take_over(submitted):
    ledger, _ = submitted

    restarted = j.DatabricksJobLedger(ledger.path)

    with pytest.raises(
        j.JobLedgerError,
        match="does not own",
    ):
        restarted.reserve_monitor(
            RUN_ID,
            authorized=True,
        )


def test_changed_process_id_rejected(
    submitted,
    monkeypatch,
):
    ledger, _ = submitted

    monkeypatch.setattr(
        j.os,
        "getpid",
        lambda: ledger.pid + 1,
    )

    with pytest.raises(
        j.JobLedgerError,
        match="does not own",
    ):
        ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        )


# ============================================================
# MONITORING
# ============================================================


def test_monitor_reservation(submitted):
    ledger, _ = submitted

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    job = state(submitted)

    assert job["status"] == "MONITORING"
    assert job["monitor_pending"] is True
    assert job["monitor_attempts"] == 1

    assert daily_usage(ledger) == [1, 1, 0]


def test_monitor_confirmation(submitted):
    ledger, _ = submitted

    ledger.reserve_monitor(RUN_ID, authorized=True)
    ledger.confirm_monitor(RUN_ID, authorized=True)

    job = state(submitted)

    assert job["monitor_pending"] is False
    assert job["monitor_attempts"] == 1


def test_monitor_confirmation_without_reservation(submitted):
    ledger, _ = submitted

    with pytest.raises(j.JobLedgerError):
        ledger.confirm_monitor(
            RUN_ID,
            authorized=True,
        )


def test_duplicate_pending_monitor_rejected(submitted):
    ledger, _ = submitted

    ledger.reserve_monitor(RUN_ID, authorized=True)

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

    assert daily_usage(ledger) == [1, 1, 0]


def test_wrong_monitor_run_id(submitted):
    ledger, _ = submitted

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_monitor(
            RUN_ID + 1,
            authorized=True,
        )

    assert daily_usage(ledger) == [1, 0, 0]


def test_per_run_monitor_limit(submitted):
    ledger, _ = submitted

    for _ in range(j.MAX_MONITOR_REQUESTS_PER_RUN):
        ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

        ledger.confirm_monitor(
            RUN_ID,
            authorized=True,
        )

    with pytest.raises(
        j.JobLedgerError,
        match="monitoring limit",
    ):
        ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

    assert state(submitted)["monitor_attempts"] == 90

    assert daily_usage(ledger) == [1, 90, 0]


# ============================================================
# CANCELLATION
# ============================================================


def test_cancel_reservation(submitted):
    ledger, _ = submitted

    ledger.reserve_cancel(
        RUN_ID,
        authorized=True,
    )

    job = state(submitted)

    assert job["status"] == "CANCEL_REQUESTED"
    assert job["cancel_pending"] is True
    assert job["cancel_attempts"] == 1

    assert daily_usage(ledger) == [1, 0, 1]


def test_cancel_acknowledgement_is_not_termination(submitted):
    ledger, _ = submitted

    ledger.reserve_cancel(RUN_ID, authorized=True)
    ledger.confirm_cancel(RUN_ID, authorized=True)

    job = state(submitted)

    assert job["status"] == "CANCEL_REQUESTED"
    assert job["cancel_pending"] is False

    assert job["status"] not in j.TERMINAL_STATES


def test_duplicate_cancel_rejected(submitted):
    ledger, _ = submitted

    ledger.reserve_cancel(RUN_ID, authorized=True)
    ledger.confirm_cancel(RUN_ID, authorized=True)

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_cancel(
            RUN_ID,
            authorized=True,
        )

    assert daily_usage(ledger) == [1, 0, 1]


def test_cancel_without_reservation_rejected(submitted):
    ledger, _ = submitted

    with pytest.raises(j.JobLedgerError):
        ledger.confirm_cancel(
            RUN_ID,
            authorized=True,
        )


def test_pending_monitor_blocks_cancel(submitted):
    ledger, _ = submitted

    ledger.reserve_monitor(RUN_ID, authorized=True)

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_cancel(
            RUN_ID,
            authorized=True,
        )


def test_pending_cancel_blocks_monitor(submitted):
    ledger, _ = submitted

    ledger.reserve_cancel(RUN_ID, authorized=True)

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        )


def test_monitor_after_cancel_acknowledgement(submitted):
    ledger, _ = submitted

    ledger.reserve_cancel(RUN_ID, authorized=True)
    ledger.confirm_cancel(RUN_ID, authorized=True)

    ledger.reserve_monitor(RUN_ID, authorized=True)

    job = state(submitted)

    assert job["status"] == "CANCEL_REQUESTED"
    assert job["monitor_pending"] is True


# ============================================================
# TERMINAL STATES
# ============================================================


@pytest.mark.parametrize(
    "method, expected",
    [
        ("complete", "COMPLETED"),
        ("fail", "FAILED"),
    ],
)
def test_terminal_result(submitted, method, expected):
    ledger, _ = submitted

    ledger.reserve_monitor(RUN_ID, authorized=True)

    getattr(ledger, method)(
        RUN_ID,
        authorized=True,
    )

    job = state(submitted)

    assert job["status"] == expected
    assert job["monitor_pending"] is False

    assert daily_usage(ledger) == [1, 1, 0]


@pytest.mark.parametrize("method", ["complete", "fail"])
def test_terminal_result_requires_status_reservation(
    submitted,
    method,
):
    ledger, _ = submitted

    with pytest.raises(j.JobLedgerError):
        getattr(ledger, method)(
            RUN_ID,
            authorized=True,
        )


def test_completed_job_is_immutable(submitted):
    ledger, _ = submitted

    ledger.reserve_monitor(RUN_ID, authorized=True)
    ledger.complete(RUN_ID, authorized=True)

    before = ledger.snapshot()

    with pytest.raises(j.JobLedgerError):
        ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

    assert ledger.snapshot() == before


def test_uncertain_submission(reserved):
    ledger, _ = reserved

    ledger.mark_uncertain(authorized=True)

    job = state(reserved)

    assert job["status"] == "UNCERTAIN"
    assert job["run_id"] is None

    assert daily_usage(ledger) == [1, 0, 0]


def test_uncertain_monitor_preserves_reservation(submitted):
    ledger, _ = submitted

    ledger.reserve_monitor(RUN_ID, authorized=True)

    ledger.mark_uncertain(
        run_id=RUN_ID,
        authorized=True,
    )

    job = state(submitted)

    assert job["status"] == "UNCERTAIN"
    assert job["monitor_pending"] is True

    assert daily_usage(ledger) == [1, 1, 0]


def test_uncertain_cancel_preserves_reservation(submitted):
    ledger, _ = submitted

    ledger.reserve_cancel(RUN_ID, authorized=True)

    ledger.mark_uncertain(
        run_id=RUN_ID,
        authorized=True,
    )

    job = state(submitted)

    assert job["status"] == "UNCERTAIN"
    assert job["cancel_pending"] is True

    assert daily_usage(ledger) == [1, 0, 1]


# ============================================================
# DATABASE SAFETY
# ============================================================


@pytest.mark.parametrize(
    "statement",
    [
        "UPDATE jobs SET created = 'invalid'",
        "DELETE FROM jobs",
        "UPDATE events SET kind = 'invalid'",
        "DELETE FROM events",
        "UPDATE metadata SET version = 99",
        "DELETE FROM metadata",
    ],
)
def test_immutable_database_records(reserved, statement):
    ledger, _ = reserved

    with sqlite3.connect(ledger.path) as db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(statement)


def test_schema_tampering_detected(ledger):
    with sqlite3.connect(ledger.path) as db:
        db.execute("DROP TRIGGER events_no_delete")

    with pytest.raises(
        j.JobLedgerError,
        match="schema",
    ):
        ledger.snapshot()


def test_unexpected_table_detected(ledger):
    with sqlite3.connect(ledger.path) as db:
        db.execute("CREATE TABLE unexpected (id INTEGER)")

    with pytest.raises(j.JobLedgerError):
        ledger.snapshot()


def test_symlink_ledger_rejected(ledger, tmp_path):
    link = tmp_path / "linked.sqlite3"

    link.symlink_to(ledger.path)

    with pytest.raises(j.JobLedgerError):
        j.DatabricksJobLedger(link).snapshot()


def test_hardlink_ledger_rejected(ledger, tmp_path):
    link = tmp_path / "hardlinked.sqlite3"

    os.link(ledger.path, link)

    with pytest.raises(j.JobLedgerError):
        ledger.snapshot()


def test_insecure_permissions_rejected(ledger):
    ledger.path.chmod(0o644)

    with pytest.raises(j.JobLedgerError):
        ledger.snapshot()


def test_symlink_sidecar_rejected(ledger, tmp_path):
    target = tmp_path / "target"

    target.write_text("offline", encoding="utf-8")

    sidecar = ledger.path.with_name(ledger.path.name + "-journal")

    sidecar.symlink_to(target)

    with pytest.raises(j.JobLedgerError):
        ledger.snapshot()


def test_snapshot_is_read_only(reserved):
    ledger, _ = reserved

    before = ledger.path.read_bytes()
    before_mtime = ledger.path.stat().st_mtime_ns

    ledger.snapshot()
    ledger.snapshot()

    assert ledger.path.read_bytes() == before

    assert ledger.path.stat().st_mtime_ns == before_mtime


# ============================================================
# CLOCK PROTECTION
# ============================================================


def test_clock_regression_rejected(reserved, monkeypatch):
    ledger, _ = reserved

    monkeypatch.setattr(
        j,
        "now",
        lambda: "2000-01-01T00:00:00.000000+00:00",
    )

    with pytest.raises(j.JobLedgerError):
        ledger.snapshot()


# ============================================================
# COMPLETE OFFLINE LIFECYCLE
# ============================================================


def test_complete_offline_lifecycle(
    registered,
    prohibit_external_operations,
):
    ledger, evidence = registered

    request = ledger.reserve_submission(
        evidence["date_scope"],
        expected_request_sha256=evidence["request_sha256"],
        authorized=True,
    )

    assert request == evidence["request"]

    ledger.confirm_submission(
        RUN_ID,
        authorized=True,
    )

    for _ in range(3):
        ledger.reserve_monitor(RUN_ID, authorized=True)
        ledger.confirm_monitor(RUN_ID, authorized=True)

    ledger.reserve_monitor(RUN_ID, authorized=True)

    ledger.complete(
        RUN_ID,
        authorized=True,
    )

    job = state(registered)

    assert job["status"] == "COMPLETED"
    assert job["submission_attempts"] == 1
    assert job["monitor_attempts"] == 4
    assert job["cancel_attempts"] == 0

    assert daily_usage(ledger) == [1, 4, 0]

    restarted = j.DatabricksJobLedger(ledger.path)

    assert restarted.snapshot() == ledger.snapshot()

    for guard in prohibit_external_operations:
        guard.assert_not_called()


# ============================================================
# REAL SQLITE TERMINAL OWNERSHIP INTEGRATION
# ============================================================


@pytest.mark.parametrize(
    "terminal_status,transition",
    [
        ("COMPLETED", "complete"),
        ("FAILED", "fail"),
    ],
)
def test_terminal_ownership_persisted_in_real_ledger(
    submitted,
    terminal_status,
    transition,
):
    """Terminal transitions must preserve execution ownership."""

    ledger, evidence = submitted

    scope = evidence["date_scope"]

    original_owner = ledger.owner
    original_scope = ledger.scope
    original_pid = ledger.pid

    assert original_owner is not None
    assert original_scope == scope
    assert original_pid is not None

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    pending = ledger.snapshot()["jobs"][scope]

    assert pending["status"] == "MONITORING"
    assert pending["monitor_pending"] is True
    assert pending["owner"] == original_owner

    usage_before = daily_usage(ledger)

    getattr(ledger, transition)(
        RUN_ID,
        authorized=True,
    )

    terminal = ledger.snapshot()["jobs"][scope]

    # In-memory ownership remains available.
    assert ledger.owner == original_owner
    assert ledger.scope == original_scope
    assert ledger.pid == original_pid

    # Persistent execution identity remains unchanged.
    assert terminal["owner"] == original_owner
    assert terminal["scope"] == scope
    assert terminal["run_id"] == RUN_ID

    # Terminal state and reservation accounting.
    assert terminal["status"] == terminal_status
    assert terminal["submission_attempts"] == 1
    assert terminal["monitor_attempts"] == 1
    assert terminal["cancel_attempts"] == 0

    assert terminal["monitor_pending"] is False
    assert terminal["cancel_pending"] is False

    # Completion does not consume additional budget.
    assert daily_usage(ledger) == usage_before

    # All approved checksums remain bound to the execution.
    for field in (
        "plan_sha256",
        "request_sha256",
        "report_sha256",
    ):
        assert terminal[field] == evidence[field]

    # Reopen the actual SQLite database.
    reopened = j.DatabricksJobLedger(ledger.path)

    persisted = reopened.snapshot()["jobs"][scope]

    assert persisted == terminal

    # Reading persistent ownership does not grant ownership
    # to a newly constructed ledger instance.
    assert reopened.owner is None
    assert reopened.scope is None
    assert reopened.pid is None

    with pytest.raises(j.JobLedgerError):
        reopened._require_owner()


@pytest.mark.parametrize(
    "terminal_status,transition",
    [
        ("COMPLETED", "complete"),
        ("FAILED", "fail"),
    ],
)
def test_retained_owner_cannot_modify_terminal_execution(
    submitted,
    terminal_status,
    transition,
):
    """Retained ownership must not permit terminal mutation."""

    ledger, evidence = submitted

    scope = evidence["date_scope"]

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    getattr(ledger, transition)(
        RUN_ID,
        authorized=True,
    )

    before = ledger.snapshot()

    assert before["jobs"][scope]["status"] == terminal_status

    operations = (
        lambda: ledger.reserve_monitor(
            RUN_ID,
            authorized=True,
        ),
        lambda: ledger.reserve_cancel(
            RUN_ID,
            authorized=True,
        ),
        lambda: ledger.complete(
            RUN_ID,
            authorized=True,
        ),
        lambda: ledger.fail(
            RUN_ID,
            authorized=True,
        ),
        lambda: ledger.mark_uncertain(
            run_id=RUN_ID,
            authorized=True,
        ),
    )

    for operation in operations:

        with pytest.raises(j.JobLedgerError):
            operation()

        # Failed transitions must not alter persistent state
        # or consume additional budget.
        assert ledger.snapshot() == before


def test_uncertain_execution_retains_real_ledger_ownership(
    submitted,
):
    """Uncertainty must preserve ownership and pending evidence."""

    ledger, evidence = submitted

    scope = evidence["date_scope"]
    original_owner = ledger.owner
    original_pid = ledger.pid

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    before = ledger.snapshot()
    usage_before = before["usage"]

    ledger.mark_uncertain(
        run_id=RUN_ID,
        authorized=True,
    )

    after = ledger.snapshot()
    current = after["jobs"][scope]

    assert current["status"] == "UNCERTAIN"

    assert ledger.owner == original_owner
    assert ledger.scope == scope
    assert ledger.pid == original_pid

    assert current["owner"] == original_owner
    assert current["run_id"] == RUN_ID

    # The unresolved monitoring reservation must survive.
    assert current["monitor_pending"] is True
    assert current["cancel_pending"] is False

    assert current["submission_attempts"] == 1
    assert current["monitor_attempts"] == 1
    assert current["cancel_attempts"] == 0

    # No automatic budget refund.
    assert after["usage"] == usage_before

    reopened = j.DatabricksJobLedger(ledger.path)

    assert reopened.snapshot() == after
    assert reopened.owner is None

    # Neither the original owner nor a new instance may
    # automatically resume the uncertain execution.
    for instance in (ledger, reopened):

        with pytest.raises(j.JobLedgerError):
            instance.reserve_monitor(
                RUN_ID,
                authorized=True,
            )

        assert instance.snapshot() == after


@pytest.mark.parametrize(
    "terminal_status,transition",
    [
        ("COMPLETED", "complete"),
        ("FAILED", "fail"),
        ("UNCERTAIN", "mark_uncertain"),
    ],
)
def test_terminal_execution_cannot_be_submitted_again(
    submitted,
    terminal_status,
    transition,
):
    """A terminal date scope cannot receive another submission."""

    ledger, evidence = submitted

    scope = evidence["date_scope"]

    ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    if terminal_status == "UNCERTAIN":

        ledger.mark_uncertain(
            run_id=RUN_ID,
            authorized=True,
        )

    else:

        getattr(ledger, transition)(
            RUN_ID,
            authorized=True,
        )

    before = ledger.snapshot()

    assert before["jobs"][scope]["status"] == terminal_status

    reopened = j.DatabricksJobLedger(ledger.path)

    with pytest.raises(j.JobLedgerError):
        reopened.register(
            evidence,
            authorized=True,
        )

    with pytest.raises(j.JobLedgerError):
        reopened.reserve_submission(
            scope,
            expected_request_sha256=evidence["request_sha256"],
            authorized=True,
        )

    assert reopened.snapshot() == before
