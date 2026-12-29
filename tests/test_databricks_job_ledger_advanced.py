"""Advanced offline concurrency and budget tests."""

import copy
import sqlite3
import threading

from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import pytest

from databricks_integration import job_ledger as j
from databricks_integration import daily_handoff as h
from supabase_integration import daily_ingestion as p

from tests.test_databricks_job_ledger import (
    ledger,
    evidence,
    registered,
    reserved,
    submitted,
    state,
    daily_usage,
    RUN_ID,
)

from tests.test_daily_transport_advanced import environment

from tests.test_daily_handoff import (
    successful_batch,
    prohibit_external_operations,
)

# ============================================================
# HELPERS
# ============================================================


def finish_job(instance, run_id=RUN_ID):
    instance.confirm_submission(
        run_id,
        authorized=True,
    )

    instance.reserve_monitor(
        run_id,
        authorized=True,
    )

    instance.complete(
        run_id,
        authorized=True,
    )


def reserve(instance, handoff):
    return instance.reserve_submission(
        handoff["date_scope"],
        expected_request_sha256=handoff["request_sha256"],
        authorized=True,
    )


def another_handoff(original):
    """Construct a structurally valid synthetic date scope."""

    result = copy.deepcopy(original)

    old_date = original["measurement_date_utc"]

    day = datetime.now(timezone.utc).date() - timedelta(days=2)

    while day.isoformat() == old_date or day.isoformat() in p.HISTORICAL_PILOT_DATES:
        day -= timedelta(days=1)

    new_date = day.isoformat()

    plan = p.parse_json(
        original["request"]["job_parameters"]["daily_ingestion_plan"].encode("utf-8"),
        "Synthetic test plan",
    )

    plan["measurement_date_utc"] = new_date
    plan["date_scope"] = f"pm25:{new_date}"

    for item in plan["objects"]:
        item["key"] = item["key"].replace(
            f"date={old_date}/",
            f"date={new_date}/",
        )

    checksum = p.plan_sha256(plan)

    request = h.build_job_request(plan, checksum)

    payload = p.canonical(request)

    result.update(
        {
            "measurement_date_utc": new_date,
            "date_scope": plan["date_scope"],
            "plan_sha256": checksum,
            "request": request,
            "request_sha256": p.sha256(payload),
            "request_size_bytes": len(payload),
            "report_path": str(h.REPORT_DIRECTORY / f"{new_date}.json"),
        }
    )

    j.validate_handoff(result)

    return result


# ============================================================
# CONCURRENT SUBMISSION PROTECTION
# ============================================================


def test_concurrent_submission_same_date(registered):
    instance, handoff = registered

    barrier = threading.Barrier(2)

    def worker():
        local = j.DatabricksJobLedger(instance.path)

        barrier.wait(timeout=10)

        try:
            reserve(local, handoff)

        except j.JobLedgerError:
            return "blocked"

        return "reserved"

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(worker) for _ in range(2)]

        results = [future.result(timeout=20) for future in futures]

    assert sorted(results) == [
        "blocked",
        "reserved",
    ]

    assert daily_usage(instance) == [1, 0, 0]

    assert state(registered)["status"] == ("SUBMISSION_RESERVED")


def test_concurrent_registration(ledger, evidence):
    barrier = threading.Barrier(2)

    def worker():
        instance = j.DatabricksJobLedger(ledger.path)

        barrier.wait(timeout=10)

        try:
            instance.register(
                evidence,
                authorized=True,
            )

        except j.JobLedgerError:
            return "blocked"

        return "registered"

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [pool.submit(worker) for _ in range(2)]

        results = [future.result(timeout=20) for future in futures]

    assert sorted(results) == [
        "blocked",
        "registered",
    ]

    assert len(ledger.snapshot()["jobs"]) == 1

    assert daily_usage(ledger) == [0, 0, 0]


def test_concurrent_submission_different_dates(
    registered,
):
    instance, first = registered

    second = another_handoff(first)

    instance.register(
        second,
        authorized=True,
    )

    barrier = threading.Barrier(2)

    def worker(handoff):
        local = j.DatabricksJobLedger(instance.path)

        barrier.wait(timeout=10)

        try:
            reserve(local, handoff)

        except j.JobLedgerError:
            return "blocked"

        return "reserved"

    with ThreadPoolExecutor(max_workers=2) as pool:
        futures = [
            pool.submit(worker, first),
            pool.submit(worker, second),
        ]

        results = [future.result(timeout=20) for future in futures]

    assert sorted(results) == [
        "blocked",
        "reserved",
    ]

    statuses = sorted(job["status"] for job in instance.snapshot()["jobs"].values())

    assert statuses == [
        "AVAILABLE",
        "SUBMISSION_RESERVED",
    ]

    assert daily_usage(instance) == [1, 0, 0]


# ============================================================
# CROSS-DATE EXECUTION BLOCKING
# ============================================================


@pytest.mark.parametrize(
    "status",
    [
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "FAILED",
        "UNCERTAIN",
    ],
)
def test_unresolved_job_blocks_another_date(
    reserved,
    status,
):
    instance, first = reserved

    second = another_handoff(first)

    if status in {
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "FAILED",
    }:
        instance.confirm_submission(
            RUN_ID,
            authorized=True,
        )

    if status in {"MONITORING", "FAILED"}:
        instance.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

    if status == "FAILED":
        instance.fail(
            RUN_ID,
            authorized=True,
        )

    if status == "CANCEL_REQUESTED":
        instance.reserve_cancel(
            RUN_ID,
            authorized=True,
        )

    if status == "UNCERTAIN":
        instance.mark_uncertain(
            authorized=True,
        )

    assert state(reserved)["status"] == status

    before = instance.snapshot()

    with pytest.raises(
        j.JobLedgerError,
        match="Unresolved execution",
    ):
        instance.register(
            second,
            authorized=True,
        )

    assert instance.snapshot() == before


def test_completed_job_allows_registration(reserved):
    instance, first = reserved

    finish_job(instance)

    second = another_handoff(first)

    instance.register(
        second,
        authorized=True,
    )

    jobs = instance.snapshot()["jobs"]

    assert jobs[first["date_scope"]]["status"] == ("COMPLETED")

    assert jobs[second["date_scope"]]["status"] == ("AVAILABLE")


# ============================================================
# DAILY SUBMISSION BUDGET
# ============================================================


def test_daily_submission_budget_exhaustion(reserved):
    instance, first = reserved

    finish_job(instance)

    second = another_handoff(first)

    instance.register(
        second,
        authorized=True,
    )

    restarted = j.DatabricksJobLedger(instance.path)

    before = restarted.snapshot()

    with pytest.raises(
        j.JobLedgerError,
        match="budget exceeded",
    ):
        reserve(restarted, second)

    assert restarted.snapshot() == before

    assert restarted.owner is None

    assert daily_usage(restarted) == [1, 1, 0]


# ============================================================
# DAILY AND MONTHLY BUDGET ACCOUNTING
# ============================================================


@pytest.mark.parametrize("category", [0, 1, 2])
def test_daily_budget_boundary(category):
    instant = datetime(
        2026,
        12,
        29,
        12,
        0,
        tzinfo=timezone.utc,
    )

    usage = {}

    limit = j.DAILY_LIMITS[category]

    for _ in range(limit):
        j.reserve_budget(
            usage,
            instant,
            category,
        )

    assert usage["2026-12-29"][category] == limit
    assert usage["2026-12"][category] == limit

    with pytest.raises(
        j.JobLedgerError,
        match="budget exceeded",
    ):
        j.reserve_budget(
            usage,
            instant,
            category,
        )


@pytest.mark.parametrize("category", [0, 1, 2])
def test_monthly_budget_boundary(category):
    usage = {}

    daily_limit = j.DAILY_LIMITS[category]
    monthly_limit = j.MONTHLY_LIMITS[category]

    for day in range(1, 32):
        instant = datetime(
            2026,
            12,
            day,
            12,
            0,
            tzinfo=timezone.utc,
        )

        for _ in range(daily_limit):
            j.reserve_budget(
                usage,
                instant,
                category,
            )

    assert usage["2026-12"][category] == monthly_limit

    # Isolate the monthly limit using synthetic accounting.
    # The daily limit would otherwise reject the request first.
    usage["2026-12-31"][category] = 0

    with pytest.raises(
        j.JobLedgerError,
        match="budget exceeded",
    ):
        j.reserve_budget(
            usage,
            instant,
            category,
        )


def test_independent_operation_budgets():
    instant = datetime(
        2026,
        12,
        29,
        12,
        0,
        tzinfo=timezone.utc,
    )

    usage = {}

    for category, limit in enumerate(j.DAILY_LIMITS):
        for _ in range(limit):
            j.reserve_budget(
                usage,
                instant,
                category,
            )

    assert usage["2026-12-29"] == [1, 90, 1]
    assert usage["2026-12"] == [1, 90, 1]


# ============================================================
# UTC DATE AND MONTH ROLLOVER
# ============================================================


def test_utc_daily_rollover():
    usage = {}

    before = datetime(
        2026,
        12,
        29,
        23,
        59,
        59,
        tzinfo=timezone.utc,
    )

    after = before + timedelta(seconds=1)

    j.reserve_budget(usage, before, 0)
    j.reserve_budget(usage, after, 0)

    assert usage["2026-12-29"] == [1, 0, 0]
    assert usage["2026-12-30"] == [1, 0, 0]

    assert usage["2026-12"] == [2, 0, 0]


def test_utc_monthly_rollover():
    usage = {}

    before = datetime(
        2026,
        12,
        31,
        23,
        59,
        59,
        tzinfo=timezone.utc,
    )

    after = before + timedelta(seconds=1)

    j.reserve_budget(usage, before, 0)
    j.reserve_budget(usage, after, 0)

    assert usage["2026-12"] == [1, 0, 0]
    assert usage["2027-01"] == [1, 0, 0]


def test_persistent_submission_after_utc_rollover(
    reserved,
    monkeypatch,
):
    instance, first = reserved

    finish_job(instance)

    second = another_handoff(first)

    instance.register(
        second,
        authorized=True,
    )

    current = datetime.now(timezone.utc)

    tomorrow = current + timedelta(days=1)

    monkeypatch.setattr(
        j,
        "now",
        lambda: tomorrow.isoformat(),
    )

    restarted = j.DatabricksJobLedger(instance.path)

    reserve(restarted, second)

    snapshot = restarted.snapshot()

    assert snapshot["usage"][current.date().isoformat()] == [1, 1, 0]

    assert snapshot["usage"][tomorrow.date().isoformat()] == [1, 0, 0]


def test_per_run_monitor_limit_survives_rollover(
    submitted,
    monkeypatch,
):
    instance, _ = submitted

    for _ in range(j.MAX_MONITOR_REQUESTS_PER_RUN):
        instance.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

        instance.confirm_monitor(
            RUN_ID,
            authorized=True,
        )

    tomorrow = datetime.now(timezone.utc) + timedelta(days=1)

    monkeypatch.setattr(
        j,
        "now",
        lambda: tomorrow.isoformat(),
    )

    with pytest.raises(
        j.JobLedgerError,
        match="monitoring limit",
    ):
        instance.reserve_monitor(
            RUN_ID,
            authorized=True,
        )

    assert state(submitted)["monitor_attempts"] == 90


# ============================================================
# TRANSACTION ROLLBACK
# ============================================================


def test_submission_rollback_on_validation_failure(
    registered,
    monkeypatch,
):
    instance, handoff = registered

    before = instance.snapshot()

    original = j.read_state

    def fail_after_insert(db):
        jobs, usage = original(db)

        if jobs[handoff["date_scope"]]["status"] == ("SUBMISSION_RESERVED"):
            raise j.JobLedgerError("Simulated validation failure.")

        return jobs, usage

    with monkeypatch.context() as patch:
        patch.setattr(
            j,
            "read_state",
            fail_after_insert,
        )

        with pytest.raises(
            j.JobLedgerError,
            match="Simulated validation failure",
        ):
            reserve(instance, handoff)

    assert instance.snapshot() == before

    assert instance.owner is None
    assert instance.scope is None
    assert instance.pid is None

    assert daily_usage(instance) == [0, 0, 0]


def test_monitor_rollback_on_validation_failure(
    submitted,
    monkeypatch,
):
    instance, handoff = submitted

    before = instance.snapshot()

    original = j.read_state

    def fail_after_insert(db):
        jobs, usage = original(db)

        if jobs[handoff["date_scope"]]["monitor_pending"]:
            raise j.JobLedgerError("Simulated monitoring failure.")

        return jobs, usage

    with monkeypatch.context() as patch:
        patch.setattr(
            j,
            "read_state",
            fail_after_insert,
        )

        with pytest.raises(
            j.JobLedgerError,
            match="Simulated monitoring failure",
        ):
            instance.reserve_monitor(
                RUN_ID,
                authorized=True,
            )

    assert instance.snapshot() == before

    assert daily_usage(instance) == [1, 0, 0]


def test_transaction_rolls_back_on_interrupt(reserved):
    instance, _ = reserved

    before = instance.snapshot()

    with pytest.raises(KeyboardInterrupt):
        with j.transaction(
            instance.path,
            write=True,
        ) as db:
            instance._append(
                db,
                instance.scope,
                "SUBMITTED",
                instance.owner,
                RUN_ID,
            )

            raise KeyboardInterrupt()

    assert instance.snapshot() == before


# ============================================================
# PERSISTENT EVENT VALIDATION
# ============================================================


def test_unknown_event_detected(reserved):
    instance, _ = reserved

    with sqlite3.connect(instance.path) as db:
        db.execute(
            """
            INSERT INTO events (
                scope, kind, owner, run_id, stamp
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                instance.scope,
                "UNEXPECTED_EVENT",
                instance.owner,
                None,
                j.now(),
            ),
        )

    with pytest.raises(
        j.JobLedgerError,
        match="Unknown job ledger event",
    ):
        instance.snapshot()


def test_event_sequence_gap_detected(reserved):
    instance, _ = reserved

    with sqlite3.connect(instance.path) as db:
        db.execute(
            """
            INSERT INTO events (
                seq, scope, kind, owner, run_id, stamp
            )
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (
                100,
                instance.scope,
                "SUBMITTED",
                instance.owner,
                RUN_ID,
                j.now(),
            ),
        )

    with pytest.raises(
        j.JobLedgerError,
        match="event sequence",
    ):
        instance.snapshot()


def test_invalid_event_owner_detected(reserved):
    instance, _ = reserved

    wrong_owner = "0" * 32 if instance.owner != "0" * 32 else "1" * 32

    with sqlite3.connect(instance.path) as db:
        db.execute(
            """
            INSERT INTO events (
                scope, kind, owner, run_id, stamp
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                instance.scope,
                "SUBMITTED",
                wrong_owner,
                RUN_ID,
                j.now(),
            ),
        )

    with pytest.raises(
        j.JobLedgerError,
        match="Execution owner mismatch",
    ):
        instance.snapshot()


def test_duplicate_run_id_across_dates(
    reserved,
    monkeypatch,
):
    instance, first = reserved

    finish_job(instance)

    second = another_handoff(first)

    instance.register(
        second,
        authorized=True,
    )

    tomorrow = datetime.now(timezone.utc) + timedelta(days=1)

    monkeypatch.setattr(
        j,
        "now",
        lambda: tomorrow.isoformat(),
    )

    restarted = j.DatabricksJobLedger(instance.path)

    reserve(restarted, second)

    before = restarted.snapshot()

    with pytest.raises(
        j.JobLedgerError,
        match="run ID already registered",
    ):
        restarted.confirm_submission(
            RUN_ID,
            authorized=True,
        )

    assert restarted.snapshot() == before


# ============================================================
# AUTHORIZATION AND RESTART PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "operation",
    [
        "reserve_monitor",
        "confirm_monitor",
        "reserve_cancel",
        "confirm_cancel",
        "complete",
        "fail",
    ],
)
def test_transition_requires_authorization(
    submitted,
    operation,
):
    instance, _ = submitted

    before = instance.snapshot()

    with pytest.raises(
        j.JobLedgerError,
        match="authorization required",
    ):
        getattr(instance, operation)(RUN_ID)

    assert instance.snapshot() == before


def test_restart_preserves_pending_monitor(submitted):
    instance, _ = submitted

    instance.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    restarted = j.DatabricksJobLedger(instance.path)

    assert restarted.snapshot() == instance.snapshot()

    with pytest.raises(j.JobLedgerError):
        restarted.confirm_monitor(
            RUN_ID,
            authorized=True,
        )


def test_restart_preserves_pending_cancel(submitted):
    instance, _ = submitted

    instance.reserve_cancel(
        RUN_ID,
        authorized=True,
    )

    restarted = j.DatabricksJobLedger(instance.path)

    assert restarted.snapshot() == instance.snapshot()

    with pytest.raises(j.JobLedgerError):
        restarted.confirm_cancel(
            RUN_ID,
            authorized=True,
        )
