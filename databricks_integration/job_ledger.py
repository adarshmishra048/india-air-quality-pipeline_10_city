"""Persistent execution and budget ledger for daily Databricks jobs."""

from __future__ import annotations

import json
import os
import re
import sqlite3
import stat
import uuid

from contextlib import contextmanager
from datetime import date, datetime, timezone
from pathlib import Path

from databricks_integration import daily_handoff as h
from supabase_integration import daily_ingestion as p
from supabase_integration.daily_ingestion_ledger import validate_plan

PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = (
    PROJECT_ROOT / "data" / "metadata" / "databricks_job_ledger" / "usage.sqlite3"
)

SCHEMA_VERSION = 1

DAILY_SUBMISSION_LIMIT = 1
DAILY_MONITOR_LIMIT = 90
DAILY_CANCEL_LIMIT = 1

MONTHLY_SUBMISSION_LIMIT = 31
MONTHLY_MONITOR_LIMIT = 2790
MONTHLY_CANCEL_LIMIT = 31

MONITOR_TIMEOUT_SECONDS = 45 * 60
MAX_MONITOR_REQUESTS_PER_RUN = 90
MAX_CANCEL_REQUESTS_PER_RUN = 1

DAILY_LIMITS = (
    DAILY_SUBMISSION_LIMIT,
    DAILY_MONITOR_LIMIT,
    DAILY_CANCEL_LIMIT,
)

MONTHLY_LIMITS = (
    MONTHLY_SUBMISSION_LIMIT,
    MONTHLY_MONITOR_LIMIT,
    MONTHLY_CANCEL_LIMIT,
)

TERMINAL_STATES = frozenset(
    {
        "COMPLETED",
        "FAILED",
        "UNCERTAIN",
    }
)

BLOCKING_STATES = frozenset(
    {
        "SUBMISSION_RESERVED",
        "SUBMITTED",
        "MONITORING",
        "CANCEL_REQUESTED",
        "FAILED",
        "UNCERTAIN",
    }
)

OWNER_PATTERN = re.compile(r"[0-9a-f]{32}")
SCOPE_PATTERN = re.compile(r"pm25:\d{4}-\d{2}-\d{2}")


class JobLedgerError(RuntimeError):
    """Raised when a ledger operation cannot safely proceed."""


def require(condition, message):
    if not condition:
        raise JobLedgerError(message)


def authorize(authorized):
    require(
        authorized is True,
        "Explicit ledger operation authorization required.",
    )


def now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def parse_timestamp(value):
    require(
        isinstance(value, str),
        "Invalid ledger timestamp.",
    )

    try:
        instant = datetime.fromisoformat(value)

    except ValueError:
        raise JobLedgerError("Invalid ledger timestamp.") from None

    require(
        instant.utcoffset() == timezone.utc.utcoffset(None),
        "Ledger timestamps must use UTC.",
    )

    return instant


def validate_scope(scope):
    require(
        isinstance(scope, str) and SCOPE_PATTERN.fullmatch(scope) is not None,
        "Invalid measurement date scope.",
    )

    try:
        day = date.fromisoformat(scope.split(":", 1)[1])

    except ValueError:
        raise JobLedgerError("Invalid measurement date.") from None

    require(
        day < datetime.now(timezone.utc).date(),
        "Measurement date must precede the current UTC date.",
    )

    require(
        day.isoformat() not in p.HISTORICAL_PILOT_DATES,
        "Historical pilot date is prohibited.",
    )

    return scope


def validate_run_id(run_id):
    require(
        type(run_id) is int and 0 < run_id <= 9223372036854775807,
        "Invalid Databricks run ID.",
    )

    return run_id


def validate_owner(owner):
    require(
        isinstance(owner, str) and OWNER_PATTERN.fullmatch(owner) is not None,
        "Invalid execution owner.",
    )

    return owner


def validate_request(request):
    """Independently validate the canonical submission request."""

    require(
        isinstance(request, dict),
        "Invalid job request.",
    )

    require(
        set(request)
        == {
            "job_id",
            "idempotency_token",
            "job_parameters",
        },
        "Unexpected job request schema.",
    )

    require(
        type(request["job_id"]) is int and request["job_id"] == h.JOB_ID,
        "Unexpected Databricks job ID.",
    )

    checksum = h.validate_checksum(request["idempotency_token"])

    parameters = request["job_parameters"]

    require(
        isinstance(parameters, dict)
        and set(parameters) in (
            {"measurement_date_utc", "date_scope", "plan_sha256", "daily_ingestion_plan"},
            {"measurement_date_utc", "date_scope", "plan_sha256", "daily_ingestion_plan", h.approvals.PARAMETER},
        ),
        "Unexpected job parameter schema.",
    )

    for value in parameters.values():
        require(
            isinstance(value, str)
            and 0 < len(value.encode("utf-8")) <= h.MAX_PARAMETER_BYTES,
            "Invalid job parameter size.",
        )

    scope = validate_scope(parameters["date_scope"])

    require(
        parameters["measurement_date_utc"] == scope.split(":", 1)[1],
        "Measurement date mismatch.",
    )

    require(
        parameters["plan_sha256"] == checksum,
        "Job parameter checksum mismatch.",
    )

    raw_plan = parameters["daily_ingestion_plan"]

    plan = p.parse_json(
        raw_plan.encode("utf-8"),
        "Databricks ingestion plan",
    )

    plan = validate_plan(plan)

    require(
        p.canonical(plan).decode("utf-8") == raw_plan,
        "Ingestion plan is not canonical.",
    )

    require(
        p.plan_sha256(plan) == checksum,
        "Ingestion plan checksum mismatch.",
    )

    require(
        plan["date_scope"] == scope,
        "Ingestion plan date scope mismatch.",
    )

    require(
        plan["historical_pilot_date"] is False,
        "Historical ingestion plan prohibited.",
    )

    require(
        plan["execution_authorized"] is False and plan["production_enabled"] is False,
        "Unexpected ingestion plan authorization.",
    )

    require(
        len(p.canonical(request)) <= h.MAX_REQUEST_BYTES,
        "Job request exceeds size limit.",
    )

    expected = h.build_job_request(plan, checksum, **({"execution_approvals": parameters[h.approvals.PARAMETER]}
        if h.approvals.PARAMETER in parameters else {}))

    require(
        p.canonical(expected) == p.canonical(request),
        "Reconstructed job request mismatch.",
    )

    return request


def validate_handoff(handoff):
    """Validate the offline handoff before ledger registration."""

    require(
        isinstance(handoff, dict),
        "Invalid handoff.",
    )

    require(
        type(handoff.get("schema_version")) is int and handoff["schema_version"] == 1,
        "Unsupported handoff schema.",
    )

    require(
        handoff.get("status") == "validated"
        and handoff.get("execution_mode") == "offline_databricks_handoff",
        "Handoff is not validated.",
    )

    require(
        handoff.get("auth_profile") == h.AUTH_PROFILE,
        "Unexpected authentication profile.",
    )

    require(
        type(handoff.get("job_id")) is int and handoff["job_id"] == h.JOB_ID,
        "Unexpected handoff job ID.",
    )

    require(
        type(handoff.get("cloud_requests_made")) is int
        and handoff["cloud_requests_made"] == 0,
        "Unexpected handoff cloud operations.",
    )

    for field in (
        "automatic_retry_enabled",
        "job_submission_authorized",
        "production_enabled",
    ):
        require(
            handoff.get(field) is False,
            f"Unexpected handoff flag: {field}.",
        )

    require(
        type(handoff.get("verified_object_count")) is int
        and handoff["verified_object_count"] == h.EXPECTED_OBJECT_COUNT,
        "Unexpected verified object count.",
    )

    request = validate_request(handoff.get("request"))

    parameters = request["job_parameters"]

    plan = p.parse_json(
        parameters["daily_ingestion_plan"].encode("utf-8"),
        "Handoff plan",
    )

    for field in (
        "date_scope",
        "measurement_date_utc",
        "extraction_run_id",
        "live_run_id",
    ):
        require(
            handoff.get(field) == plan[field],
            f"Handoff {field} mismatch.",
        )

    require(
        type(handoff.get("total_measurements")) is int
        and handoff["total_measurements"] == plan["total_measurements"],
        "Handoff measurement count mismatch.",
    )

    require(
        handoff.get("plan_sha256") == request["idempotency_token"],
        "Handoff plan checksum mismatch.",
    )

    request_bytes = p.canonical(request)

    require(
        handoff.get("request_sha256") == p.sha256(request_bytes),
        "Handoff request checksum mismatch.",
    )

    require(
        type(handoff.get("request_size_bytes")) is int
        and handoff["request_size_bytes"] == len(request_bytes),
        "Handoff request size mismatch.",
    )

    h.validate_checksum(handoff.get("report_sha256"))

    expected_report_path = str(
        h.REPORT_DIRECTORY / f"{plan['measurement_date_utc']}.json"
    )

    require(
        handoff.get("report_path") == expected_report_path,
        "Unexpected execution report path.",
    )

    return request


# ============================================================
# DATABASE SCHEMA
# ============================================================


SCHEMA = (
    """
    CREATE TABLE metadata (
        version INTEGER PRIMARY KEY
    )
    """,
    """
    CREATE TABLE jobs (
        scope TEXT PRIMARY KEY,
        request_json TEXT NOT NULL,
        request_sha256 TEXT NOT NULL UNIQUE,
        report_sha256 TEXT NOT NULL,
        plan_sha256 TEXT NOT NULL UNIQUE,
        created TEXT NOT NULL
    )
    """,
    """
    CREATE TABLE events (
        seq INTEGER PRIMARY KEY,
        scope TEXT NOT NULL REFERENCES jobs(scope),
        kind TEXT NOT NULL,
        owner TEXT NOT NULL,
        run_id INTEGER,
        stamp TEXT NOT NULL
    )
    """,
    """
    CREATE TRIGGER jobs_no_update
    BEFORE UPDATE ON jobs
    BEGIN
        SELECT RAISE(ABORT, 'Jobs are immutable');
    END
    """,
    """
    CREATE TRIGGER jobs_no_delete
    BEFORE DELETE ON jobs
    BEGIN
        SELECT RAISE(ABORT, 'Jobs are immutable');
    END
    """,
    """
    CREATE TRIGGER events_no_update
    BEFORE UPDATE ON events
    BEGIN
        SELECT RAISE(ABORT, 'Events are immutable');
    END
    """,
    """
    CREATE TRIGGER events_no_delete
    BEFORE DELETE ON events
    BEGIN
        SELECT RAISE(ABORT, 'Events are immutable');
    END
    """,
    """
    CREATE TRIGGER metadata_no_update
    BEFORE UPDATE ON metadata
    BEGIN
        SELECT RAISE(ABORT, 'Metadata is immutable');
    END
    """,
    """
    CREATE TRIGGER metadata_no_delete
    BEFORE DELETE ON metadata
    BEGIN
        SELECT RAISE(ABORT, 'Metadata is immutable');
    END
    """,
)


def normalize_sql(sql):
    return " ".join(sql.strip().rstrip(";").split())


def expected_schema():
    result = {}

    for statement in SCHEMA:
        normalized = normalize_sql(statement)
        parts = normalized.split()

        object_type = parts[1].lower()
        name = parts[2]

        result[(object_type, name)] = normalized

    return result


def safe_path(path, *, must_exist=True):
    path = Path(path).absolute()

    require(
        ".." not in path.parts,
        "Unsafe ledger path.",
    )

    require(
        not any(component.is_symlink() for component in (path, *path.parents)),
        "Ledger symlinks are prohibited.",
    )

    require(
        path.parent.is_dir(),
        "Ledger parent directory does not exist.",
    )

    if must_exist:
        require(
            path.is_file(),
            "Job ledger does not exist.",
        )

        info = path.stat()

        require(
            stat.S_ISREG(info.st_mode) and info.st_nlink == 1,
            "Ledger must be a regular private file.",
        )

        require(
            stat.S_IMODE(info.st_mode) == 0o600,
            "Ledger permissions must be 0600.",
        )

        require(
            info.st_uid == os.getuid(),
            "Ledger file owner mismatch.",
        )

    for suffix in ("-journal", "-wal", "-shm"):
        sidecar = Path(str(path) + suffix)

        require(
            not sidecar.is_symlink(),
            "Unsafe SQLite sidecar.",
        )

        if sidecar.exists():
            info = sidecar.stat()

            require(
                stat.S_ISREG(info.st_mode)
                and info.st_uid == os.getuid()
                and info.st_nlink == 1,
                "Unsafe SQLite sidecar.",
            )

    return path


def configure_connection(db):
    db.execute("PRAGMA foreign_keys = ON")
    db.execute("PRAGMA busy_timeout = 5000")
    db.execute("PRAGMA trusted_schema = OFF")


def check_schema(db):
    actual = {(kind, name): normalize_sql(sql) for kind, name, sql in db.execute("""
            SELECT type, name, sql
            FROM sqlite_master
            WHERE name NOT LIKE 'sqlite_%'
            """)}

    require(
        actual == expected_schema(),
        "Unexpected job ledger schema.",
    )

    versions = db.execute("SELECT version FROM metadata").fetchall()

    require(
        versions == [(SCHEMA_VERSION,)],
        "Unsupported job ledger version.",
    )

    require(
        db.execute("PRAGMA integrity_check").fetchall() == [("ok",)],
        "Job ledger integrity check failed.",
    )

    require(
        not db.execute("PRAGMA foreign_key_check").fetchall(),
        "Job ledger foreign key check failed.",
    )


def initialize_job_ledger(
    path=DEFAULT_PATH,
    *,
    authorized=False,
):
    """Explicitly initialize a new ledger without overwriting one."""

    authorize(authorized)

    path = safe_path(path, must_exist=False)

    require(
        not path.exists(),
        "Job ledger already exists.",
    )

    fd = os.open(
        path,
        os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW,
        0o600,
    )

    os.close(fd)

    db = sqlite3.connect(
        path,
        isolation_level=None,
    )

    try:
        configure_connection(db)

        db.execute("PRAGMA journal_mode = DELETE")
        db.execute("PRAGMA synchronous = FULL")
        db.execute("BEGIN IMMEDIATE")

        for statement in SCHEMA:
            db.execute(statement)

        db.execute(
            "INSERT INTO metadata VALUES (?)",
            (SCHEMA_VERSION,),
        )

        check_schema(db)

        db.execute("COMMIT")

    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")

        # Preserve an incomplete file for investigation.
        # Never silently delete or recreate a ledger.
        raise

    finally:
        db.close()

    file_fd = os.open(
        path,
        os.O_RDONLY | os.O_NOFOLLOW,
    )

    try:
        os.fsync(file_fd)

    finally:
        os.close(file_fd)

    directory_fd = os.open(
        path.parent,
        os.O_RDONLY | os.O_DIRECTORY,
    )

    try:
        os.fsync(directory_fd)

    finally:
        os.close(directory_fd)

    return path


@contextmanager
def transaction(path, *, write=False):
    """Open an existing ledger and use an explicit transaction."""

    path = safe_path(path)

    mode = "rw" if write else "ro"

    db = sqlite3.connect(
        path.as_uri() + f"?mode={mode}",
        uri=True,
        isolation_level=None,
        timeout=5,
    )

    try:
        configure_connection(db)

        if write:
            db.execute("PRAGMA synchronous = FULL")
            db.execute("BEGIN IMMEDIATE")

        else:
            db.execute("PRAGMA query_only = ON")
            db.execute("BEGIN")

        check_schema(db)

        yield db

        db.execute("COMMIT")

    except BaseException:
        if db.in_transaction:
            db.execute("ROLLBACK")

        raise

    finally:
        db.close()


# ============================================================
# EVENT REPLAY AND BUDGET VALIDATION
# ============================================================


def reserve_budget(usage, instant, category):
    periods = (
        (instant.date().isoformat(), DAILY_LIMITS),
        (instant.strftime("%Y-%m"), MONTHLY_LIMITS),
    )

    for period, limits in periods:
        totals = usage.setdefault(period, [0, 0, 0])

        totals[category] += 1

        require(
            all(used <= limit for used, limit in zip(totals, limits)),
            "Databricks operation budget exceeded.",
        )


def read_state(db):
    """Reconstruct state exclusively from immutable records."""

    jobs = {}
    usage = {}
    run_ids = set()
    previous = None

    for row in db.execute("""
        SELECT
            scope,
            request_json,
            request_sha256,
            report_sha256,
            plan_sha256,
            created
        FROM jobs
        """):
        (
            scope,
            request_json,
            request_sha256,
            report_sha256,
            plan_sha256,
            created,
        ) = row

        validate_scope(scope)

        request = p.parse_json(
            request_json.encode("utf-8"),
            "Stored Databricks request",
        )

        validate_request(request)

        require(
            p.canonical(request).decode("utf-8") == request_json,
            "Stored request is not canonical.",
        )

        require(
            p.sha256(request_json.encode("utf-8")) == request_sha256,
            "Stored request checksum mismatch.",
        )

        require(
            request["idempotency_token"] == plan_sha256,
            "Stored plan checksum mismatch.",
        )

        require(
            request["job_parameters"]["date_scope"] == scope,
            "Stored request date scope mismatch.",
        )

        h.validate_checksum(report_sha256)

        created_at = parse_timestamp(created)

        require(
            created_at <= parse_timestamp(now()),
            "Ledger registration timestamp is in the future.",
        )

        jobs[scope] = {
            "scope": scope,
            "request": request,
            "request_sha256": request_sha256,
            "report_sha256": report_sha256,
            "plan_sha256": plan_sha256,
            "created": created,
            "status": "AVAILABLE",
            "owner": None,
            "run_id": None,
            "submission_attempts": 0,
            "monitor_attempts": 0,
            "cancel_attempts": 0,
            "monitor_pending": False,
            "cancel_pending": False,
            "submission_reserved_at": None,
            "last_event_at": None,
        }

    events = db.execute("""
        SELECT seq, scope, kind, owner, run_id, stamp
        FROM events
        ORDER BY seq
        """)

    for index, row in enumerate(events, 1):
        seq, scope, kind, owner, run_id, stamp = row

        require(
            seq == index,
            "Invalid ledger event sequence.",
        )

        require(
            scope in jobs,
            "Unknown event date scope.",
        )

        validate_owner(owner)

        instant = parse_timestamp(stamp)

        require(
            previous is None or instant >= previous,
            "Ledger event timestamps regressed.",
        )

        previous = instant

        job = jobs[scope]

        require(
            instant >= parse_timestamp(job["created"]),
            "Event predates job registration.",
        )

        # A detached, one-shot status check. This uses the existing monitor
        # allowance, but never transfers the original execution ownership.
        if kind == "TERMINAL_VERIFY_RESERVED":
            validate_run_id(run_id)
            require(
                job["status"] == "SUBMITTED"
                and job["submission_attempts"] == 1
                and job.get("recovery_attempts", 0) == 1
                and job["run_id"] == run_id
                and job["owner"] is not None
                and owner != job["owner"]
                and job["monitor_attempts"] == 0
                and job["cancel_attempts"] == 0
                and not job["monitor_pending"]
                and not job["cancel_pending"]
                and "manual_reconciliation" not in job
                and "terminal_verification" not in job,
                "Execution is not eligible for detached terminal verification.",
            )
            require(
                (instant - parse_timestamp(job["submission_reserved_at"])).total_seconds()
                >= MONITOR_TIMEOUT_SECONDS,
                "Original monitoring deadline has not elapsed.",
            )
            require(
                job["monitor_attempts"] < MAX_MONITOR_REQUESTS_PER_RUN,
                "Per-run monitoring limit exceeded.",
            )
            reserve_budget(usage, instant, 1)
            job["monitor_attempts"] += 1
            job["monitor_pending"] = True
            job["status"] = "MONITORING"
            job["terminal_verification"] = {
                "owner": owner,
                "reserved_at": stamp,
                "status": "RESERVED",
                "provider_authenticated": False,
            }
            job["last_event_at"] = stamp
            continue

        if "terminal_verification" in job:
            verification = job["terminal_verification"]
            require(
                verification["status"] == "RESERVED"
                and job["status"] == "MONITORING"
                and job["monitor_pending"]
                and not job["cancel_pending"]
                and owner == verification["owner"]
                and run_id == job["run_id"] and run_id is not None,
                "Detached verification is not pending or ownership mismatched.",
            )
            if kind == "TERMINAL_VERIFY_UNCERTAIN":
                # Keep pending evidence and consumed budget. No second check.
                job["status"] = "UNCERTAIN"
                verification["status"] = "UNCERTAIN"
            else:
                parts = kind.split(":")
                require(
                    len(parts) == 3
                    and parts[0] == "TERMINAL_VERIFY_RESULT"
                    and parts[1] in {"COMPLETED", "FAILED"},
                    "Invalid detached terminal result.",
                )
                h.validate_checksum(parts[2])
                job["status"] = parts[1]
                job["monitor_pending"] = False
                verification.update(
                    status=parts[1],
                    evidence_sha256=parts[2],
                    provider_authenticated=True,
                    evidence_source="authenticated_jobs_api",
                )
            verification["recorded_at"] = stamp
            job["last_event_at"] = stamp
            continue

        # Manual reconciliation records evidence without
        # transferring ownership or releasing execution blocks.
        if kind.startswith("RECONCILIATION:"):
            parts = kind.split(":")

            require(
                len(parts) == 3,
                "Invalid reconciliation event.",
            )

            _, proposed_status, evidence_sha256 = parts

            require(
                proposed_status in {"COMPLETED", "FAILED"},
                "Invalid reconciliation outcome.",
            )

            h.validate_checksum(evidence_sha256)

            require(
                job["status"] in {
                    "SUBMITTED",
                    "MONITORING",
                    "CANCEL_REQUESTED",
                    "UNCERTAIN",
                },
                "Execution cannot be reconciled.",
            )

            require(
                job["owner"] == owner,
                "Reconciliation owner mismatch.",
            )

            validate_run_id(run_id)

            require(
                run_id == job["run_id"],
                "Reconciliation run ID mismatch.",
            )

            require(
                "manual_reconciliation" not in job,
                "Execution reconciliation already recorded.",
            )

            job["manual_reconciliation"] = {
                "proposed_status": proposed_status,
                "evidence_sha256": evidence_sha256,
                "recorded_at": stamp,
                "evidence_source": "operator_supplied",
                "provider_authenticated": False,
                "execution_block_released": False,
            }

            job["last_event_at"] = stamp

            continue


        # A single, independently budgeted recovery is permitted only
        # for an unresolved submission with no known remote run ID.
        # Keep the original reservation, timestamp and checksums intact.
        if kind == "RECOVERY_RESERVED":
            require(
                job["status"] == "UNCERTAIN"
                and job["run_id"] is None
                and job["submission_attempts"] == 1
                and job.get("recovery_attempts", 0) == 0
                and job["monitor_attempts"] == 0
                and job["cancel_attempts"] == 0
                and not job["monitor_pending"]
                and not job["cancel_pending"]
                and job["submission_reserved_at"] is not None
                and "manual_reconciliation" not in job
                and job["owner"] is not None
                and owner != job["owner"]
                and run_id is None,
                "Execution is not eligible for recovery.",
            )

            require(
                not any(
                    other["status"] in BLOCKING_STATES
                    for other_scope, other in jobs.items()
                    if other_scope != scope
                ),
                "Another unresolved execution blocks recovery.",
            )

            # Counts against the SAME daily/monthly submission limits.
            # This is a second request reservation, not a second logical job.
            reserve_budget(usage, instant, 0)
            job["recovery_attempts"] = 1
            job["recovery_reserved_at"] = stamp
            job["owner"] = owner
            job["status"] = "SUBMISSION_RESERVED"
            job["last_event_at"] = stamp
            continue

        require(
            job["status"] not in TERMINAL_STATES,
            "Terminal job cannot be modified.",
        )

        if kind == "SUBMISSION_RESERVED":
            require(
                job["status"] == "AVAILABLE"
                and job["owner"] is None
                and run_id is None,
                "Invalid submission reservation.",
            )

            require(
                not any(
                    other["status"] in BLOCKING_STATES
                    for other_scope, other in jobs.items()
                    if other_scope != scope
                ),
                "Unresolved execution blocks submission.",
            )

            reserve_budget(usage, instant, 0)

            job["owner"] = owner
            job["status"] = "SUBMISSION_RESERVED"
            job["submission_attempts"] = 1
            job["submission_reserved_at"] = stamp

        else:
            require(
                job["owner"] == owner,
                "Execution owner mismatch.",
            )

            if kind == "SUBMITTED":
                require(
                    job["status"] == "SUBMISSION_RESERVED",
                    "Submission was not reserved.",
                )

                validate_run_id(run_id)

                require(
                    run_id not in run_ids,
                    "Databricks run ID already registered.",
                )

                run_ids.add(run_id)

                job["run_id"] = run_id
                job["status"] = "SUBMITTED"

            elif kind == "MONITOR_RESERVED":
                require(
                    job["status"]
                    in {
                        "SUBMITTED",
                        "MONITORING",
                        "CANCEL_REQUESTED",
                    },
                    "Job cannot be monitored.",
                )

                require(
                    run_id == job["run_id"] and run_id is not None,
                    "Monitoring run ID mismatch.",
                )

                require(
                    not job["monitor_pending"] and not job["cancel_pending"],
                    "Unresolved operation blocks monitoring.",
                )

                require(
                    job["monitor_attempts"] < MAX_MONITOR_REQUESTS_PER_RUN,
                    "Per-run monitoring limit exceeded.",
                )

                reserve_budget(usage, instant, 1)

                job["monitor_attempts"] += 1
                job["monitor_pending"] = True

                if job["status"] != "CANCEL_REQUESTED":
                    job["status"] = "MONITORING"

            elif kind == "MONITOR_CONFIRMED":
                require(
                    job["monitor_pending"]
                    and run_id == job["run_id"]
                    and run_id is not None,
                    "Monitoring operation was not reserved.",
                )

                job["monitor_pending"] = False

            elif kind == "CANCEL_RESERVED":
                require(
                    job["status"]
                    in {
                        "SUBMITTED",
                        "MONITORING",
                    },
                    "Job cannot be cancelled.",
                )

                require(
                    run_id == job["run_id"] and run_id is not None,
                    "Cancellation run ID mismatch.",
                )

                require(
                    not job["monitor_pending"] and not job["cancel_pending"],
                    "Unresolved operation blocks cancellation.",
                )

                require(
                    job["cancel_attempts"] < MAX_CANCEL_REQUESTS_PER_RUN,
                    "Per-run cancellation limit exceeded.",
                )

                reserve_budget(usage, instant, 2)

                job["cancel_attempts"] += 1
                job["cancel_pending"] = True
                job["status"] = "CANCEL_REQUESTED"

            elif kind == "CANCEL_CONFIRMED":
                require(
                    job["status"] == "CANCEL_REQUESTED"
                    and job["cancel_pending"]
                    and run_id == job["run_id"],
                    "Cancellation was not reserved.",
                )

                job["cancel_pending"] = False

                # Confirmation means the cancellation request
                # was acknowledged, not that execution stopped.

            elif kind in {"COMPLETED", "FAILED"}:
                require(
                    job["status"]
                    in {
                        "MONITORING",
                        "CANCEL_REQUESTED",
                    }
                    and job["monitor_pending"]
                    and not job["cancel_pending"]
                    and run_id == job["run_id"]
                    and run_id is not None,
                    "Terminal result requires a reserved status check.",
                )

                job["monitor_pending"] = False
                job["status"] = kind

            elif kind == "UNCERTAIN":
                require(
                    job["status"] in BLOCKING_STATES and run_id == job["run_id"],
                    "Invalid uncertain execution transition.",
                )

                # Preserve unresolved reservation flags.
                # No budget refunds or automatic recovery.
                job["status"] = "UNCERTAIN"

            else:
                raise JobLedgerError("Unknown job ledger event.")

        job["last_event_at"] = stamp

    require(
        previous is None or parse_timestamp(now()) >= previous,
        "System clock regressed.",
    )

    return jobs, usage


# ============================================================
# PUBLIC LEDGER INTERFACE
# ============================================================


class DatabricksJobLedger:
    """Persistent, fail-closed execution reservation interface."""

    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)

        self.owner = None
        self.scope = None
        self.pid = None

    def snapshot(self):
        """Read validated ledger state without modifying it."""

        with transaction(self.path) as db:
            jobs, usage = read_state(db)

            return {
                "schema_version": SCHEMA_VERSION,
                "jobs": {
                    scope: {
                        key: value for key, value in job.items() if key != "request"
                    }
                    for scope, job in jobs.items()
                },
                "usage": usage,
                "daily_limits": DAILY_LIMITS,
                "monthly_limits": MONTHLY_LIMITS,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
            }

    def register(self, handoff, *, authorized=False):
        """Register one validated handoff for a measurement date."""

        authorize(authorized)

        request = validate_handoff(handoff)

        scope = handoff["date_scope"]

        payload = p.canonical(request)

        request_checksum = p.sha256(payload)

        with transaction(self.path, write=True) as db:
            jobs, _ = read_state(db)

            require(
                scope not in jobs,
                "Measurement date already registered.",
            )

            require(
                not any(job["status"] in BLOCKING_STATES for job in jobs.values()),
                "Unresolved execution blocks registration.",
            )

            db.execute(
                """
                INSERT INTO jobs (
                    scope,
                    request_json,
                    request_sha256,
                    report_sha256,
                    plan_sha256,
                    created
                )
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    scope,
                    payload.decode("utf-8"),
                    request_checksum,
                    handoff["report_sha256"],
                    handoff["plan_sha256"],
                    now(),
                ),
            )

            read_state(db)

        return request_checksum

    @staticmethod
    def _append(db, scope, kind, owner, run_id=None):
        db.execute(
            """
            INSERT INTO events (
                scope,
                kind,
                owner,
                run_id,
                stamp
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            (
                scope,
                kind,
                owner,
                run_id,
                now(),
            ),
        )

        # Validate the complete state before committing.
        read_state(db)

    def reserve_submission(
        self,
        scope,
        *,
        expected_request_sha256,
        authorized=False,
    ):
        """Reserve exactly one submission before any API operation."""

        authorize(authorized)

        validate_scope(scope)

        h.validate_checksum(expected_request_sha256)

        require(
            self.owner is None and self.scope is None and self.pid is None,
            "Ledger instance already owns an execution.",
        )

        owner = uuid.uuid4().hex

        with transaction(self.path, write=True) as db:
            jobs, _ = read_state(db)

            require(
                scope in jobs,
                "Job is not registered.",
            )

            job = jobs[scope]

            require(
                job["status"] == "AVAILABLE",
                "Job submission already reserved.",
            )

            require(
                job["request_sha256"] == expected_request_sha256,
                "Submission request checksum mismatch.",
            )

            self._append(
                db,
                scope,
                "SUBMISSION_RESERVED",
                owner,
            )

            request = json.loads(p.canonical(job["request"]))

        # Ownership is established only after the reservation
        # transaction has committed successfully.
        self.owner = owner
        self.scope = scope
        self.pid = os.getpid()

        return request


    def reserve_recovery(
        self,
        scope,
        *,
        expected_plan_sha256,
        expected_request_sha256,
        expected_report_sha256,
        authorized=False,
    ):
        """Reserve one explicit recovery of the immutable original request."""
        authorize(authorized)
        validate_scope(scope)
        for checksum in (
            expected_plan_sha256,
            expected_request_sha256,
            expected_report_sha256,
        ):
            h.validate_checksum(checksum)

        require(
            self.owner is None and self.scope is None and self.pid is None,
            "Ledger instance already owns an execution.",
        )

        owner = uuid.uuid4().hex

        with transaction(self.path, write=True) as db:
            jobs, _ = read_state(db)
            job = jobs.get(scope)
            require(job is not None, "Job is not registered.")

            require(
                job["plan_sha256"] == expected_plan_sha256
                and job["request_sha256"] == expected_request_sha256
                and job["report_sha256"] == expected_report_sha256,
                "Recovery approval checksum mismatch.",
            )

            request = json.loads(p.canonical(job["request"]))

            require(
                p.sha256(p.canonical(request)) == expected_request_sha256
                and request["idempotency_token"] == expected_plan_sha256,
                "Original recovery request mismatch.",
            )

            # Replay validates eligibility, ownership, single attempt and
            # both budget periods before this transaction can commit.
            self._append(db, scope, "RECOVERY_RESERVED", owner)

        self.owner = owner
        self.scope = scope
        self.pid = os.getpid()
        return request

    def reserve_terminal_verification(
        self, scope, run_id, *, expected_plan_sha256,
        expected_request_sha256, expected_report_sha256,
        authorized=False, owner_exited=False,
    ):
        """Reserve a detached status request without adopting the old owner."""
        authorize(authorized)
        require(owner_exited is True, "Explicit previous owner exit attestation required.")
        validate_scope(scope)
        validate_run_id(run_id)
        for checksum in (expected_plan_sha256, expected_request_sha256, expected_report_sha256):
            h.validate_checksum(checksum)
        require(
            self.owner is None and self.scope is None and self.pid is None,
            "Ledger instance already owns an execution.",
        )
        owner = uuid.uuid4().hex
        with transaction(self.path, write=True) as db:
            jobs, _ = read_state(db)
            job = jobs.get(scope)
            require(job is not None, "Job is not registered.")
            require(
                job["plan_sha256"] == expected_plan_sha256
                and job["request_sha256"] == expected_request_sha256
                and job["report_sha256"] == expected_report_sha256,
                "Terminal verification approval checksum mismatch.",
            )
            self._append(db, scope, "TERMINAL_VERIFY_RESERVED", owner, run_id)
        self.owner, self.scope, self.pid = owner, scope, os.getpid()

    def _finish_terminal_verification(self, run_id, *, response=None, authorized=False):
        """Internal authenticated coordinator boundary; never accept operator evidence."""
        authorize(authorized)
        self._require_owner()
        validate_run_id(run_id)
        if response is None:
            kind = "TERMINAL_VERIFY_UNCERTAIN"
        else:
            from databricks_integration import job_monitor as m
            status = m.parse_monitor_response(response, expected_run_id=run_id)
            require(status.terminal, "Remote execution is not terminal.")
            outcome = "COMPLETED" if status.successful else "FAILED"
            kind = f"TERMINAL_VERIFY_RESULT:{outcome}:{p.sha256(response)}"
        with transaction(self.path, write=True) as db:
            jobs, _ = read_state(db)
            job = jobs.get(self.scope)
            require(job is not None, "Owned job does not exist.")
            verification = job.get("terminal_verification", {})
            require(
                verification.get("owner") == self.owner
                and verification.get("status") == "RESERVED",
                "Detached verification ownership mismatch.",
            )
            self._append(db, self.scope, kind, self.owner, run_id)

    def _require_owner(self):
        require(
            self.owner is not None
            and self.scope is not None
            and self.pid == os.getpid(),
            "Current process does not own this execution.",
        )

    def _transition(
        self,
        kind,
        *,
        run_id=None,
        authorized=False,
    ):
        authorize(authorized)

        self._require_owner()

        if run_id is not None:
            validate_run_id(run_id)

        with transaction(self.path, write=True) as db:
            jobs, _ = read_state(db)

            require(
                self.scope in jobs,
                "Owned job does not exist.",
            )

            job = jobs[self.scope]

            require(
                job["owner"] == self.owner,
                "Persistent execution owner mismatch.",
            )

            self._append(
                db,
                self.scope,
                kind,
                self.owner,
                run_id,
            )

    def confirm_submission(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Record a successfully returned Databricks run ID."""

        validate_run_id(run_id)

        self._transition(
            "SUBMITTED",
            run_id=run_id,
            authorized=authorized,
        )

    def reserve_monitor(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Reserve one status request before executing it."""

        validate_run_id(run_id)

        self._transition(
            "MONITOR_RESERVED",
            run_id=run_id,
            authorized=authorized,
        )

    def confirm_monitor(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Record a successful nonterminal status response."""

        validate_run_id(run_id)

        self._transition(
            "MONITOR_CONFIRMED",
            run_id=run_id,
            authorized=authorized,
        )

    def reserve_cancel(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Reserve the single permitted cancellation request."""

        validate_run_id(run_id)

        self._transition(
            "CANCEL_RESERVED",
            run_id=run_id,
            authorized=authorized,
        )

    def confirm_cancel(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Record cancellation acknowledgement, not termination."""

        validate_run_id(run_id)

        self._transition(
            "CANCEL_CONFIRMED",
            run_id=run_id,
            authorized=authorized,
        )

    def complete(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Record a verified successful terminal status."""

        validate_run_id(run_id)

        self._transition(
            "COMPLETED",
            run_id=run_id,
            authorized=authorized,
        )

    def fail(
        self,
        run_id,
        *,
        authorized=False,
    ):
        """Record a verified unsuccessful terminal status."""

        validate_run_id(run_id)

        self._transition(
            "FAILED",
            run_id=run_id,
            authorized=authorized,
        )

    def mark_uncertain(
        self,
        *,
        run_id=None,
        authorized=False,
    ):
        """Preserve an ambiguous outcome without permitting retries."""

        self._transition(
            "UNCERTAIN",
            run_id=run_id,
            authorized=authorized,
        )
