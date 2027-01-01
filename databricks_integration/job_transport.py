"""Guarded submission transport for daily Databricks jobs."""

from __future__ import annotations

import os
import selectors
import signal
import subprocess
import time

from dataclasses import dataclass, field
from pathlib import Path

from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from supabase_integration import daily_ingestion as p
from notifications.pipeline_control import require_pipeline_unpaused

PROJECT_ROOT = Path(__file__).resolve().parents[1]

CLI_PATH = Path("/usr/local/bin/databricks")

AUTHORIZATION_ENV = "DATABRICKS_DAILY_JOB_ENABLED"

SUBPROCESS_TIMEOUT_SECONDS = 60

MAX_STDOUT_BYTES = 65_536
MAX_STDERR_BYTES = 65_536

READ_CHUNK_BYTES = 4096

# Hard development interlock.
# Must remain disabled until remote notebooks, job settings,
# authentication and retry behavior have been verified.
LIVE_TRANSPORT_READY = False


# Recovery is independently gated. Installing this code cannot enable it.
LIVE_RECOVERY_READY = False
RECOVERY_AUTHORIZATION_ENV = "DATABRICKS_DAILY_JOB_RECOVERY_ENABLED"

EXPECTED_WORKSPACE_HOST = "https://dbc-df0f7503-caa3.cloud.databricks.com"

ALLOWED_ENVIRONMENT = frozenset(
    {
        "HOME",
        "USER",
        "LOGNAME",
        "LANG",
        "LC_ALL",
        "LC_CTYPE",
        "XDG_RUNTIME_DIR",
        "XDG_CONFIG_HOME",
        "XDG_CACHE_HOME",
        "DBUS_SESSION_BUS_ADDRESS",
    }
)


class JobTransportError(RuntimeError):
    """Raised when safe Databricks execution cannot proceed."""


@dataclass(frozen=True)
class SubmissionResult:
    """Submission evidence and retained execution ownership."""

    job_id: int
    run_id: int
    date_scope: str
    plan_sha256: str
    request_sha256: str
    status: str

    ledger: j.DatabricksJobLedger = field(
        repr=False,
        compare=False,
    )

    automatic_retry_enabled: bool = False


# ============================================================
# AUTHORIZATION
# ============================================================


def require(condition, message):
    if not condition:
        raise JobTransportError(message)


def authorize(authorized):
    """Require explicit authorization and deployment readiness."""

    require(
        authorized is True,
        "Explicit Databricks job authorization required.",
    )

    require(
        os.environ.get(AUTHORIZATION_ENV) == "true",
        "Databricks job environment authorization required.",
    )

    require(
        LIVE_TRANSPORT_READY is True,
        "Live Databricks transport is not ready.",
    )

    h.authorize(authorized)


# ============================================================
# CLI ENVIRONMENT
# ============================================================


def build_environment():
    """Construct a restricted environment for the CLI."""

    environment = {
        key: value for key, value in os.environ.items() if key in ALLOWED_ENVIRONMENT
    }

    require(
        bool(environment.get("HOME")),
        "CLI home directory is unavailable.",
    )

    environment.update(
        {
            "PATH": "/usr/local/bin:/usr/bin:/bin",
            "DATABRICKS_HOST": EXPECTED_WORKSPACE_HOST,
            "DATABRICKS_AUTH_TYPE": "databricks-cli",
            "DATABRICKS_CONFIG_PROFILE": h.AUTH_PROFILE,
        }
    )

    return environment


def validate_executable():
    """Require the expected local Databricks executable."""

    require(
        CLI_PATH.is_absolute(),
        "Databricks executable path must be absolute.",
    )

    require(
        CLI_PATH.is_file() and os.access(CLI_PATH, os.X_OK),
        "Databricks executable is unavailable.",
    )

    return str(CLI_PATH)


# ============================================================
# COMMAND CONSTRUCTION
# ============================================================


def build_command(request):
    """Construct one deterministic nonblocking submission."""

    request = j.validate_request(request)

    payload = p.canonical(request)

    require(
        len(payload) <= h.MAX_REQUEST_BYTES,
        "Databricks request exceeds size limit.",
    )

    return (
        str(CLI_PATH),
        "jobs",
        "run-now",
        "--json",
        payload.decode("utf-8"),
        "--no-wait",
        "--profile",
        h.AUTH_PROFILE,
        "--output",
        "json",
    )


def build_monitor_command(run_id):
    """Construct one deterministic status request."""

    j.validate_run_id(run_id)

    return (
        str(CLI_PATH),
        "jobs",
        "get-run",
        str(run_id),
        "--profile",
        h.AUTH_PROFILE,
        "--output",
        "json",
    )


def build_cancel_command(run_id):
    """Construct one nonblocking cancellation request."""

    j.validate_run_id(run_id)

    return (
        str(CLI_PATH),
        "jobs",
        "cancel-run",
        str(run_id),
        "--no-wait",
        "--profile",
        h.AUTH_PROFILE,
        "--output",
        "json",
    )


def validate_run_command(command):
    """Validate monitoring and cancellation commands."""

    require(
        isinstance(command, tuple) and len(command) in {8, 9},
        "Invalid Databricks run command structure.",
    )

    require(
        all(type(value) is str for value in command),
        "Invalid Databricks run command arguments.",
    )

    require(
        command[:2] == (str(CLI_PATH), "jobs"),
        "Unexpected Databricks executable or command.",
    )

    require(
        command[2] in {"get-run", "cancel-run"},
        "Unexpected Databricks run operation.",
    )

    raw_run_id = command[3]

    require(
        0 < len(raw_run_id) <= 19 and raw_run_id.isascii() and raw_run_id.isdecimal(),
        "Invalid Databricks run ID.",
    )

    run_id = int(raw_run_id)

    try:
        j.validate_run_id(run_id)

    except j.JobLedgerError:
        raise JobTransportError("Invalid Databricks run ID.") from None

    if command[2] == "get-run":
        expected = build_monitor_command(run_id)

    else:
        expected = build_cancel_command(run_id)

    require(
        command == expected,
        "Databricks run command reconstruction mismatch.",
    )

    return command


def validate_command(command):
    """Reject unexpected executable arguments."""

    require(
        isinstance(command, tuple) and len(command) >= 3,
        "Invalid Databricks command structure.",
    )

    if command[2] in ("get-run", "cancel-run"):
        return validate_run_command(command)

    # Preserve the existing submission validation.

    require(
        len(command) == 10,
        "Invalid Databricks command structure.",
    )

    require(
        command[:4]
        == (
            str(CLI_PATH),
            "jobs",
            "run-now",
            "--json",
        ),
        "Unexpected Databricks command.",
    )

    require(
        command[5:]
        == (
            "--no-wait",
            "--profile",
            h.AUTH_PROFILE,
            "--output",
            "json",
        ),
        "Unexpected Databricks command options.",
    )

    require(
        isinstance(command[4], str)
        and 0 < len(command[4].encode("utf-8")) <= h.MAX_REQUEST_BYTES,
        "Invalid Databricks request payload.",
    )

    try:
        request = p.parse_json(
            command[4].encode("utf-8"),
            "Databricks CLI request",
        )

    except Exception:
        raise JobTransportError("Invalid Databricks request JSON.") from None

    require(
        build_command(request) == command,
        "Databricks command reconstruction mismatch.",
    )

    return command


# ============================================================
# BOUNDED SUBPROCESS EXECUTION
# ============================================================


def terminate_process(process):
    """Attempt to terminate the local CLI process group."""

    try:
        os.killpg(process.pid, signal.SIGKILL)

    except ProcessLookupError:
        pass

    except OSError:
        pass

    try:
        process.wait(timeout=5)

    except (OSError, subprocess.TimeoutExpired):
        pass


def execute_cli(
    command,
    *,
    authorized=False,
):
    """Execute one bounded CLI invocation without shell access."""

    authorize(authorized)

    command = validate_command(command)

    # Block new submissions without disabling monitoring or cancellation.
    if command[2] == "run-now":
        require_pipeline_unpaused()

    validate_executable()

    environment = build_environment()

    stdout = bytearray()
    stderr = bytearray()

    deadline = time.monotonic() + SUBPROCESS_TIMEOUT_SECONDS

    process = None
    completed = False

    try:
        # Recheck authorization immediately before execution.
        authorize(authorized)

        if command[2] == "run-now":
            require_pipeline_unpaused()

        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            shell=False,
            env=environment,
            cwd="/",
            close_fds=True,
            start_new_session=True,
        )

        with selectors.DefaultSelector() as selector:
            selector.register(
                process.stdout,
                selectors.EVENT_READ,
                (stdout, MAX_STDOUT_BYTES),
            )

            selector.register(
                process.stderr,
                selectors.EVENT_READ,
                (stderr, MAX_STDERR_BYTES),
            )

            while selector.get_map():
                remaining = deadline - time.monotonic()

                require(
                    remaining > 0,
                    "Databricks CLI execution timed out.",
                )

                events = selector.select(timeout=remaining)

                require(
                    bool(events),
                    "Databricks CLI execution timed out.",
                )

                for key, _ in events:
                    buffer, maximum = key.data

                    read_size = min(
                        READ_CHUNK_BYTES,
                        maximum - len(buffer) + 1,
                    )

                    chunk = os.read(
                        key.fd,
                        read_size,
                    )

                    if not chunk:
                        selector.unregister(key.fileobj)

                        continue

                    require(
                        len(buffer) + len(chunk) <= maximum,
                        "Databricks CLI output limit exceeded.",
                    )

                    buffer.extend(chunk)

        remaining = deadline - time.monotonic()

        require(
            remaining > 0,
            "Databricks CLI execution timed out.",
        )

        return_code = process.wait(timeout=remaining)

        require(
            return_code == 0,
            "Databricks CLI returned an unsuccessful exit status.",
        )

        require(
            bool(stdout) or command[2] == "cancel-run",
            "Databricks CLI returned an empty response.",
        )

        completed = True

        # Never expose raw stderr.
        return bytes(stdout)

    except JobTransportError:
        raise

    except subprocess.TimeoutExpired:
        raise JobTransportError("Databricks CLI execution timed out.") from None

    except (OSError, ValueError):
        raise JobTransportError("Databricks CLI execution failed.") from None

    finally:
        if process is not None:
            if not completed:
                terminate_process(process)

            for stream in (
                process.stdout,
                process.stderr,
            ):
                if stream is not None:
                    stream.close()

        stdout.clear()
        stderr.clear()


# ============================================================
# RESPONSE VALIDATION
# ============================================================


def parse_submission_response(response):
    """Extract a strictly validated Databricks run ID."""

    require(
        type(response) is bytes and 0 < len(response) <= MAX_STDOUT_BYTES,
        "Invalid Databricks submission response.",
    )

    try:
        document = p.parse_json(
            response,
            "Databricks submission response",
        )

    except Exception:
        raise JobTransportError("Invalid Databricks submission JSON.") from None

    require(
        isinstance(document, dict),
        "Databricks submission response must be an object.",
    )

    require(
        set(document)
        in (
            {"run_id"},
            {"run_id", "number_in_job"},
        ),
        "Unexpected Databricks submission response schema.",
    )

    try:
        run_id = j.validate_run_id(document["run_id"])

    except j.JobLedgerError:
        raise JobTransportError("Invalid Databricks submission run ID.") from None

    if "number_in_job" in document:
        number = document["number_in_job"]

        require(
            type(number) is int and 0 < number <= 2**63 - 1,
            "Invalid Databricks job run number.",
        )

    return run_id


# ============================================================
# SUBMISSION COORDINATION
# ============================================================


def submit_daily_job(
    live_manifest,
    *,
    expected_plan_sha256,
    expected_request_sha256=None,
    expected_report_sha256=None,
    authorized=False,
    project_root=PROJECT_ROOT,
):
    """Validate, reserve and submit one daily Databricks job."""

    authorize(authorized)

    root = Path(project_root).absolute()

    checksum = h.validate_checksum(expected_plan_sha256)

    # Validate independent orchestration approvals.

    require(
        (expected_request_sha256 is None) == (expected_report_sha256 is None),
        "Request and report approvals must be supplied together.",
    )

    if expected_request_sha256 is not None:

        h.validate_checksum(expected_request_sha256)

        h.validate_checksum(expected_report_sha256)

    # Validate local CLI prerequisites before consuming
    # any persistent submission allowance.
    validate_executable()
    build_environment()

    # Never accept caller-supplied handoff evidence.
    # Reconstruct it from the original local artifacts.
    handoff = h.prepare_daily_handoff(
        live_manifest,
        expected_plan_sha256=checksum,
        authorized=authorized,
        project_root=root,
    )

    request = j.validate_handoff(handoff)

    # Bind the reconstructed handoff to the independently
    # approved orchestration evidence before consuming
    # any persistent submission allowance.

    if expected_request_sha256 is not None:

        require(
            handoff["request_sha256"] == expected_request_sha256,
            "Approved request checksum mismatch.",
        )

        require(
            handoff["report_sha256"] == expected_report_sha256,
            "Approved report checksum mismatch.",
        )

    command = build_command(request)

    validate_command(command)

    ledger_path = root / "data" / "metadata" / "databricks_job_ledger" / "usage.sqlite3"

    ledger = j.DatabricksJobLedger(ledger_path)

    scope = handoff["date_scope"]

    request_checksum = handoff["request_sha256"]

    # A missing ledger must fail closed.
    # Never initialize a ledger automatically.
    snapshot = ledger.snapshot()

    require(
        scope not in snapshot["jobs"],
        "Databricks job already registered. " "Inspect the ledger; do not retry.",
    )

    require(
        not any(
            job["status"] in j.BLOCKING_STATES for job in snapshot["jobs"].values()
        ),
        "Unresolved Databricks execution blocks submission.",
    )

    authorize(authorized)

    registered_checksum = ledger.register(
        handoff,
        authorized=True,
    )

    require(
        registered_checksum == request_checksum,
        "Registered request checksum mismatch.",
    )

    authorize(authorized)

    reserved_request = ledger.reserve_submission(
        scope,
        expected_request_sha256=request_checksum,
        authorized=True,
    )

    # From this point onward the submission allowance
    # has been consumed. Never refund or resubmit it.
    confirmed = False

    try:
        require(
            p.canonical(reserved_request) == p.canonical(request),
            "Reserved request differs from validated request.",
        )

        # Recheck the original completion evidence after
        # committing the submission reservation.
        fresh = h.prepare_daily_handoff(
            live_manifest,
            expected_plan_sha256=checksum,
            authorized=authorized,
            project_root=root,
        )

        require(
            p.canonical(fresh) == p.canonical(handoff),
            "Handoff evidence changed before submission.",
        )

        authorize(authorized)

        response = execute_cli(
            command,
            authorized=authorized,
        )

        run_id = parse_submission_response(response)

        # Persist the returned run ID even if environment
        # authorization was revoked during the CLI call.
        # This records evidence; it does not make a request.
        ledger.confirm_submission(
            run_id,
            authorized=True,
        )

        confirmed = True

        return SubmissionResult(
            job_id=h.JOB_ID,
            run_id=run_id,
            date_scope=scope,
            plan_sha256=checksum,
            request_sha256=request_checksum,
            status="SUBMITTED",
            ledger=ledger,
        )

    except BaseException as error:
        if not confirmed:
            try:
                # The ledger has no confirmed remote run ID
                # unless confirm_submission committed.
                # Read persistent state before marking it.
                current = ledger.snapshot()["jobs"][scope]

                if current["status"] in {
                    "SUBMISSION_RESERVED",
                    "SUBMITTED",
                }:
                    ledger.mark_uncertain(
                        run_id=current["run_id"],
                        authorized=True,
                    )

            except BaseException:
                # Preserve existing reservations even when
                # recording uncertainty itself fails.
                pass

        if isinstance(error, KeyboardInterrupt):
            raise KeyboardInterrupt(
                "Databricks submission interrupted. "
                "Inspect the ledger; do not retry."
            ) from None

        if isinstance(error, SystemExit):
            raise SystemExit(
                "Databricks submission stopped. " "Inspect the ledger; do not retry."
            ) from None

        raise JobTransportError(
            "Databricks submission outcome requires "
            "investigation. Inspect the ledger; do not retry."
        ) from None

# ============================================================
# EXPLICIT IDENTITY-PRESERVING RECOVERY (NEVER SCHEDULED)
# ============================================================


def authorize_recovery(*, authorized=False, recovery_authorized=False):
    """Require both existing transport and separate recovery approvals."""
    authorize(authorized)
    require(
        recovery_authorized is True,
        "Explicit Databricks recovery authorization required.",
    )
    require(
        LIVE_RECOVERY_READY is True,
        "Live Databricks recovery is not ready.",
    )
    require(
        os.environ.get(RECOVERY_AUTHORIZATION_ENV) == "true",
        "Databricks recovery environment authorization required.",
    )


def recover_daily_job(
    live_manifest,
    *,
    expected_plan_sha256,
    expected_request_sha256,
    expected_report_sha256,
    authorized=False,
    recovery_authorized=False,
    project_root=PROJECT_ROOT,
):
    """Reissue the same canonical request once, with no application retry.

    Does not extract, ingest, register a new job or automatically monitor.
    The recovery interlock must remain off until deployment verification,
    including the CLI's own retry behavior, is complete.
    """
    def check_authorization():
        authorize_recovery(
            authorized=authorized,
            recovery_authorized=recovery_authorized,
        )
        require_pipeline_unpaused()

    check_authorization()
    root = Path(project_root).absolute()
    for checksum in (
        expected_plan_sha256,
        expected_request_sha256,
        expected_report_sha256,
    ):
        h.validate_checksum(checksum)

    validate_executable()
    build_environment()
    handoff = h.prepare_daily_handoff(
        live_manifest,
        expected_plan_sha256=expected_plan_sha256,
        authorized=authorized,
        project_root=root,
    )
    request = j.validate_handoff(handoff)
    require(
        handoff["plan_sha256"] == expected_plan_sha256
        and handoff["request_sha256"] == expected_request_sha256
        and handoff["report_sha256"] == expected_report_sha256,
        "Recovery handoff approval mismatch.",
    )

    command = build_command(request)
    validate_command(command)

    ledger = j.DatabricksJobLedger(
        root / "data" / "metadata" / "databricks_job_ledger" / "usage.sqlite3"
    )
    scope = handoff["date_scope"]
    check_authorization()

    reserved_request = ledger.reserve_recovery(
        scope,
        expected_plan_sha256=expected_plan_sha256,
        expected_request_sha256=expected_request_sha256,
        expected_report_sha256=expected_report_sha256,
        authorized=True,
    )

    confirmed = False
    try:
        require(
            p.canonical(reserved_request) == p.canonical(request),
            "Reserved recovery request differs from handoff.",
        )
        fresh = h.prepare_daily_handoff(
            live_manifest,
            expected_plan_sha256=expected_plan_sha256,
            authorized=authorized,
            project_root=root,
        )
        require(
            p.canonical(fresh) == p.canonical(handoff),
            "Handoff evidence changed before recovery.",
        )
        check_authorization()

        # Exactly one application-level invocation. No loops or refunds.
        response = execute_cli(command, authorized=authorized)
        run_id = parse_submission_response(response)
        ledger.confirm_submission(run_id, authorized=True)
        confirmed = True

        return SubmissionResult(
            job_id=h.JOB_ID,
            run_id=run_id,
            date_scope=scope,
            plan_sha256=expected_plan_sha256,
            request_sha256=expected_request_sha256,
            status="SUBMITTED",
            ledger=ledger,
        )

    except BaseException as error:
        if not confirmed:
            try:
                current = ledger.snapshot()["jobs"][scope]
                if (
                    current["owner"] == ledger.owner
                    and current["status"] in {"SUBMISSION_RESERVED", "SUBMITTED"}
                ):
                    ledger.mark_uncertain(
                        run_id=current["run_id"],
                        authorized=True,
                    )
            except BaseException:
                # A committed reservation is never removed or refunded.
                pass

        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise

        raise JobTransportError(
            "Databricks recovery outcome requires manual review. Do not retry."
        ) from None
