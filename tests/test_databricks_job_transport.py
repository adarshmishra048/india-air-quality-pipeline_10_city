"""Offline tests for guarded Databricks job submission."""

import copy
import json
import socket
import subprocess

from unittest.mock import Mock

import pytest

from databricks_integration import job_transport as t
from databricks_integration import job_ledger as j
from databricks_integration import daily_handoff as h

from supabase_integration import daily_ingestion as p

from tests.test_daily_transport_advanced import environment
from tests.test_daily_handoff import successful_batch

from tests.test_databricks_job_ledger import (
    evidence,
    RUN_ID,
)

# ============================================================
# FIXTURES
# ============================================================


@pytest.fixture(autouse=True)
def prohibit_real_execution(monkeypatch):
    """Prevent real subprocess and network execution."""

    blocked = Mock(side_effect=AssertionError("Real external execution is prohibited."))

    monkeypatch.setattr(subprocess, "Popen", blocked)
    monkeypatch.setattr(socket, "create_connection", blocked)
    monkeypatch.setattr(socket.socket, "connect", blocked)

    yield blocked

    blocked.assert_not_called()


@pytest.fixture
def authorized(monkeypatch):
    """Enable authorization only inside isolated tests."""

    monkeypatch.setattr(t, "LIVE_TRANSPORT_READY", True)

    monkeypatch.setenv(t.AUTHORIZATION_ENV, "true")
    monkeypatch.setenv(h.AUTHORIZATION_ENV, "true")

    return True


@pytest.fixture
def submission_environment(
    tmp_path,
    monkeypatch,
    evidence,
    authorized,
):
    root = tmp_path / "transport_project"

    ledger_path = root / "data" / "metadata" / "databricks_job_ledger" / "usage.sqlite3"

    ledger_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    j.initialize_job_ledger(
        ledger_path,
        authorized=True,
    )

    prepare = Mock(side_effect=lambda *args, **kwargs: (copy.deepcopy(evidence)))

    execute = Mock(return_value=json.dumps({"run_id": RUN_ID}).encode("utf-8"))

    monkeypatch.setattr(
        h,
        "prepare_daily_handoff",
        prepare,
    )

    monkeypatch.setattr(
        t,
        "execute_cli",
        execute,
    )

    monkeypatch.setattr(
        t,
        "validate_executable",
        lambda: str(t.CLI_PATH),
    )

    monkeypatch.setattr(
        t,
        "build_environment",
        lambda: {"HOME": str(root)},
    )

    return {
        "root": root,
        "ledger_path": ledger_path,
        "ledger": j.DatabricksJobLedger(ledger_path),
        "evidence": evidence,
        "prepare": prepare,
        "execute": execute,
        "manifest": root / "synthetic_manifest.json",
    }


def submit(env, *, authorized=True, checksum=None):
    return t.submit_daily_job(
        env["manifest"],
        expected_plan_sha256=(
            checksum if checksum is not None else env["evidence"]["plan_sha256"]
        ),
        authorized=authorized,
        project_root=env["root"],
    )


def job_state(env):
    return env["ledger"].snapshot()["jobs"][env["evidence"]["date_scope"]]


# ============================================================
# AUTHORIZATION
# ============================================================


@pytest.mark.parametrize(
    "value",
    [False, None, 0, 1, "true", "True"],
)
def test_explicit_authorization_required(
    authorized,
    value,
):
    with pytest.raises(
        t.JobTransportError,
        match="Explicit",
    ):
        t.authorize(value)


@pytest.mark.parametrize(
    "value",
    ["", "false", "True", "1", " true"],
)
def test_environment_authorization_required(
    authorized,
    monkeypatch,
    value,
):
    monkeypatch.setenv(t.AUTHORIZATION_ENV, value)

    with pytest.raises(
        t.JobTransportError,
        match="environment authorization",
    ):
        t.authorize(True)


def test_missing_environment_authorization(
    authorized,
    monkeypatch,
):
    monkeypatch.delenv(
        t.AUTHORIZATION_ENV,
        raising=False,
    )

    with pytest.raises(t.JobTransportError):
        t.authorize(True)


def test_development_interlock(
    authorized,
    monkeypatch,
):
    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    with pytest.raises(
        t.JobTransportError,
        match="not ready",
    ):
        t.authorize(True)


def test_handoff_authorization_required(
    authorized,
    monkeypatch,
):
    monkeypatch.delenv(
        h.AUTHORIZATION_ENV,
        raising=False,
    )

    with pytest.raises(h.DailyHandoffError):
        t.authorize(True)


def test_valid_authorization(authorized):
    t.authorize(True)


# ============================================================
# RESTRICTED CLI ENVIRONMENT
# ============================================================


def test_environment_configuration(monkeypatch):
    monkeypatch.setenv("HOME", "/tmp/offline-home")

    env = t.build_environment()

    assert env["HOME"] == "/tmp/offline-home"

    assert env["DATABRICKS_HOST"] == (t.EXPECTED_WORKSPACE_HOST)

    assert env["DATABRICKS_AUTH_TYPE"] == ("databricks-cli")

    assert env["DATABRICKS_CONFIG_PROFILE"] == (h.AUTH_PROFILE)

    assert env["PATH"] == ("/usr/local/bin:/usr/bin:/bin")


@pytest.mark.parametrize(
    "name",
    [
        "DATABRICKS_TOKEN",
        "DATABRICKS_CLIENT_SECRET",
        "DATABRICKS_CLIENT_ID",
        "DATABRICKS_CONFIG_FILE",
        "OPENAQ_API_KEY",
        "SUPABASE_S3_SECRET_ACCESS_KEY",
        "TELEGRAM_BOT_TOKEN",
        "AWS_SECRET_ACCESS_KEY",
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "ALL_PROXY",
        "http_proxy",
        "https_proxy",
        "LD_PRELOAD",
        "PYTHONPATH",
    ],
)
def test_sensitive_environment_not_inherited(
    monkeypatch,
    name,
):
    monkeypatch.setenv(
        name,
        "synthetic-offline-value",
    )

    assert name not in t.build_environment()


def test_workspace_override_rejected(monkeypatch):
    monkeypatch.setenv(
        "DATABRICKS_HOST",
        "https://unexpected.invalid",
    )

    assert t.build_environment()["DATABRICKS_HOST"] == t.EXPECTED_WORKSPACE_HOST


def test_profile_override_rejected(monkeypatch):
    monkeypatch.setenv(
        "DATABRICKS_CONFIG_PROFILE",
        "unexpected-profile",
    )

    assert t.build_environment()["DATABRICKS_CONFIG_PROFILE"] == h.AUTH_PROFILE


def test_missing_home_rejected(monkeypatch):
    monkeypatch.delenv("HOME", raising=False)

    with pytest.raises(
        t.JobTransportError,
        match="home directory",
    ):
        t.build_environment()


# ============================================================
# EXECUTABLE VALIDATION
# ============================================================


def test_relative_executable_rejected(monkeypatch):
    monkeypatch.setattr(
        t,
        "CLI_PATH",
        t.Path("databricks"),
    )

    with pytest.raises(
        t.JobTransportError,
        match="absolute",
    ):
        t.validate_executable()


def test_missing_executable_rejected(
    tmp_path,
    monkeypatch,
):
    monkeypatch.setattr(
        t,
        "CLI_PATH",
        tmp_path / "missing",
    )

    with pytest.raises(
        t.JobTransportError,
        match="unavailable",
    ):
        t.validate_executable()


def test_nonexecutable_file_rejected(
    tmp_path,
    monkeypatch,
):
    executable = tmp_path / "offline-cli"

    executable.write_text("offline")
    executable.chmod(0o600)

    monkeypatch.setattr(t, "CLI_PATH", executable)

    with pytest.raises(t.JobTransportError):
        t.validate_executable()


def test_executable_file_accepted(
    tmp_path,
    monkeypatch,
):
    executable = tmp_path / "offline-cli"

    executable.write_text("offline")
    executable.chmod(0o700)

    monkeypatch.setattr(t, "CLI_PATH", executable)

    assert t.validate_executable() == str(executable)


# ============================================================
# COMMAND VALIDATION
# ============================================================


def test_deterministic_command(evidence):
    request = evidence["request"]

    first = t.build_command(request)
    second = t.build_command(request)

    assert first == second

    assert len(first) == 10

    assert first[:4] == (
        str(t.CLI_PATH),
        "jobs",
        "run-now",
        "--json",
    )

    assert first[4] == p.canonical(request).decode("utf-8")

    assert first[5:] == (
        "--no-wait",
        "--profile",
        h.AUTH_PROFILE,
        "--output",
        "json",
    )


def test_valid_command(evidence):
    command = t.build_command(evidence["request"])

    assert t.validate_command(command) == command


@pytest.mark.parametrize(
    "index, replacement",
    [
        (0, "/bin/bash"),
        (1, "clusters"),
        (2, "delete"),
        (3, "--unexpected"),
        (4, "invalid-json"),
        (5, "--wait"),
        (6, "--debug"),
        (7, "DEFAULT"),
        (8, "--log-file"),
        (9, "text"),
    ],
)
def test_modified_command_rejected(
    evidence,
    index,
    replacement,
):
    command = list(t.build_command(evidence["request"]))

    command[index] = replacement

    with pytest.raises(t.JobTransportError):
        t.validate_command(tuple(command))


def test_extra_command_argument_rejected(evidence):
    command = t.build_command(evidence["request"])

    with pytest.raises(t.JobTransportError):
        t.validate_command(command + ("--debug",))


def test_missing_command_argument_rejected(evidence):
    command = t.build_command(evidence["request"])

    with pytest.raises(t.JobTransportError):
        t.validate_command(command[:-1])


def test_noncanonical_command_payload_rejected(evidence):
    command = list(t.build_command(evidence["request"]))

    command[4] += " "

    with pytest.raises(
        t.JobTransportError,
        match="reconstruction mismatch",
    ):
        t.validate_command(tuple(command))


def test_oversized_command_payload_rejected(evidence):
    command = list(t.build_command(evidence["request"]))

    command[4] = "x" * (h.MAX_REQUEST_BYTES + 1)

    with pytest.raises(
        t.JobTransportError,
        match="Invalid Databricks request payload",
    ):
        t.validate_command(tuple(command))


def test_positional_job_id_with_json_rejected(evidence):
    """The installed CLI rejects positional arguments with --json."""

    command = t.build_command(evidence["request"])

    incompatible = (
        command[:3]
        + (str(h.JOB_ID),)
        + command[3:]
    )

    with pytest.raises(
        t.JobTransportError,
        match="Invalid Databricks command structure",
    ):
        t.validate_command(incompatible)


def test_json_only_submission_preserves_request(evidence):
    request = evidence["request"]
    command = t.build_command(request)

    assert len(command) == 10
    assert command[3] == "--json"
    assert str(h.JOB_ID) not in command

    decoded = p.parse_json(
        command[4].encode("utf-8"),
        "Regression request",
    )

    assert decoded == request
    assert decoded["job_id"] == h.JOB_ID

    assert decoded["idempotency_token"] == (
        request["idempotency_token"]
    )

    assert decoded["job_parameters"] == (
        request["job_parameters"]
    )

    assert p.sha256(p.canonical(decoded)) == (
        p.sha256(p.canonical(request))
    )

    assert t.validate_command(command) == command


@pytest.mark.parametrize(
    "payload",
    [
        "invalid-json",
        "{",
        '{"job_id":',
        '{"job_id":1,"job_id":2}',
        '{"value":NaN}',
    ],
)
def test_malformed_command_json_is_sanitized(
    evidence,
    payload,
):
    command = list(t.build_command(evidence["request"]))

    command[4] = payload

    with pytest.raises(
        t.JobTransportError,
        match="Invalid Databricks request JSON",
    ) as captured:
        t.validate_command(tuple(command))

    assert payload not in str(captured.value)


def test_invalid_request_rejected(evidence):
    request = copy.deepcopy(evidence["request"])

    request["job_id"] = 1

    with pytest.raises(j.JobLedgerError):
        t.build_command(request)


# ============================================================
# RESPONSE VALIDATION
# ============================================================


def test_valid_submission_response():
    assert t.parse_submission_response(b'{"run_id":123456789}') == RUN_ID


def test_response_with_run_number():
    assert (
        t.parse_submission_response(b'{"run_id":123456789,"number_in_job":1}') == RUN_ID
    )


@pytest.mark.parametrize(
    "response",
    [
        None,
        "",
        b"",
        b"not-json",
        b"null",
        b"[]",
        b"123",
        b"{}",
        b'{"run_id":null}',
        b'{"run_id":true}',
        b'{"run_id":false}',
        b'{"run_id":0}',
        b'{"run_id":-1}',
        b'{"run_id":"123"}',
        b'{"run_id":1.5}',
        b'{"run_id":9223372036854775808}',
        b'{"run_id":1,"run_id":2}',
        b'{"run_id":NaN}',
        b'{"run_id":Infinity}',
        b'{"run_id":1,"unexpected":true}',
        b'{"run_id":1,"number_in_job":0}',
        b'{"run_id":1,"number_in_job":true}',
        b'{"run_id":1,"number_in_job":"1"}',
        b'{"run_id":1,"number_in_job":-1}',
        b"\xff\xfe",
        b"x" * (t.MAX_STDOUT_BYTES + 1),
    ],
)
def test_invalid_submission_response(response):
    with pytest.raises(t.JobTransportError):
        t.parse_submission_response(response)


# ============================================================
# SUBMISSION COORDINATION
# ============================================================


def test_successful_submission(submission_environment):
    env = submission_environment

    result = submit(env)

    assert result.job_id == h.JOB_ID
    assert result.run_id == RUN_ID
    assert result.status == "SUBMITTED"

    assert result.date_scope == (env["evidence"]["date_scope"])

    assert result.plan_sha256 == (env["evidence"]["plan_sha256"])

    assert result.request_sha256 == (env["evidence"]["request_sha256"])

    assert result.automatic_retry_enabled is False

    assert job_state(env)["status"] == "SUBMITTED"

    assert job_state(env)["submission_attempts"] == 1

    assert env["prepare"].call_count == 2

    env["execute"].assert_called_once()


def test_reservation_precedes_cli(submission_environment):
    env = submission_environment

    def inspect_reservation(*args, **kwargs):
        job = job_state(env)

        assert job["status"] == "SUBMISSION_RESERVED"
        assert job["submission_attempts"] == 1
        assert job["run_id"] is None

        return b'{"run_id":123456789}'

    env["execute"].side_effect = inspect_reservation

    result = submit(env)

    assert result.status == "SUBMITTED"


def test_execution_ownership_retained(
    submission_environment,
):
    env = submission_environment

    result = submit(env)

    assert result.ledger.owner == job_state(env)["owner"]

    result.ledger.reserve_monitor(
        RUN_ID,
        authorized=True,
    )

    assert job_state(env)["monitor_pending"] is True


def test_unauthorized_submission_no_reservation(
    submission_environment,
):
    env = submission_environment

    with pytest.raises(t.JobTransportError):
        submit(env, authorized=False)

    assert env["ledger"].snapshot()["jobs"] == {}

    env["prepare"].assert_not_called()
    env["execute"].assert_not_called()


def test_disabled_transport_no_reservation(
    submission_environment,
    monkeypatch,
):
    env = submission_environment

    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert env["ledger"].snapshot()["jobs"] == {}

    env["execute"].assert_not_called()


def test_missing_ledger_fails_closed(
    submission_environment,
):
    env = submission_environment

    env["ledger_path"].unlink()

    with pytest.raises(j.JobLedgerError):
        submit(env)

    assert not env["ledger_path"].exists()

    env["execute"].assert_not_called()


def test_invalid_checksum_no_reservation(
    submission_environment,
):
    env = submission_environment

    with pytest.raises(h.DailyHandoffError):
        submit(env, checksum="invalid")

    assert env["ledger"].snapshot()["jobs"] == {}

    env["execute"].assert_not_called()


def test_failed_handoff_no_reservation(
    submission_environment,
):
    env = submission_environment

    env["prepare"].side_effect = h.DailyHandoffError("Synthetic validation failure.")

    with pytest.raises(h.DailyHandoffError):
        submit(env)

    assert env["ledger"].snapshot()["jobs"] == {}

    env["execute"].assert_not_called()


def test_duplicate_submission_blocked(
    submission_environment,
):
    env = submission_environment

    submit(env)

    before = env["ledger"].snapshot()

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert env["ledger"].snapshot() == before

    env["execute"].assert_called_once()


# ============================================================
# UNCERTAIN SUBMISSION HANDLING
# ============================================================


@pytest.mark.parametrize(
    "failure",
    [
        t.JobTransportError("Synthetic timeout."),
        OSError("Synthetic process failure."),
        RuntimeError("Synthetic unexpected failure."),
    ],
)
def test_cli_failure_preserves_reservation(
    submission_environment,
    failure,
):
    env = submission_environment

    env["execute"].side_effect = failure

    with pytest.raises(
        t.JobTransportError,
        match="do not retry",
    ):
        submit(env)

    job = job_state(env)

    assert job["status"] == "UNCERTAIN"
    assert job["submission_attempts"] == 1
    assert job["run_id"] is None

    env["execute"].assert_called_once()


def test_invalid_response_preserves_reservation(
    submission_environment,
):
    env = submission_environment

    env["execute"].return_value = b'{"run_id":false}'

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert job_state(env)["status"] == "UNCERTAIN"

    assert job_state(env)["submission_attempts"] == 1

    env["execute"].assert_called_once()


def test_changed_handoff_blocks_cli(
    submission_environment,
):
    env = submission_environment

    original = copy.deepcopy(env["evidence"])
    changed = copy.deepcopy(original)

    changed["total_measurements"] += 1

    env["prepare"].side_effect = [
        original,
        changed,
    ]

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert job_state(env)["status"] == "UNCERTAIN"

    assert job_state(env)["submission_attempts"] == 1

    env["execute"].assert_not_called()


def test_second_handoff_failure_blocks_cli(
    submission_environment,
):
    env = submission_environment

    env["prepare"].side_effect = [
        copy.deepcopy(env["evidence"]),
        h.DailyHandoffError("Evidence unavailable."),
    ]

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert job_state(env)["status"] == "UNCERTAIN"

    env["execute"].assert_not_called()


def test_interrupted_submission(
    submission_environment,
):
    env = submission_environment

    env["execute"].side_effect = KeyboardInterrupt()

    with pytest.raises(
        KeyboardInterrupt,
        match="do not retry",
    ):
        submit(env)

    assert job_state(env)["status"] == "UNCERTAIN"

    env["execute"].assert_called_once()


def test_system_exit_preserves_reservation(
    submission_environment,
):
    env = submission_environment

    env["execute"].side_effect = SystemExit(1)

    with pytest.raises(SystemExit):
        submit(env)

    assert job_state(env)["status"] == "UNCERTAIN"

    env["execute"].assert_called_once()


def test_uncertain_submission_cannot_retry(
    submission_environment,
):
    env = submission_environment

    env["execute"].side_effect = t.JobTransportError("Synthetic ambiguous failure.")

    with pytest.raises(t.JobTransportError):
        submit(env)

    before = env["ledger"].snapshot()

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert env["ledger"].snapshot() == before

    env["execute"].assert_called_once()


def test_submission_error_is_sanitized(
    submission_environment,
):
    env = submission_environment

    sensitive = "synthetic-secret-not-for-logging"

    env["execute"].side_effect = RuntimeError(sensitive)

    with pytest.raises(t.JobTransportError) as error:
        submit(env)

    assert sensitive not in str(error.value)


def test_authorization_revoked_during_cli(
    submission_environment,
    monkeypatch,
):
    env = submission_environment

    def revoke(*args, **kwargs):
        monkeypatch.delenv(
            t.AUTHORIZATION_ENV,
            raising=False,
        )

        return b'{"run_id":123456789}'

    env["execute"].side_effect = revoke

    result = submit(env)

    assert result.run_id == RUN_ID

    assert job_state(env)["status"] == "SUBMITTED"


def test_confirmation_failure_preserves_reservation(
    submission_environment,
    monkeypatch,
):
    env = submission_environment

    def fail_confirmation(*args, **kwargs):
        raise j.JobLedgerError("Synthetic confirmation failure.")

    monkeypatch.setattr(
        j.DatabricksJobLedger,
        "confirm_submission",
        fail_confirmation,
    )

    with pytest.raises(t.JobTransportError):
        submit(env)

    assert job_state(env)["status"] == "UNCERTAIN"

    assert job_state(env)["submission_attempts"] == 1

    env["execute"].assert_called_once()


def test_uncertainty_recording_failure(
    submission_environment,
    monkeypatch,
):
    env = submission_environment

    env["execute"].side_effect = t.JobTransportError("Synthetic CLI failure.")

    def fail_recording(*args, **kwargs):
        raise j.JobLedgerError("Synthetic ledger write failure.")

    monkeypatch.setattr(
        j.DatabricksJobLedger,
        "mark_uncertain",
        fail_recording,
    )

    with pytest.raises(
        t.JobTransportError,
        match="do not retry",
    ):
        submit(env)

    assert job_state(env)["status"] == ("SUBMISSION_RESERVED")

    assert job_state(env)["submission_attempts"] == 1

    env["execute"].assert_called_once()
