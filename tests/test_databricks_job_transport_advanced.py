"""Advanced offline subprocess safety tests."""

import os
import socket
import subprocess
import sys
import time

from pathlib import Path
from unittest.mock import Mock

import pytest

from databricks_integration import job_transport as t
from databricks_integration import daily_handoff as h

from tests.test_daily_transport_advanced import environment
from tests.test_daily_handoff import successful_batch
from tests.test_databricks_job_ledger import evidence, RUN_ID

# ============================================================
# FIXTURES
# ============================================================


@pytest.fixture
def offline_cli(tmp_path, monkeypatch, evidence):
    """Use a temporary local script instead of Databricks."""

    executable = tmp_path / "offline-databricks"

    executable.write_text(
        f"#!{sys.executable}\n" "print('{\"run_id\":123456789}')\n",
        encoding="utf-8",
    )

    executable.chmod(0o700)

    monkeypatch.setattr(t, "CLI_PATH", executable)
    monkeypatch.setattr(t, "LIVE_TRANSPORT_READY", True)

    monkeypatch.setenv(t.AUTHORIZATION_ENV, "true")
    monkeypatch.setenv(h.AUTHORIZATION_ENV, "true")

    monkeypatch.setattr(
        t,
        "SUBPROCESS_TIMEOUT_SECONDS",
        5,
    )

    blocked = Mock(side_effect=AssertionError("Network execution is prohibited."))

    monkeypatch.setattr(
        socket,
        "create_connection",
        blocked,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect",
        blocked,
    )

    original_popen = subprocess.Popen
    processes = []

    def guarded_popen(command, *args, **kwargs):
        assert command[0] == str(executable)
        assert kwargs["shell"] is False
        assert kwargs["start_new_session"] is True
        assert kwargs["close_fds"] is True

        process = original_popen(
            command,
            *args,
            **kwargs,
        )

        processes.append(process)

        return process

    monkeypatch.setattr(
        t.subprocess,
        "Popen",
        guarded_popen,
    )

    command = t.build_command(evidence["request"])

    yield {
        "executable": executable,
        "command": command,
        "processes": processes,
        "root": tmp_path,
    }

    blocked.assert_not_called()

    for process in processes:
        try:
            assert process.poll() is not None
            assert process.stdout.closed
            assert process.stderr.closed

        finally:
            if process.poll() is None:
                t.terminate_process(process)


def write_script(env, body):
    env["executable"].write_text(
        f"#!{sys.executable}\n" + body + "\n",
        encoding="utf-8",
    )

    env["executable"].chmod(0o700)


def execute(env):
    return t.execute_cli(
        env["command"],
        authorized=True,
    )


def assert_process_stopped(env):
    assert len(env["processes"]) == 1

    process = env["processes"][0]

    assert process.poll() is not None
    assert process.stdout.closed
    assert process.stderr.closed


# ============================================================
# SUCCESSFUL LOCAL EXECUTION
# ============================================================


def test_real_local_subprocess_success(offline_cli):
    env = offline_cli

    response = execute(env)

    assert t.parse_submission_response(response) == RUN_ID

    assert_process_stopped(env)


def test_stdout_preserved_exactly(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n" "os.write(1, b'abc\\n123\\n')",
    )

    assert execute(env) == b"abc\n123\n"

    assert_process_stopped(env)


def test_stderr_not_returned(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n"
        "os.write(2, b'synthetic-sensitive-value')\n"
        "os.write(1, b'{\"run_id\":123456789}')",
    )

    response = execute(env)

    assert b"synthetic-sensitive-value" not in response

    assert t.parse_submission_response(response) == RUN_ID

    assert_process_stopped(env)


def test_subprocess_stdin_disabled(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import sys\n" "assert sys.stdin.read() == ''\n" "print('stdin-disabled')",
    )

    assert execute(env) == b"stdin-disabled\n"


def test_subprocess_working_directory(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n" "print(os.getcwd())",
    )

    assert execute(env) == b"/\n"


# ============================================================
# ENVIRONMENT ISOLATION
# ============================================================


def test_real_child_environment_isolation(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setenv(
        "OPENAQ_API_KEY",
        "synthetic-secret",
    )

    monkeypatch.setenv(
        "SUPABASE_S3_SECRET_ACCESS_KEY",
        "synthetic-secret",
    )

    monkeypatch.setenv(
        "TELEGRAM_BOT_TOKEN",
        "synthetic-secret",
    )

    monkeypatch.setenv(
        "DATABRICKS_TOKEN",
        "synthetic-secret",
    )

    write_script(
        env,
        "import os\n"
        "assert 'OPENAQ_API_KEY' not in os.environ\n"
        "assert 'SUPABASE_S3_SECRET_ACCESS_KEY' "
        "not in os.environ\n"
        "assert 'TELEGRAM_BOT_TOKEN' not in os.environ\n"
        "assert 'DATABRICKS_TOKEN' not in os.environ\n"
        "print('environment-isolated')",
    )

    assert execute(env) == b"environment-isolated\n"


def test_child_receives_expected_profile(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n" "print(os.environ['DATABRICKS_CONFIG_PROFILE'])",
    )

    assert execute(env) == (h.AUTH_PROFILE.encode("utf-8") + b"\n")


def test_child_receives_expected_workspace(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n" "print(os.environ['DATABRICKS_HOST'])",
    )

    assert execute(env) == (t.EXPECTED_WORKSPACE_HOST.encode("utf-8") + b"\n")


# ============================================================
# STDOUT LIMITS
# ============================================================


@pytest.mark.parametrize(
    "size",
    [1, 4096, 65535, 65536],
)
def test_stdout_within_limit(offline_cli, size):
    env = offline_cli

    write_script(
        env,
        "import sys\n" f"sys.stdout.buffer.write(b'x' * {size})",
    )

    response = execute(env)

    assert len(response) == size
    assert response == b"x" * size

    assert_process_stopped(env)


@pytest.mark.parametrize(
    "size",
    [65537, 131072, 1048576],
)
def test_stdout_limit_exceeded(offline_cli, size):
    env = offline_cli

    write_script(
        env,
        "import sys\n" f"sys.stdout.buffer.write(b'x' * {size})",
    )

    with pytest.raises(
        t.JobTransportError,
        match="output limit exceeded",
    ):
        execute(env)

    assert_process_stopped(env)


# ============================================================
# STDERR LIMITS
# ============================================================


@pytest.mark.parametrize(
    "size",
    [1, 4096, 65535, 65536],
)
def test_stderr_within_limit(offline_cli, size):
    env = offline_cli

    write_script(
        env,
        "import sys\n"
        f"sys.stderr.buffer.write(b'x' * {size})\n"
        "sys.stderr.flush()\n"
        "print('success')",
    )

    assert execute(env) == b"success\n"

    assert_process_stopped(env)


@pytest.mark.parametrize(
    "size",
    [65537, 131072, 1048576],
)
def test_stderr_limit_exceeded(offline_cli, size):
    env = offline_cli

    write_script(
        env,
        "import sys\n"
        f"sys.stderr.buffer.write(b'x' * {size})\n"
        "sys.stderr.flush()\n"
        "print('success')",
    )

    with pytest.raises(
        t.JobTransportError,
        match="output limit exceeded",
    ):
        execute(env)

    assert_process_stopped(env)


# ============================================================
# SIMULTANEOUS OUTPUT
# ============================================================


def test_simultaneous_stdout_and_stderr(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n"
        "import threading\n"
        "def emit(fd, value):\n"
        "    for _ in range(16):\n"
        "        os.write(fd, value * 4096)\n"
        "worker = threading.Thread("
        "target=emit, args=(2, b'y'))\n"
        "worker.start()\n"
        "emit(1, b'x')\n"
        "worker.join()",
    )

    response = execute(env)

    assert response == b"x" * 65536

    assert_process_stopped(env)


def test_continuous_output_is_bounded(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import os\n" "while True:\n" "    os.write(1, b'x' * 4096)",
    )

    with pytest.raises(
        t.JobTransportError,
        match="output limit exceeded",
    ):
        execute(env)

    assert_process_stopped(env)


# ============================================================
# TIMEOUT PROTECTION
# ============================================================


def test_silent_process_timeout(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setattr(
        t,
        "SUBPROCESS_TIMEOUT_SECONDS",
        0.5,
    )

    write_script(
        env,
        "import time\n" "time.sleep(30)",
    )

    started = time.monotonic()

    with pytest.raises(
        t.JobTransportError,
        match="timed out",
    ):
        execute(env)

    assert time.monotonic() - started < 10

    assert_process_stopped(env)


def test_timeout_after_partial_output(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setattr(
        t,
        "SUBPROCESS_TIMEOUT_SECONDS",
        0.5,
    )

    write_script(
        env,
        "import os\n"
        "import time\n"
        "os.write(1, b'partial-response')\n"
        "time.sleep(30)",
    )

    with pytest.raises(
        t.JobTransportError,
        match="timed out",
    ):
        execute(env)

    assert_process_stopped(env)


def test_timeout_after_output_pipes_close(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setattr(
        t,
        "SUBPROCESS_TIMEOUT_SECONDS",
        0.5,
    )

    write_script(
        env,
        "import os\n"
        "import time\n"
        "os.write(1, b'partial-response')\n"
        "os.close(1)\n"
        "os.close(2)\n"
        "time.sleep(30)",
    )

    with pytest.raises(
        t.JobTransportError,
        match="timed out",
    ):
        execute(env)

    assert_process_stopped(env)


def test_periodic_output_does_not_reset_deadline(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setattr(
        t,
        "SUBPROCESS_TIMEOUT_SECONDS",
        0.5,
    )

    write_script(
        env,
        "import os\n"
        "import time\n"
        "while True:\n"
        "    os.write(1, b'x')\n"
        "    time.sleep(0.05)",
    )

    with pytest.raises(
        t.JobTransportError,
        match="timed out",
    ):
        execute(env)

    assert_process_stopped(env)


# ============================================================
# PROCESS FAILURE
# ============================================================


@pytest.mark.parametrize(
    "exit_code",
    [1, 2, 42, 127],
)
def test_nonzero_exit_rejected(
    offline_cli,
    exit_code,
):
    env = offline_cli

    write_script(
        env,
        "import sys\n" "print('{\"run_id\":123456789}')\n" f"sys.exit({exit_code})",
    )

    with pytest.raises(
        t.JobTransportError,
        match="unsuccessful exit status",
    ):
        execute(env)

    assert_process_stopped(env)


def test_empty_stdout_rejected(offline_cli):
    env = offline_cli

    write_script(env, "pass")

    with pytest.raises(
        t.JobTransportError,
        match="empty response",
    ):
        execute(env)

    assert_process_stopped(env)


def test_stderr_only_rejected(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import sys\n" "sys.stderr.write('synthetic-warning')",
    )

    with pytest.raises(
        t.JobTransportError,
        match="empty response",
    ):
        execute(env)

    assert_process_stopped(env)


def test_process_start_failure(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    failure = Mock(side_effect=OSError("synthetic-sensitive-process-error"))

    monkeypatch.setattr(
        t.subprocess,
        "Popen",
        failure,
    )

    with pytest.raises(t.JobTransportError) as error:
        execute(env)

    assert "synthetic-sensitive" not in str(error.value)

    failure.assert_called_once()

    assert env["processes"] == []


def test_nonzero_exit_error_sanitized(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import sys\n" "sys.stderr.write('synthetic-secret-value')\n" "sys.exit(1)",
    )

    with pytest.raises(t.JobTransportError) as error:
        execute(env)

    assert "synthetic-secret-value" not in str(error.value)

    assert_process_stopped(env)


# ============================================================
# INTERRUPTION AND CLEANUP
# ============================================================


def test_keyboard_interrupt_terminates_process(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    write_script(
        env,
        "import time\n" "time.sleep(30)",
    )

    def interrupt(*args, **kwargs):
        raise KeyboardInterrupt()

    monkeypatch.setattr(
        t.selectors.DefaultSelector,
        "select",
        interrupt,
    )

    with pytest.raises(KeyboardInterrupt):
        execute(env)

    assert_process_stopped(env)


def test_read_failure_terminates_process(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    write_script(
        env,
        "import os\n" "import time\n" "os.write(1, b'response')\n" "time.sleep(30)",
    )

    original_popen = t.subprocess.Popen

    def failing_read(*args, **kwargs):
        raise OSError("Synthetic pipe failure.")

    def start_then_patch(*args, **kwargs):
        process = original_popen(*args, **kwargs)

        monkeypatch.setattr(
            t.os,
            "read",
            failing_read,
        )

        return process

    monkeypatch.setattr(
        t.subprocess,
        "Popen",
        start_then_patch,
    )

    with pytest.raises(
        t.JobTransportError,
        match="execution failed",
    ):
        execute(env)

    assert_process_stopped(env)


# ============================================================
# AUTHORIZATION BEFORE PROCESS CREATION
# ============================================================


def test_interlock_blocks_real_process(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setattr(
        t,
        "LIVE_TRANSPORT_READY",
        False,
    )

    with pytest.raises(
        t.JobTransportError,
        match="not ready",
    ):
        execute(env)

    assert env["processes"] == []


def test_unauthorized_process_not_created(offline_cli):
    env = offline_cli

    with pytest.raises(t.JobTransportError):
        t.execute_cli(
            env["command"],
            authorized=False,
        )

    assert env["processes"] == []


def test_tampered_command_never_executes(offline_cli):
    env = offline_cli

    command = env["command"] + ("--debug",)

    with pytest.raises(t.JobTransportError):
        t.execute_cli(
            command,
            authorized=True,
        )

    assert env["processes"] == []


def test_missing_executable_never_starts(offline_cli):
    env = offline_cli

    env["executable"].unlink()

    with pytest.raises(
        t.JobTransportError,
        match="unavailable",
    ):
        execute(env)

    assert env["processes"] == []


# ============================================================
# NO AUTOMATIC RETRIES
# ============================================================


def test_failed_process_invoked_only_once(offline_cli):
    env = offline_cli

    write_script(
        env,
        "import sys\n" "sys.exit(1)",
    )

    with pytest.raises(t.JobTransportError):
        execute(env)

    assert len(env["processes"]) == 1

    assert_process_stopped(env)


def test_timed_out_process_invoked_only_once(
    offline_cli,
    monkeypatch,
):
    env = offline_cli

    monkeypatch.setattr(
        t,
        "SUBPROCESS_TIMEOUT_SECONDS",
        0.5,
    )

    write_script(
        env,
        "import time\n" "time.sleep(30)",
    )

    with pytest.raises(t.JobTransportError):
        execute(env)

    assert len(env["processes"]) == 1

    assert_process_stopped(env)
