"""Tests for compatibility reports and CLI execution."""

import ast
import json
import sys

from pathlib import Path
from unittest.mock import Mock

import pytest

from scripts.integration import compatibility_reports as reports
from scripts.integration import compatibility_runner as runner
from scripts.integration import (
    verify_supabase_s3_compatibility as entrypoint,
)

from supabase_integration.s3_config import SupabaseS3Config

TEST_RUN_ID = "20261226T120000123456Z_abcdef123456"

TEST_ENDPOINT = "https://abcdefghijklmnopqrst.storage.supabase.co" "/storage/v1/s3"


# ============================================================
# FIXTURES AND NETWORK PROTECTION
# ============================================================


@pytest.fixture(autouse=True)
def block_network(monkeypatch):
    blocked = Mock(side_effect=AssertionError("Real network access is prohibited."))

    monkeypatch.setattr("boto3.client", blocked)

    monkeypatch.setattr(
        "requests.sessions.Session.request",
        blocked,
    )

    monkeypatch.delenv(
        entrypoint.CLOUD_EXECUTION_ENV_VAR,
        raising=False,
    )

    monkeypatch.delenv(
        "SUPABASE_COMPATIBILITY_TELEGRAM_ENABLED",
        raising=False,
    )

    yield

    blocked.assert_not_called()


@pytest.fixture
def report_directory(tmp_path, monkeypatch):
    directory = tmp_path / "compatibility_reports"

    monkeypatch.setattr(
        reports,
        "REPORT_DIRECTORY",
        directory,
    )

    return directory


@pytest.fixture
def report():
    return {
        "provider": "supabase",
        "run_id": TEST_RUN_ID,
        "execution_status": "success",
        "failure_category": None,
        "scenario_count": 5,
        "scenarios_passed": 5,
        "scenarios_failed": 0,
        "scenarios_not_run": 0,
        "scenarios": {
            name: {
                "status": "passed",
                "error_category": None,
                "http_status": None,
            }
            for name, _ in runner.COMPATIBILITY_SCENARIOS
        },
        "operation_budget": {
            "unique_objects": 5,
            "upload_attempts": 6,
            "read_attempts": 10,
            "total_requests": 16,
            "deletion_allowed": False,
        },
        "notifications": {
            "started_sent": False,
            "final_sent": False,
        },
    }


@pytest.fixture
def config(monkeypatch):
    monkeypatch.setattr(
        entrypoint,
        "EXPECTED_ENDPOINT",
        TEST_ENDPOINT,
    )

    return SupabaseS3Config(
        endpoint=TEST_ENDPOINT,
        region="ap-northeast-1",
        bucket="air-quality-raw",
        access_key_id="synthetic-access-key",
        secret_access_key="synthetic-secret-key",
    )


@pytest.fixture
def mocked_runner(
    monkeypatch,
    config,
    report,
):
    monkeypatch.setattr(
        entrypoint,
        "load_supabase_config",
        Mock(return_value=config),
    )

    mocked = Mock(return_value=report)

    monkeypatch.setattr(
        runner,
        "run_compatibility_tests",
        mocked,
    )

    return mocked


# ============================================================
# SOURCE CODE VALIDATION
# ============================================================


def test_no_duplicate_report_definitions():
    source = Path(reports.__file__).read_text(encoding="utf-8")

    tree = ast.parse(source)

    definitions = [
        node.name
        for node in tree.body
        if isinstance(
            node,
            (ast.FunctionDef, ast.ClassDef),
        )
    ]

    assert definitions.count("CompatibilityReportError") == 1

    assert definitions.count("save_compatibility_report") == 1


# ============================================================
# REPORT PERSISTENCE
# ============================================================


@pytest.mark.parametrize(
    "status",
    ["success", "failed"],
)
def test_save_report(
    report_directory,
    report,
    status,
):
    report["execution_status"] = status

    path = reports.save_compatibility_report(report)

    assert path == (report_directory / f"{TEST_RUN_ID}.json")

    assert path.is_file()

    saved = json.loads(path.read_text(encoding="utf-8"))

    assert saved == report


def test_report_overwrite_blocked(
    report_directory,
    report,
):
    path = reports.save_compatibility_report(report)

    original = path.read_bytes()

    report["execution_status"] = "failed"

    with pytest.raises(
        reports.CompatibilityReportError,
        match="already exists",
    ):
        reports.save_compatibility_report(report)

    assert path.read_bytes() == original


@pytest.mark.parametrize(
    "value",
    [None, [], "", 123, True],
)
def test_invalid_report_type(
    report_directory,
    value,
):
    with pytest.raises(reports.CompatibilityReportError):
        reports.save_compatibility_report(value)

    assert not report_directory.exists()


@pytest.mark.parametrize(
    "run_id",
    [
        None,
        "",
        "../production",
        "../../outside",
        "invalid",
        123,
    ],
)
def test_invalid_run_id(
    report_directory,
    report,
    run_id,
):
    report["run_id"] = run_id

    with pytest.raises(reports.CompatibilityReportError):
        reports.save_compatibility_report(report)

    assert not report_directory.exists()


@pytest.mark.parametrize(
    "provider",
    ["aws", "cloudflare", "", None, 123],
)
def test_invalid_provider(
    report_directory,
    report,
    provider,
):
    report["provider"] = provider

    with pytest.raises(reports.CompatibilityReportError):
        reports.save_compatibility_report(report)

    assert not report_directory.exists()


@pytest.mark.parametrize(
    "status",
    [
        None,
        "",
        "started",
        "unknown",
        True,
        123,
        [],
        {},
    ],
)
def test_invalid_execution_status(
    report_directory,
    report,
    status,
):
    report["execution_status"] = status

    with pytest.raises(reports.CompatibilityReportError):
        reports.save_compatibility_report(report)

    assert not report_directory.exists()


@pytest.mark.parametrize(
    "value",
    [
        object(),
        b"invalid-json",
        float("nan"),
        float("inf"),
        float("-inf"),
    ],
)
def test_serialization_failure(
    report_directory,
    report,
    value,
):
    report["invalid_value"] = value

    with pytest.raises(
        reports.CompatibilityReportError,
        match="serialization failed",
    ):
        reports.save_compatibility_report(report)

    assert not report_directory.exists()


def test_directory_creation_failure(
    report_directory,
    report,
):
    report_directory.write_text(
        "not a directory",
        encoding="utf-8",
    )

    with pytest.raises(reports.CompatibilityReportError):
        reports.save_compatibility_report(report)


def test_failed_write_cleanup(
    report_directory,
    report,
    monkeypatch,
):
    monkeypatch.setattr(
        reports.os,
        "fsync",
        Mock(side_effect=OSError("synthetic-sensitive-error")),
    )

    with pytest.raises(reports.CompatibilityReportError) as error:
        reports.save_compatibility_report(report)

    assert "synthetic-sensitive-error" not in str(error.value)

    assert not (report_directory / f"{TEST_RUN_ID}.json").exists()


# ============================================================
# MAIN ENTRY POINT
# ============================================================


def test_dry_run(
    mocked_runner,
    report_directory,
    monkeypatch,
    capsys,
):
    monkeypatch.setattr(
        sys,
        "argv",
        ["compatibility"],
    )

    entrypoint.main()

    output = capsys.readouterr().out

    assert "Cloud execution authorized: False" in output
    assert "Cloud execution implemented: True" in output
    assert "Supabase API requests made: 0" in output

    mocked_runner.assert_not_called()

    assert not report_directory.exists()


def test_flag_without_authorization(
    mocked_runner,
    report_directory,
    monkeypatch,
):
    monkeypatch.setattr(
        sys,
        "argv",
        [
            "compatibility",
            entrypoint.CLOUD_EXECUTION_FLAG,
        ],
    )

    with pytest.raises(entrypoint.CompatibilityTestError):
        entrypoint.main()

    mocked_runner.assert_not_called()

    assert not report_directory.exists()


def test_environment_without_flag(
    mocked_runner,
    report_directory,
    monkeypatch,
):
    monkeypatch.setenv(
        entrypoint.CLOUD_EXECUTION_ENV_VAR,
        "true",
    )

    monkeypatch.setattr(
        sys,
        "argv",
        ["compatibility"],
    )

    entrypoint.main()

    mocked_runner.assert_not_called()

    assert not report_directory.exists()


@pytest.fixture
def authorized_cli(monkeypatch):
    monkeypatch.setenv(
        entrypoint.CLOUD_EXECUTION_ENV_VAR,
        "true",
    )

    monkeypatch.setattr(
        sys,
        "argv",
        [
            "compatibility",
            entrypoint.CLOUD_EXECUTION_FLAG,
        ],
    )


def test_successful_authorized_entrypoint(
    authorized_cli,
    mocked_runner,
    report_directory,
    report,
    capsys,
):
    entrypoint.main()

    mocked_runner.assert_called_once()

    path = report_directory / f"{TEST_RUN_ID}.json"

    assert path.is_file()

    assert json.loads(path.read_text(encoding="utf-8")) == report

    output = capsys.readouterr().out

    assert "Execution status: success" in output
    assert "Report persistence: SUCCESS" in output


def test_failed_execution_exit_code(
    authorized_cli,
    mocked_runner,
    report_directory,
    report,
    capsys,
):
    report["execution_status"] = "failed"
    report["failure_category"] = "provider_failure"

    report["scenarios"]["metadata"] = {
        "status": "failed",
        "error_category": "request_rejected",
        "http_status": 400,
    }

    for name in report["scenarios"]:
        if name != "metadata":
            report["scenarios"][name]["status"] = "not_run"

    report["scenarios_passed"] = 0
    report["scenarios_failed"] = 1
    report["scenarios_not_run"] = 4

    with pytest.raises(SystemExit) as error:
        entrypoint.main()

    assert error.value.code == 1

    path = report_directory / f"{TEST_RUN_ID}.json"

    assert path.is_file()

    output = capsys.readouterr().out

    assert "Execution status: failed" in output
    assert "HTTP status: 400" in output
    assert "Report persistence: SUCCESS" in output


def test_report_failure_exit_code(
    authorized_cli,
    mocked_runner,
    monkeypatch,
    capsys,
):
    mocked_save = Mock(
        side_effect=reports.CompatibilityReportError("synthetic-persistence-error")
    )

    monkeypatch.setattr(
        reports,
        "save_compatibility_report",
        mocked_save,
    )

    with pytest.raises(SystemExit) as error:
        entrypoint.main()

    assert error.value.code == 1

    mocked_runner.assert_called_once()
    mocked_save.assert_called_once()

    output = capsys.readouterr().out

    assert "Report persistence: FAILED" in output

    assert "Do not automatically rerun cloud testing." in output

    assert "synthetic-persistence-error" not in output
