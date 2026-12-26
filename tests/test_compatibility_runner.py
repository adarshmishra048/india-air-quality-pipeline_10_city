"""Automated tests for compatibility execution orchestration."""

from unittest.mock import Mock

import pytest

from scripts.integration import compatibility_runner as module

from scripts.integration.verify_supabase_s3_compatibility import (
    CLOUD_EXECUTION_ENV_VAR,
    CLOUD_EXECUTION_FLAG,
    parse_arguments,
    build_test_key,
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

    yield

    blocked.assert_not_called()


@pytest.fixture
def config(monkeypatch):
    monkeypatch.setattr(
        "scripts.integration." "verify_supabase_s3_compatibility.EXPECTED_ENDPOINT",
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
def arguments(monkeypatch):
    monkeypatch.setenv(
        CLOUD_EXECUTION_ENV_VAR,
        "true",
    )

    return parse_arguments(
        [
            CLOUD_EXECUTION_FLAG,
        ]
    )


@pytest.fixture
def dependencies(monkeypatch):
    client = Mock()

    client_factory = Mock(
        return_value=client,
    )

    notification = Mock(
        return_value=True,
    )

    scenarios = tuple(
        (name, Mock(return_value="passed"))
        for name, _ in module.COMPATIBILITY_SCENARIOS
    )

    monkeypatch.setattr(
        module,
        "build_controlled_s3_client",
        client_factory,
    )

    monkeypatch.setattr(
        module,
        "send_compatibility_notification",
        notification,
    )

    monkeypatch.setattr(
        module,
        "generate_test_run_id",
        lambda: TEST_RUN_ID,
    )

    monkeypatch.setattr(
        module,
        "COMPATIBILITY_SCENARIOS",
        scenarios,
    )

    return {
        "client": client,
        "client_factory": client_factory,
        "notification": notification,
        "scenarios": scenarios,
    }


# ============================================================
# SUCCESSFUL EXECUTION
# ============================================================


def test_successful_execution(
    config,
    arguments,
    dependencies,
):
    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["provider"] == "supabase"
    assert report["run_id"] == TEST_RUN_ID
    assert report["execution_status"] == "success"
    assert report["failure_category"] is None

    assert report["scenario_count"] == 5
    assert report["scenarios_passed"] == 5
    assert report["scenarios_failed"] == 0
    assert report["scenarios_not_run"] == 0

    for _, scenario in dependencies["scenarios"]:
        scenario.assert_called_once()


def test_client_created_once(
    config,
    arguments,
    dependencies,
):
    module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    dependencies["client_factory"].assert_called_once_with(
        config=config,
        arguments=arguments,
    )


def test_success_notifications(
    config,
    arguments,
    dependencies,
):
    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    calls = dependencies["notification"].call_args_list

    assert len(calls) == 2
    assert calls[0].kwargs["status"] == "started"
    assert calls[1].kwargs["status"] == "success"

    assert all(call.kwargs["cloud_authorized"] is True for call in calls)

    assert report["notifications"] == {
        "started_sent": True,
        "final_sent": True,
    }


# ============================================================
# AUTHORIZATION
# ============================================================


def test_unauthorized_execution(
    config,
    dependencies,
):
    with pytest.raises(module.CompatibilityTestError):
        module.run_compatibility_tests(
            config=config,
            arguments=parse_arguments([]),
        )

    dependencies["client_factory"].assert_not_called()
    dependencies["notification"].assert_not_called()


def test_missing_environment_authorization(
    config,
    arguments,
    dependencies,
    monkeypatch,
):
    monkeypatch.delenv(
        CLOUD_EXECUTION_ENV_VAR,
    )

    with pytest.raises(module.CompatibilityTestError):
        module.run_compatibility_tests(
            config=config,
            arguments=arguments,
        )

    dependencies["client_factory"].assert_not_called()
    dependencies["notification"].assert_not_called()


def test_invalid_configuration(
    arguments,
    dependencies,
):
    with pytest.raises(module.CompatibilityTestError):
        module.run_compatibility_tests(
            config=None,
            arguments=arguments,
        )

    dependencies["client_factory"].assert_not_called()
    dependencies["notification"].assert_not_called()


# ============================================================
# FAIL-FAST EXECUTION
# ============================================================


@pytest.mark.parametrize("failure_index", range(5))
def test_provider_failure_stops_execution(
    config,
    arguments,
    dependencies,
    failure_index,
):
    scenarios = dependencies["scenarios"]

    failed_name, failed_scenario = scenarios[failure_index]

    failed_scenario.side_effect = module.CompatibilityProviderError(
        operation="PUT",
        category="request_rejected",
        http_status=400,
    )

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["execution_status"] == "failed"
    assert report["failure_category"] == "provider_failure"

    assert report["scenarios_passed"] == failure_index
    assert report["scenarios_failed"] == 1
    assert report["scenarios_not_run"] == 4 - failure_index

    assert report["scenarios"][failed_name] == {
        "status": "failed",
        "error_category": "request_rejected",
        "http_status": 400,
    }

    for index, (_, scenario) in enumerate(scenarios):
        if index <= failure_index:
            scenario.assert_called_once()
        else:
            scenario.assert_not_called()

    assert dependencies["notification"].call_args.kwargs["status"] == "failed"


@pytest.mark.parametrize(
    "error,expected_category",
    [
        (
            module.CompatibilityTestError("synthetic-validation-error"),
            "compatibility_validation_failed",
        ),
        (
            RuntimeError("synthetic-unexpected-error"),
            "unexpected_failure",
        ),
    ],
)
def test_scenario_error_handling(
    config,
    arguments,
    dependencies,
    error,
    expected_category,
):
    dependencies["scenarios"][0][1].side_effect = error

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["execution_status"] == "failed"
    assert report["failure_category"] == expected_category

    assert report["scenarios_failed"] == 1
    assert report["scenarios_not_run"] == 4

    assert str(error) not in str(report)


@pytest.mark.parametrize(
    "result",
    [None, False, True, "failed", {}, 123],
)
def test_unexpected_scenario_result(
    config,
    arguments,
    dependencies,
    result,
):
    dependencies["scenarios"][0][1].return_value = result

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["execution_status"] == "failed"

    assert report["failure_category"] == "compatibility_validation_failed"

    assert report["scenarios_not_run"] == 4


# ============================================================
# CLIENT INITIALIZATION FAILURES
# ============================================================


@pytest.mark.parametrize(
    "error,category",
    [
        (
            module.CompatibilityTestError("synthetic-client-error"),
            "execution_setup_failed",
        ),
        (
            RuntimeError("synthetic-unexpected-error"),
            "unexpected_setup_failure",
        ),
    ],
)
def test_client_initialization_failure(
    config,
    arguments,
    dependencies,
    error,
    category,
):
    dependencies["client_factory"].side_effect = error

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["execution_status"] == "failed"
    assert report["failure_category"] == category

    assert report["scenarios_passed"] == 0
    assert report["scenarios_failed"] == 0
    assert report["scenarios_not_run"] == 5

    assert report["operation_budget"]["total_requests"] == 0

    assert str(error) not in str(report)

    for _, scenario in dependencies["scenarios"]:
        scenario.assert_not_called()


# ============================================================
# TELEGRAM FAILURE ISOLATION
# ============================================================


@pytest.mark.parametrize(
    "started,final",
    [
        (False, False),
        (False, True),
        (True, False),
        (True, True),
    ],
)
def test_notification_delivery_outcomes(
    config,
    arguments,
    dependencies,
    started,
    final,
):
    dependencies["notification"].side_effect = [
        started,
        final,
    ]

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["execution_status"] == "success"
    assert report["scenarios_passed"] == 5

    assert report["notifications"] == {
        "started_sent": started,
        "final_sent": final,
    }


# ============================================================
# OPERATION BUDGET ACCOUNTING
# ============================================================


def test_operation_budget_accounting(
    config,
    arguments,
    dependencies,
):
    def synthetic_scenario(*, operations, run_id):
        key = build_test_key(
            run_id=run_id,
            filename="metadata_test.json",
        )

        operations.put_object(
            key=key,
            body=b'{"synthetic":true}',
            content_type="application/json",
        )

        operations.head_object(key=key)

        return "passed"

    dependencies["scenarios"][0][1].side_effect = synthetic_scenario

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    budget = report["operation_budget"]

    assert budget["unique_objects"] == 1
    assert budget["upload_attempts"] == 1
    assert budget["read_attempts"] == 1
    assert budget["total_requests"] == 2
    assert budget["upload_bytes_reserved"] == 18
    assert budget["download_bytes_reserved"] == 0
    assert budget["deletion_allowed"] is False

    dependencies["client"].put_object.assert_called_once()
    dependencies["client"].head_object.assert_called_once()

    calls = dependencies["notification"].call_args_list

    assert calls[0].kwargs["summary"]["total_requests"] == 0
    assert calls[1].kwargs["summary"]["total_requests"] == 2


def test_budget_exhaustion_stops_execution(
    config,
    arguments,
    dependencies,
):
    def exhausting_scenario(*, operations, run_id):
        key = build_test_key(
            run_id=run_id,
            filename="metadata_test.json",
        )

        for _ in range(11):
            operations.put_object(
                key=key,
                body=b"synthetic",
                content_type="application/json",
            )

        return "passed"

    dependencies["scenarios"][0][1].side_effect = exhausting_scenario

    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    assert report["execution_status"] == "failed"
    assert report["scenarios_failed"] == 1
    assert report["scenarios_not_run"] == 4

    assert report["operation_budget"]["upload_attempts"] == 10

    assert dependencies["client"].put_object.call_count == 10


# ============================================================
# REPORT SECURITY
# ============================================================


def test_report_excludes_credentials(
    config,
    arguments,
    dependencies,
):
    report = module.run_compatibility_tests(
        config=config,
        arguments=arguments,
    )

    serialized = str(report)

    assert config.access_key_id not in serialized
    assert config.secret_access_key not in serialized
    assert config.endpoint not in serialized
