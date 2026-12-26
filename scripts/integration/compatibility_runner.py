"""Execution orchestration for Supabase compatibility testing."""

from scripts.integration.compatibility_scenarios import (
    COMPATIBILITY_SCENARIOS,
)

from scripts.integration.compatibility_notifications import (
    send_compatibility_notification,
)

from scripts.integration.verify_supabase_s3_compatibility import (
    CompatibilityTestError,
    CompatibilityProviderError,
    CloudOperationBudget,
    ControlledS3Operations,
    build_controlled_s3_client,
    generate_test_run_id,
    validate_test_config,
    resolve_cloud_authorization,
)


def run_compatibility_tests(
    *,
    config,
    arguments,
) -> dict:
    """Execute explicitly authorized compatibility tests."""

    validate_test_config(config)

    if resolve_cloud_authorization(arguments) is not True:
        raise CompatibilityTestError("Compatibility execution is not authorized.")

    run_id = generate_test_run_id()

    budget = CloudOperationBudget(
        run_id=run_id,
    )

    results = {
        name: {
            "status": "not_run",
            "error_category": None,
            "http_status": None,
        }
        for name, _ in COMPATIBILITY_SCENARIOS
    }

    execution_status = "failed"
    failure_category = None

    started_notification_sent = send_compatibility_notification(
        status="started",
        summary=budget.summary(),
        cloud_authorized=True,
    )

    try:
        client = build_controlled_s3_client(
            config=config,
            arguments=arguments,
        )

        operations = ControlledS3Operations(
            client=client,
            config=config,
            budget=budget,
            arguments=arguments,
        )

        for name, scenario in COMPATIBILITY_SCENARIOS:

            try:
                result = scenario(
                    operations=operations,
                    run_id=run_id,
                )

                if result != "passed":
                    raise CompatibilityTestError("Unexpected scenario result.")

                results[name]["status"] = "passed"

            except CompatibilityProviderError as error:
                results[name] = {
                    "status": "failed",
                    "error_category": error.category,
                    "http_status": error.http_status,
                }

                failure_category = "provider_failure"

                # Stop immediately after a failed scenario.
                break

            except CompatibilityTestError:
                results[name] = {
                    "status": "failed",
                    "error_category": "compatibility_validation_failed",
                    "http_status": None,
                }

                failure_category = "compatibility_validation_failed"

                break

            except Exception:
                results[name] = {
                    "status": "failed",
                    "error_category": "unexpected_failure",
                    "http_status": None,
                }

                failure_category = "unexpected_failure"

                break

        else:
            execution_status = "success"

    except CompatibilityTestError:
        failure_category = "execution_setup_failed"

    except Exception:
        failure_category = "unexpected_setup_failure"

    finally:
        final_notification_sent = send_compatibility_notification(
            status=execution_status,
            summary=budget.summary(),
            cloud_authorized=True,
        )

    passed = sum(item["status"] == "passed" for item in results.values())

    failed = sum(item["status"] == "failed" for item in results.values())

    not_run = sum(item["status"] == "not_run" for item in results.values())

    return {
        "provider": "supabase",
        "run_id": run_id,
        "execution_status": execution_status,
        "failure_category": failure_category,
        "scenario_count": len(results),
        "scenarios_passed": passed,
        "scenarios_failed": failed,
        "scenarios_not_run": not_run,
        "scenarios": results,
        "operation_budget": budget.summary(),
        "notifications": {
            "started_sent": started_notification_sent,
            "final_sent": final_notification_sent,
        },
    }
