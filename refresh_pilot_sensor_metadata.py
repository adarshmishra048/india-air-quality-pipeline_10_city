"""Refresh a fixed development pilot without changing its selected sensors."""

import argparse
import json
import time
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4

from registry_loader import load_registries

from discover_location_sensors import (
    create_session,
    fetch_sensors,
    normalize_sensor,
    REQUEST_DELAY,
)

from classify_sensor_freshness import (
    classify_freshness,
    parse_openaq_datetime,
)

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    METADATA_STAGE,
)

from openaq_budgeted_session import create_budgeted_session
from notifications.pipeline_control import require_pipeline_unpaused

# ============================================================
# CONFIGURATION
# ============================================================

OUTPUT_DIR = Path("data/discovery/refreshed_pilot_registries")

REPORT_DIR = Path("data/metadata/pilot_metadata_refresh_runs")

CITIES = set(
    "delhi mumbai kolkata chennai bengaluru "
    "hyderabad lucknow jaipur pune ahmedabad".split()
)


# ============================================================
# GENERAL UTILITIES
# ============================================================


def now():
    return datetime.now(timezone.utc)


def write_json(path, value):
    with path.open("x", encoding="utf-8") as f:
        json.dump(
            value,
            f,
            indent=4,
            ensure_ascii=False,
            allow_nan=False,
        )


# ============================================================
# REQUEST BUDGET UTILITIES
# ============================================================


def validate_refresh_budget(request_budget, sensor_count):
    """Validate an optional shared budget before execution."""

    if request_budget is None:
        return None

    if not isinstance(request_budget, OpenAQRequestBudget):
        raise TypeError("request_budget must be an OpenAQRequestBudget.")

    snapshot = request_budget.snapshot()

    if not snapshot["authorized"]:
        raise RequestAuthorizationError(
            "Metadata refresh request budget is not authorized."
        )

    if snapshot["metadata_remaining"] < sensor_count:
        raise RequestBudgetExceeded(
            "Insufficient metadata request budget " "for the planned sensors."
        )

    return snapshot


def create_refresh_session(request_budget=None):
    """Create the appropriate metadata HTTP session."""

    if request_budget is None:
        return create_session()

    return create_budgeted_session(
        budget=request_budget,
        stage=METADATA_STAGE,
    )


def get_budget_usage(request_budget, initial_snapshot):
    """Calculate metadata reservations consumed by this refresh."""

    if request_budget is None:
        return None

    current = request_budget.snapshot()

    metadata_consumed = (
        current["metadata_reserved"] - initial_snapshot["metadata_reserved"]
    )

    total_consumed = current["total_reserved"] - initial_snapshot["total_reserved"]

    return {
        "metadata_requests_consumed": metadata_consumed,
        "total_requests_consumed": total_consumed,
        "before": initial_snapshot,
        "after": current,
    }


# ============================================================
# SENSOR METADATA VALIDATION
# ============================================================


def refresh_record(old, location, results, reference):

    matches = [
        r for r in results if isinstance(r, dict) and r.get("id") == old["sensor_id"]
    ]

    if len(matches) != 1:
        raise ValueError(
            f"Expected exactly one sensor "
            f"{old['sensor_id']} at its registered location"
        )

    new = normalize_sensor(matches[0], location)

    for key in (
        "sensor_id",
        "location_id",
        "city_id",
        "parameter_id",
        "parameter",
        "unit",
    ):
        if new[key] != old[key]:
            raise ValueError(f"Sensor {old['sensor_id']} changed {key}")

    previous = parse_openaq_datetime(old.get("datetime_last"))

    latest = parse_openaq_datetime(new.get("datetime_last"))

    if previous is not None and (latest is None or latest < previous):
        raise ValueError("Last measurement timestamp regressed")

    updated = {
        **old,
        "datetime_first": new["datetime_first"],
        "datetime_last": new["datetime_last"],
    }

    freshness = classify_freshness(
        updated,
        reference,
    )

    if freshness["status"] != "recent":
        raise ValueError(
            f"Sensor {old['sensor_id']}: "
            f"{freshness['status']} "
            f"({freshness['reason']})"
        )

    updated.update(
        sensor_status="recent",
        freshness_age_hours=freshness["age_hours"],
        freshness_reason=freshness["reason"],
        freshness_reference_time=reference.isoformat(),
    )

    return updated


# ============================================================
# REGISTRY REFRESH
# ============================================================


def refresh_registry(
    source,
    execute=False,
    *,
    request_budget=None,
):
    """Refresh the selected development sensors.

    When request_budget is supplied, every HTTP attempt
    is protected by the shared OpenAQ request budget.

    Existing callers without a budget retain their
    original behavior for backward compatibility.
    """

    source = Path(source)

    registry = load_registries(source)

    if (
        registry["registry_type"] != "development_pilot"
        or {c["city_id"] for c in registry["cities"]} != CITIES
    ):
        raise ValueError("Expected the ten-city development pilot")

    sensors = registry["sensors"]

    locations = {
        location["location_id"]: location for location in registry["locations"]
    }

    if len(sensors) != 10 or len(locations) != 10:
        raise ValueError("Expected ten sensors and ten locations")

    print(f"Planned sensors: {len(sensors)}")

    # --------------------------------------------------------
    # DRY-RUN PROTECTION
    # --------------------------------------------------------

    if not execute:
        print("DRY RUN: API requests: 0; files created: 0")
        return None

    # Persistent pipeline pause protection.
    require_pipeline_unpaused()

    # --------------------------------------------------------
    # BUDGET VALIDATION
    # --------------------------------------------------------

    initial_budget_snapshot = validate_refresh_budget(
        request_budget,
        len(sensors),
    )

    budget_protected = request_budget is not None

    if budget_protected:
        print("Metadata request budget: ENABLED")

        print(
            "Metadata requests remaining: "
            f"{initial_budget_snapshot['metadata_remaining']}"
        )
    else:
        print("Metadata request budget: LEGACY MODE")

    # --------------------------------------------------------
    # EXECUTION REPORT
    # --------------------------------------------------------

    run_id = now().strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:12]

    REPORT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    report = {
        "run_id": run_id,
        "source_registry": str(source),
        "started_at": now().isoformat(),
        "status": "failed",
        "locations": [],
        "output_registry": None,
        "production_approved": False,
        "request_budget_protected": budget_protected,
        "request_budget_usage": None,
        "request_budget_reconciled": None,
    }

    responses = {}

    try:

        # ----------------------------------------------------
        # PROTECTED METADATA RETRIEVAL
        # ----------------------------------------------------

        with create_refresh_session(request_budget) as session:

            for i, sensor in enumerate(sensors):

                location_id = sensor["location_id"]

                if i:
                    time.sleep(REQUEST_DELAY)

                result = fetch_sensors(
                    session,
                    location_id,
                    run_id,
                )

                report["locations"].append(
                    {
                        "location_id": location_id,
                        "sensor_id": sensor["sensor_id"],
                        **{
                            key: result[key]
                            for key in (
                                "status",
                                "attempt_count",
                                "raw_file_paths",
                                "error",
                            )
                        },
                    }
                )

                if result["status"] != "success":
                    raise RuntimeError(
                        f"Location {location_id}: "
                        f"{result['status']} "
                        f"{result['error']}"
                    )

                responses[location_id] = result["sensors"]

        # ----------------------------------------------------
        # REQUEST ACCOUNTING RECONCILIATION
        # ----------------------------------------------------

        recorded_attempts = sum(
            record["attempt_count"] for record in report["locations"]
        )

        if budget_protected:

            usage = get_budget_usage(
                request_budget,
                initial_budget_snapshot,
            )

            report["request_budget_usage"] = usage

            reconciled = (
                usage["metadata_requests_consumed"] == recorded_attempts
                and usage["total_requests_consumed"] == recorded_attempts
            )

            report["request_budget_reconciled"] = reconciled

            if not reconciled:
                raise RuntimeError(
                    "Metadata request accounting " "does not match budget reservations."
                )

            print("Metadata request reconciliation: PASSED")

            print(f"Metadata requests consumed: " f"{recorded_attempts}")

        # ----------------------------------------------------
        # SENSOR IDENTITY AND FRESHNESS VALIDATION
        # ----------------------------------------------------

        reference = now()

        updated = [
            refresh_record(
                sensor,
                locations[sensor["location_id"]],
                responses[sensor["location_id"]],
                reference,
            )
            for sensor in sensors
        ]

        # ----------------------------------------------------
        # REFRESHED REGISTRY MANIFEST
        # ----------------------------------------------------

        manifest = {
            **registry["manifest"],
            "run_id": run_id,
            "created_at": reference.isoformat(),
            "freshness_reference_time": (reference.isoformat()),
            "source_pilot_registry": str(source),
            "metadata_refresh_run_id": run_id,
            "api_requests_made": recorded_attempts,
            "request_budget_protected": budget_protected,
            "request_budget_usage": (report["request_budget_usage"]),
            "request_budget_reconciled": (report["request_budget_reconciled"]),
        }

        # ----------------------------------------------------
        # STAGED REGISTRY VALIDATION
        # ----------------------------------------------------

        OUTPUT_DIR.mkdir(
            parents=True,
            exist_ok=True,
        )

        destination = OUTPUT_DIR / run_id

        # Stage under the same filesystem and validate
        # using the final directory name.

        with TemporaryDirectory(
            dir=OUTPUT_DIR,
            prefix=".staging-",
        ) as temp:

            staged = Path(temp) / run_id

            staged.mkdir()

            for name, value in [
                ("cities", registry["cities"]),
                ("locations", registry["locations"]),
                ("sensors", updated),
                ("manifest", manifest),
            ]:
                write_json(
                    staged / f"{name}.json",
                    value,
                )

            load_registries(staged)

            if destination.exists():
                raise FileExistsError(destination)

            staged.rename(destination)

        # ----------------------------------------------------
        # SUCCESS REPORT
        # ----------------------------------------------------

        report.update(
            status="success",
            output_registry=str(destination),
            refreshed_sensors=len(updated),
        )

        print(f"Refreshed registry: {destination}")

        return destination

    # --------------------------------------------------------
    # FAILURE REPORTING
    # --------------------------------------------------------

    except BaseException as error:

        report["error"] = str(error)

        raise

    # --------------------------------------------------------
    # FINAL EXECUTION ACCOUNTING
    # --------------------------------------------------------

    finally:

        report["completed_at"] = now().isoformat()

        report["recorded_api_attempts"] = sum(
            record["attempt_count"] for record in report["locations"]
        )

        if budget_protected:

            usage = get_budget_usage(
                request_budget,
                initial_budget_snapshot,
            )

            report["request_budget_usage"] = usage

            report["request_budget_reconciled"] = (
                usage["metadata_requests_consumed"] == report["recorded_api_attempts"]
                and usage["total_requests_consumed"] == report["recorded_api_attempts"]
            )

        path = REPORT_DIR / f"{run_id}.json"

        write_json(path, report)

        print(f"Refresh report: {path}")


# ============================================================
# COMMAND-LINE INTERFACE
# ============================================================


def main():

    parser = argparse.ArgumentParser(description=__doc__)

    parser.add_argument(
        "--registry-dir",
        required=True,
        type=Path,
    )

    group = parser.add_mutually_exclusive_group()

    group.add_argument(
        "--dry-run",
        action="store_true",
    )

    group.add_argument(
        "--execute",
        action="store_true",
    )

    args = parser.parse_args()

    try:

        refresh_registry(
            args.registry_dir,
            args.execute,
        )

        return 0

    except Exception as error:

        print(f"REFRESH FAILED: {error}")

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
