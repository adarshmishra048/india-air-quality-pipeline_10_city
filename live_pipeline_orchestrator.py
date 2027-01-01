"""Run the ten-city development PM2.5 pipeline, using the existing extractor."""

import argparse
from datetime import datetime, timezone
import importlib
import json
import math
from pathlib import Path
from time import monotonic
from uuid import uuid4

from pipeline_replay_orchestrator import (
    GOLD_DIR,
    SILVER_DIR,
    read_json,
    require,
    run_pipeline,
    sha256,
    utc_now,
    write_run,
)

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
)

from notifications.pipeline_control import require_pipeline_unpaused

LIVE_RUN_DIR = Path("data/metadata/live_pipeline_runs")
PILOT_CITIES = {
    "delhi",
    "mumbai",
    "kolkata",
    "chennai",
    "bengaluru",
    "hyderabad",
    "lucknow",
    "jaipur",
    "pune",
    "ahmedabad",
}
PARAMETER = "pm25"
UNIT = "µg/m³"


def load_extractor():
    # Defer the import because the OpenAQ module may require an environment API key.
    return importlib.import_module("run_extraction")


def prepare_extraction(extractor, registry_dir, extraction_date, dry_run):
    datetime_from, datetime_to = extractor.build_date_range(extraction_date)
    registries = extractor.load_registries(registry_dir)
    require(
        registries["registry_type"] == "development_pilot",
        "Live orchestration requires a development_pilot registry.",
    )
    city_ids = [city["city_id"] for city in registries["cities"]]
    require(
        len(city_ids) == len(PILOT_CITIES) and set(city_ids) == PILOT_CITIES,
        "Expected the ten configured pilot cities.",
    )
    reference_time = datetime.now(timezone.utc)
    plan = extractor.build_extraction_plan(registries, PARAMETER)
    extractor.validate_extraction_plan(plan, registries, PARAMETER, reference_time)
    require(
        len(plan) == len(PILOT_CITIES)
        and {item["city_id"] for item in plan} == PILOT_CITIES
        and len({item["sensor_id"] for item in plan}) == len(plan),
        "Expected exactly one distinct pilot sensor per city.",
    )
    require(
        all(item["parameter"] == PARAMETER and item["unit"] == UNIT for item in plan),
        "Only PM2.5 measurements in µg/m³ are supported.",
    )
    require(
        all(
            item["sensor"].get("production_enabled") is not True
            and item["location"].get("production_enabled") is not True
            for item in plan
        ),
        "Production-enabled records are not allowed.",
    )
    extractor.print_extraction_plan(
        plan, registries, PARAMETER, datetime_from, datetime_to, dry_run, reference_time
    )
    return plan, registries, datetime_from, datetime_to


def validate_completed_extraction(
    manifest, records, plan, datetime_from, datetime_to, stop_reason, registry_dir
):
    """Reject failed, partial, mismatched or incomplete extraction runs."""
    require(
        manifest.get("extractions") == records,
        "Saved manifest and returned records differ.",
    )
    require(
        isinstance(manifest.get("run_id"), str) and manifest["run_id"],
        "Extraction manifest run ID missing.",
    )
    expected_ids = {item["sensor_id"]: item for item in plan}
    actual_ids = [row["sensor_id"] for row in records]
    require(
        len(actual_ids) == len(expected_ids) and set(actual_ids) == set(expected_ids),
        "Extraction sensor IDs do not match the plan.",
    )
    if any(row["status"] == "interrupted" for row in records):
        raise KeyboardInterrupt(
            "Measurement extraction interrupted; partial Bronze data preserved."
        )
    require(
        stop_reason is None
        and all(row["status"] in ("success", "no_data") for row in records),
        f"Extraction did not complete: {stop_reason or 'incomplete sensor statuses'}",
    )
    for row in records:
        expected = expected_ids[row["sensor_id"]]
        require(
            all(
                row.get(key) == expected[key]
                for key in ("city_id", "location_id", "parameter", "unit")
            ),
            f"Sensor {row['sensor_id']}: manifest metadata mismatch.",
        )
        require(
            row.get("registry_type") == "development_pilot"
            and Path(row["registry_dir"]).resolve() == Path(registry_dir).resolve(),
            "Extraction registry mismatch.",
        )
        require(
            row.get("datetime_from") == datetime_from
            and row.get("datetime_to") == datetime_to,
            "Extraction window mismatch.",
        )
    require(
        manifest["total_sensors"] == manifest["processed_sensors"] == len(plan)
        and all(
            manifest[key] == 0
            for key in (
                "failed_sensors",
                "interrupted_sensors",
                "unprocessed_sensors",
                "partial_measurements",
            )
        ),
        "Extraction completion reconciliation failed.",
    )
    require(
        manifest["successful_sensors"] + manifest["no_data_sensors"] == len(plan),
        "Extraction status count mismatch.",
    )
    requests = [row.get("api_requests_made") for row in records]
    require(
        all(type(n) is int and n >= 1 for n in requests)
        and manifest["total_api_requests"] == sum(requests),
        "Extraction API request count mismatch.",
    )
    # The existing replay will validate per-sensor and raw-file record/page counts.


def run_live_pipeline(
    registry_dir,
    extraction_date,
    min_coverage=75.0,
    *,
    execute=False,
    run_dir=LIVE_RUN_DIR,
    silver_dir=SILVER_DIR,
    gold_dir=GOLD_DIR,
    request_budget=None,
):
    require(
        type(min_coverage) in (int, float)
        and math.isfinite(min_coverage)
        and 0 < min_coverage <= 100,
        "Invalid minimum coverage threshold.",
    )
    registry_dir = Path(registry_dir)

    if not execute:
        extractor = load_extractor()
        plan, _, start, end = prepare_extraction(
            extractor, registry_dir, extraction_date, True
        )
        print("\nLIVE PIPELINE DRY RUN")
        print(f"Date window: {start} to {end}")
        print(f"Planned sensors: {len(plan)}")
        print(f"Minimum coverage: {min_coverage:g}%")
        print("API requests made: 0")
        print("Raw, Silver, Gold and manifest files created: 0")
        print("Production approved: False")
        print("DRY RUN COMPLETED SUCCESSFULLY")
        return None

    # Persistent pipeline pause protection.
    require_pipeline_unpaused()

    budget_before = None
    if request_budget is not None:
        if not isinstance(request_budget, OpenAQRequestBudget):
            raise TypeError("request_budget must be an OpenAQRequestBudget.")
        budget_before = request_budget.snapshot()
        if not budget_before["authorized"]:
            raise RequestAuthorizationError("Measurement budget is not authorized.")
        if budget_before["measurement_remaining"] < len(PILOT_CITIES):
            raise RequestBudgetExceeded(
                "Insufficient measurement budget for the pilot."
            )

    run_id = (
        datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:12]
    )
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    path = run_dir / f"{run_id}.json"
    # Isolate the child processing ledger; its location is known even if processing fails.
    processing_dir = run_dir / run_id / "processing"
    stages = {
        name: {"status": "pending"}
        for name in ("preflight", "extraction", "processing")
    }
    report = {
        "run_id": run_id,
        "started_at": utc_now(),
        "completed_at": None,
        "execution_mode": "live_development",
        "status": "running",
        "production_approved": False,
        "registry_dir": str(registry_dir),
        "parameter": PARAMETER,
        "unit": UNIT,
        "date_utc": extraction_date,
        "minimum_coverage_percentage": min_coverage,
        "planned_sensors": None,
        "api_requests_made": 0,
        "api_request_count_status": "no_extraction_started",
        "extraction_manifest": None,
        "extraction_run_id": None,
        "extraction_summary": None,
        "processing_run_directory": str(processing_dir),
        "processing_run_manifest": None,
        "silver_file": None,
        "gold_file": None,
        "summary": None,
        "stages": stages,
        "error": None,
    }
    if budget_before is not None:
        report.update(
            request_budget_protected=True,
            request_budget_reconciled=None,
            request_budget_usage=None,
        )

    def update_budget_usage():
        after = request_budget.snapshot()
        measurement = (
            after["measurement_reserved"] - budget_before["measurement_reserved"]
        )
        total = after["total_reserved"] - budget_before["total_reserved"]
        report["request_budget_usage"] = {
            "before": budget_before,
            "after": after,
            "measurement_requests_consumed": measurement,
            "total_requests_consumed": total,
        }
        report["api_requests_made"] = measurement
        return measurement, total

    with path.open("x", encoding="utf-8") as file:
        json.dump(report, file, indent=2, ensure_ascii=False)
    started = monotonic()
    current = None

    def begin(name):
        nonlocal current
        current = name
        stages[name].update(status="running", started_at=utc_now())
        write_run(path, report)
        print(f"\nLIVE STAGE STARTED: {name.upper()}")

    def finish(name):
        stages[name].update(status="success", completed_at=utc_now())
        write_run(path, report)
        print(f"LIVE STAGE PASSED: {name.upper()}")

    try:
        begin("preflight")
        extractor = load_extractor()
        plan, registries, start, end = prepare_extraction(
            extractor, registry_dir, extraction_date, False
        )
        report.update(planned_sensors=len(plan), datetime_from=start, datetime_to=end)
        finish("preflight")

        begin("extraction")
        # Until the extractor returns, the actual number of attempts is unknown.
        report["api_requests_made"] = None
        report["api_request_count_status"] = "unknown_until_extraction_returns"
        write_run(path, report)
        budget_kwargs = (
            {"request_budget": request_budget} if budget_before is not None else {}
        )
        records, manifest_path, stop_reason = extractor.execute_extraction(
            plan, registries, start, end, **budget_kwargs
        )
        manifest_path = Path(manifest_path)
        report["extraction_manifest"] = str(manifest_path)
        manifest = read_json(manifest_path)
        report["extraction_run_id"] = manifest.get("run_id")
        report["extraction_manifest_sha256"] = sha256(manifest_path)
        report["api_requests_made"] = manifest.get("total_api_requests")
        report["api_request_count_status"] = "recorded_not_yet_reconciled"
        report["extraction_summary"] = {
            key: manifest.get(key)
            for key in (
                "total_sensors",
                "processed_sensors",
                "successful_sensors",
                "no_data_sensors",
                "failed_sensors",
                "interrupted_sensors",
                "unprocessed_sensors",
                "total_measurements",
                "partial_measurements",
                "total_pages_retrieved",
            )
        }
        write_run(path, report)
        extractor.print_extraction_summary(records, manifest_path, stop_reason)
        validate_completed_extraction(
            manifest, records, plan, start, end, stop_reason, registry_dir
        )
        if budget_before is not None:
            measurement, total = update_budget_usage()
            reconciled = measurement == total == manifest["total_api_requests"] and all(
                row.get("request_budget_protected") is True
                and row.get("request_budget_reconciled") is True
                for row in records
            )
            report["request_budget_reconciled"] = reconciled
            require(reconciled, "Extraction request budget reconciliation failed.")
        report["api_request_count_status"] = "complete_recorded_count"
        finish("extraction")

        begin("processing")
        require(
            sha256(manifest_path) == report["extraction_manifest_sha256"],
            "Extraction manifest changed before processing.",
        )
        child_path = run_pipeline(
            manifest_path,
            min_coverage,
            run_dir=processing_dir,
            silver_dir=Path(silver_dir),
            gold_dir=Path(gold_dir),
        )
        report["processing_run_manifest"] = str(child_path)
        child = read_json(child_path)
        require(
            child["status"] == "success"
            and child["execution_mode"] == "offline_replay"
            and child["production_approved"] is False
            and child["api_requests_made"] == 0,
            "Child processing run did not complete safely.",
        )
        require(
            child["source_extraction_run_id"] == manifest["run_id"]
            and child["input_snapshot"]["extraction_manifest_sha256"]
            == report["extraction_manifest_sha256"],
            "Child processing source mismatch.",
        )
        require(
            child["summary"]["gold_date_utc"] == extraction_date
            and child["summary"]["gold_daily_summaries"] == len(plan)
            and child["summary"]["bronze_records"] == manifest["total_measurements"]
            and child["summary"]["count_reconciliation"] == "passed"
            and child["summary"]["lineage_validation"] == "passed"
            and child["summary"]["production_safety_validation"] == "passed",
            "Child processing summary reconciliation failed.",
        )
        report.update(
            silver_file=child["silver_file"],
            gold_file=child["gold_file"],
            summary=child["summary"],
        )
        if budget_before is not None:
            measurement, total = update_budget_usage()
            reconciled = measurement == total == manifest["total_api_requests"]
            report["request_budget_reconciled"] = reconciled
            require(reconciled, "Request budget changed during offline processing.")
        finish("processing")
        report["status"] = "success"

    except (Exception, KeyboardInterrupt) as error:
        status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"
        if current is not None:
            stages[current].update(status=status, completed_at=utc_now())
        report["status"] = status
        if current == "extraction" and report["api_requests_made"] is not None:
            report["api_request_count_status"] = "possibly_partial_recorded_count"
        report["error"] = {
            "stage": current,
            "type": type(error).__name__,
            "message": str(error),
        }
        print(f"\nLIVE PIPELINE {status.upper()}: {error}")
        raise

    finally:
        if budget_before is not None:
            update_budget_usage()
            if (
                report["status"] != "success"
                and report["request_budget_reconciled"] is not True
            ):
                report["api_request_count_status"] = (
                    "budget_reservations_not_fully_reconciled"
                )
        report["completed_at"] = utc_now()
        report["elapsed_seconds"] = round(monotonic() - started, 3)
        write_run(path, report)
        print(f"\nLive pipeline run manifest: {path}")

    print("\n" + "=" * 75)
    print("LIVE END-TO-END PIPELINE SUMMARY")
    print("=" * 75)
    for name, stage in stages.items():
        print(f"{name:<22} {stage['status'].upper()}")
    print(f"UTC date: {extraction_date}")
    for key, value in report["summary"].items():
        if key != "gold_file_sha256":
            print(f"{key}: {value}")
    print(
        f"Recorded API request attempts (extraction only): {report['api_requests_made']}"
    )
    print("Additional processing API requests: 0")
    print("Production approved: False")
    print("LIVE PIPELINE COMPLETED")
    return path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--registry-dir", required=True, type=Path)
    parser.add_argument("--date", required=True, help="Completed UTC date, YYYY-MM-DD")
    parser.add_argument("--min-coverage", type=float, default=75.0)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run", action="store_true", help="Validate and preview (default)"
    )
    mode.add_argument(
        "--execute", action="store_true", help="Explicitly allow OpenAQ requests"
    )
    args = parser.parse_args()
    try:
        run_live_pipeline(
            args.registry_dir, args.date, args.min_coverage, execute=args.execute
        )
        return 0
    except KeyboardInterrupt:
        return 130
    except Exception as error:
        print(f"\nPIPELINE ERROR: {error}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
