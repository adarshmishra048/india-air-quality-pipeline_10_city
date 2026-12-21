import argparse
import json
import time

from pathlib import Path
from collections import Counter

from maintenance.prepare_next_sensor_discovery_batch import (
    main as prepare_next_batch,
)

from discover_location_sensors import (
    main as execute_discovery,
)

from maintenance.sensor_discovery_state import (
    load_discovery_history,
    build_location_history,
    build_discovery_state,
)

from maintenance.prepare_sensor_discovery_batch import (
    load_latest_registry,
    filter_eligible_locations,
)

DEFAULT_MAX_BATCHES = 2
MAX_ALLOWED_BATCHES = 10

BATCH_DELAY_SECONDS = 10


def parse_arguments():

    parser = argparse.ArgumentParser(description="Automated OpenAQ sensor discovery.")

    parser.add_argument(
        "--max-batches",
        type=int,
        default=DEFAULT_MAX_BATCHES,
        help="Maximum batches to execute in one run.",
    )

    args = parser.parse_args()

    if not 1 <= args.max_batches <= MAX_ALLOWED_BATCHES:
        parser.error(f"--max-batches must be between " f"1 and {MAX_ALLOWED_BATCHES}.")

    return args


def read_report(path):

    with Path(path).open(encoding="utf-8") as file:
        report = json.load(file)

    if not isinstance(report, dict):
        raise ValueError(f"Invalid discovery report: {path}")

    return report


def get_current_progress():

    _, locations = load_latest_registry()

    eligible, _ = filter_eligible_locations(locations)

    reports = load_discovery_history()

    history = build_location_history(reports)

    states = build_discovery_state(
        eligible,
        history,
    )

    counts = Counter(state["discovery_status"] for state in states)

    if sum(counts.values()) != len(eligible):
        raise ValueError("Discovery state reconciliation failed.")

    return {
        "eligible": len(eligible),
        "completed": counts["completed"],
        "pending": counts["pending"],
        "retry_required": counts["retry_required"],
    }


def print_progress(progress):

    total = progress["eligible"]
    completed = progress["completed"]

    percentage = completed / total * 100 if total else 0

    print(f"Eligible locations: {total}")
    print(f"Completed locations: {completed}")
    print(f"Pending locations: {progress['pending']}")

    print("Retry required locations: " f"{progress['retry_required']}")

    print(f"Discovery progress: {percentage:.2f}%")


def validate_execution_report(
    report,
    batch_path,
):

    if Path(report["source_batch"]).resolve() != (Path(batch_path).resolve()):
        raise ValueError("Discovery report references the wrong batch.")

    results = report.get("location_results")

    if not isinstance(results, list):
        raise ValueError("Invalid location results.")

    if report.get("processed_locations") != len(results):
        raise ValueError("Processed location count mismatch.")

    batch = read_report(batch_path)

    batch_ids = {location["location_id"] for location in batch["locations"]}

    processed_ids = [result["location_id"] for result in results]

    if len(processed_ids) != len(set(processed_ids)):
        raise ValueError("Duplicate processed location IDs.")

    if not set(processed_ids).issubset(batch_ids):
        raise ValueError("Unexpected processed location ID.")

    expected_unprocessed = batch_ids - set(processed_ids)

    if expected_unprocessed != set(report["unprocessed_location_ids"]):
        raise ValueError("Unprocessed location reconciliation failed.")

    if report["total_locations"] != len(batch_ids):
        raise ValueError("Total location count mismatch.")

    return results


def get_stop_reason(report, results):

    if report.get("stop_reason"):
        return report["stop_reason"]

    if report.get("unprocessed_location_ids"):
        return "Batch contains unprocessed locations."

    if report.get("invalid_sensor_count", 0) > 0:
        return "Invalid sensor records require review."

    if report.get("duplicate_sensor_ids"):
        return "Duplicate sensor IDs require review."

    for result in results:

        if result["status"] != "success":
            return (
                f"Location {result['location_id']} "
                f"returned status {result['status']}: "
                f"{result.get('error')}"
            )

    return None


def main():

    args = parse_arguments()

    print("=" * 65)
    print("AUTOMATED SENSOR DISCOVERY ORCHESTRATOR")
    print("=" * 65)

    print(f"Maximum batches: {args.max_batches}")

    print(f"Delay between batches: " f"{BATCH_DELAY_SECONDS} seconds")

    initial_progress = get_current_progress()

    print("\nINITIAL DISCOVERY PROGRESS")
    print("-" * 65)

    print_progress(initial_progress)

    batches_executed = 0
    successful_batches = 0
    total_requests = 0
    total_sensor_records = 0
    total_target_records = 0

    stop_reason = "Maximum batch budget reached."

    try:

        for batch_number in range(
            1,
            args.max_batches + 1,
        ):

            print("\n" + "=" * 65)

            print(f"ORCHESTRATOR BATCH " f"{batch_number}/{args.max_batches}")

            print("=" * 65)

            batch_path = prepare_next_batch()

            if batch_path is None:

                stop_reason = "No eligible discovery candidates remain."

                break

            print(f"\nPrepared batch: {batch_path}")

            report_path = execute_discovery(batch_path=batch_path)

            batches_executed += 1

            if report_path is None:
                raise RuntimeError("Discovery executor returned no report.")

            report = read_report(report_path)

            results = validate_execution_report(
                report,
                batch_path,
            )

            total_requests += sum(result["attempt_count"] for result in results)

            total_sensor_records += report["total_sensors"]

            total_target_records += report["target_pollutant_sensors"]

            batch_stop_reason = get_stop_reason(
                report,
                results,
            )

            if batch_stop_reason:

                stop_reason = batch_stop_reason

                print(f"\nStopping discovery: " f"{stop_reason}")

                break

            successful_batches += 1

            print("\nUPDATED DISCOVERY PROGRESS")
            print("-" * 65)

            progress = get_current_progress()

            print_progress(progress)

            if progress["completed"] == progress["eligible"]:

                stop_reason = "All eligible locations completed."

                break

            if batch_number < args.max_batches:

                print(f"\nWaiting {BATCH_DELAY_SECONDS}s " "before the next batch...")

                time.sleep(BATCH_DELAY_SECONDS)

    except KeyboardInterrupt:

        stop_reason = "Execution interrupted by user."

        print("\nDiscovery interrupted.")

    except Exception as error:

        stop_reason = f"{type(error).__name__}: {error}"

        print(f"\nOrchestrator error: {stop_reason}")

    final_progress = get_current_progress()

    newly_completed = final_progress["completed"] - initial_progress["completed"]

    print("\n" + "=" * 65)
    print("ORCHESTRATOR EXECUTION SUMMARY")
    print("=" * 65)

    print(f"Batches executed: {batches_executed}")
    print(f"Successful batches: {successful_batches}")

    print(f"Recorded API attempts: {total_requests}")

    print(f"Newly completed locations: " f"{newly_completed}")

    print(f"Sensor records discovered: " f"{total_sensor_records}")

    print(f"Target pollutant records: " f"{total_target_records}")

    print(f"Stop reason: {stop_reason}")

    print("\nFINAL DISCOVERY PROGRESS")
    print("-" * 65)

    print_progress(final_progress)

    print("\nORCHESTRATOR EXECUTION FINISHED")


if __name__ == "__main__":
    main()
