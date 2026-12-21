import json
from pathlib import Path
from datetime import datetime, timezone
from collections import Counter, defaultdict, deque

from maintenance.prepare_sensor_discovery_batch import (
    load_latest_registry,
    filter_eligible_locations,
)

from maintenance.sensor_discovery_state import (
    load_discovery_history,
    build_location_history,
    build_discovery_state,
)

OUTPUT_DIR = Path("data/discovery/sensor_discovery_batches")

BATCH_SIZE = 5

MAX_DISCOVERY_RUNS = 3


def build_candidate_pool(eligible, states):
    state_lookup = {state["location_id"]: state for state in states}

    candidates = []
    skipped = []

    for location in eligible:

        location_id = location["location_id"]

        state = state_lookup.get(location_id)

        if state is None:
            raise ValueError(f"Missing discovery state: {location_id}")

        status = state["discovery_status"]

        if status == "completed":

            skipped.append(
                {
                    "location_id": location_id,
                    "reason": "already_completed",
                }
            )

            continue

        if status not in {
            "pending",
            "retry_required",
        }:
            raise ValueError(f"Unexpected discovery status: {status}")

        if state["discovery_runs"] >= MAX_DISCOVERY_RUNS:

            skipped.append(
                {
                    "location_id": location_id,
                    "reason": "maximum_discovery_runs_reached",
                }
            )

            continue

        candidate = {
            **location,
            "discovery_status": status,
            "previous_discovery_runs": (state["discovery_runs"]),
            "previous_total_attempts": (state["total_attempts"]),
            "last_error": state["last_error"],
        }

        candidates.append(candidate)

    return candidates, skipped


def build_city_progress(states):
    progress = defaultdict(
        lambda: {
            "total": 0,
            "completed": 0,
        }
    )

    for state in states:

        city_id = state["city_id"]

        progress[city_id]["total"] += 1

        if state["discovery_status"] == "completed":
            progress[city_id]["completed"] += 1

    return dict(progress)


def select_batch(candidates, city_progress):
    selected = []

    # Pending locations receive priority over retries.
    for discovery_status in (
        "pending",
        "retry_required",
    ):

        city_queues = defaultdict(deque)

        matching_candidates = sorted(
            [
                candidate
                for candidate in candidates
                if candidate["discovery_status"] == discovery_status
            ],
            key=lambda item: (
                item["previous_discovery_runs"],
                item["location_id"],
            ),
        )

        for candidate in matching_candidates:

            city_queues[candidate["city_id"]].append(candidate)

        # Cities with lower completion rates go first.
        ordered_cities = sorted(
            city_queues,
            key=lambda city_id: (
                city_progress[city_id]["completed"] / city_progress[city_id]["total"],
                city_id,
            ),
        )

        # Round-robin selection across cities.
        while len(selected) < BATCH_SIZE:

            selected_this_round = 0

            for city_id in ordered_cities:

                if not city_queues[city_id]:
                    continue

                selected.append(city_queues[city_id].popleft())

                selected_this_round += 1

                if len(selected) >= BATCH_SIZE:
                    break

            if selected_this_round == 0:
                break

        if len(selected) >= BATCH_SIZE:
            break

    return selected


def format_batch(selected):
    batch = []

    for location in selected:

        batch.append(
            {
                "location_id": location["location_id"],
                "location_name": location["location_name"],
                "city_id": location["city_id"],
                "provider": location.get("provider"),
                "latitude": location["latitude"],
                "longitude": location["longitude"],
                "classification_status": (location["classification_status"]),
                "discovery_status": (location["discovery_status"]),
                "attempt_count": 0,
                "previous_discovery_runs": (location["previous_discovery_runs"]),
                "previous_total_attempts": (location["previous_total_attempts"]),
                "last_error": location["last_error"],
            }
        )

    return batch


def main():
    print("=" * 65)
    print("AUTOMATIC SENSOR DISCOVERY BATCH PREPARATION")
    print("=" * 65)

    source_file, locations = load_latest_registry()

    eligible, excluded = filter_eligible_locations(locations)

    reports = load_discovery_history()

    history = build_location_history(reports)

    states = build_discovery_state(
        eligible,
        history,
    )

    state_counts = Counter(state["discovery_status"] for state in states)

    city_progress = build_city_progress(states)

    candidates, skipped = build_candidate_pool(
        eligible,
        states,
    )

    if len(eligible) + len(excluded) != len(locations):
        raise ValueError("Location eligibility reconciliation failed.")

    if len(candidates) + len(skipped) != len(eligible):
        raise ValueError("Candidate pool reconciliation failed.")

    print(f"\nSource registry: {source_file}")
    print(f"Registered locations: {len(locations)}")
    print(f"Eligible locations: {len(eligible)}")
    print(f"Discovery reports found: {len(reports)}")

    print("\n" + "=" * 65)
    print("CURRENT DISCOVERY STATE")
    print("=" * 65)

    for status in (
        "completed",
        "pending",
        "retry_required",
    ):
        print(f"{status:<25}" f"{state_counts[status]}")

    print("\n" + "=" * 65)
    print("BATCH CANDIDATE SUMMARY")
    print("=" * 65)

    print(f"Available candidates: {len(candidates)}")
    print(f"Skipped locations: {len(skipped)}")

    skip_counts = Counter(record["reason"] for record in skipped)

    for reason, count in sorted(skip_counts.items()):
        print(f"{reason:<40} {count}")

    if not candidates:
        print("\nNo eligible discovery candidates remain.")
        print("No new batch created.")
        print("API requests made: 0")
        return

    selected = select_batch(
        candidates,
        city_progress,
    )

    batch = format_batch(selected)

    selected_ids = [location["location_id"] for location in batch]

    if len(selected_ids) != len(set(selected_ids)):
        raise ValueError("Duplicate location IDs in selected batch.")

    completed_ids = {
        state["location_id"]
        for state in states
        if state["discovery_status"] == "completed"
    }

    if completed_ids.intersection(selected_ids):
        raise ValueError("Completed location selected again.")

    if not batch or len(batch) > BATCH_SIZE:
        raise ValueError("Invalid batch size.")

    selected_city_counts = Counter(location["city_id"] for location in batch)

    now = datetime.now(timezone.utc)

    run_id = now.strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": now.isoformat(),
        "source_location_registry": str(source_file),
        "source_discovery_reports": [str(path) for path, report in reports],
        "batch_type": "resumable_discovery",
        "total_registered_locations": len(locations),
        "eligible_locations": len(eligible),
        "excluded_locations": len(excluded),
        "completed_locations": state_counts["completed"],
        "pending_locations": state_counts["pending"],
        "retry_required_locations": (state_counts["retry_required"]),
        "available_candidates": len(candidates),
        "skipped_locations": len(skipped),
        "skip_counts": dict(skip_counts),
        "requested_batch_size": BATCH_SIZE,
        "actual_batch_size": len(batch),
        "max_discovery_runs": MAX_DISCOVERY_RUNS,
        "selected_city_counts": dict(selected_city_counts),
        "locations": batch,
        "skipped": skipped,
        "excluded": excluded,
    }

    OUTPUT_DIR.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path = OUTPUT_DIR / f"{run_id}.json"

    with output_path.open("x", encoding="utf-8") as file:

        json.dump(
            output,
            file,
            indent=4,
            ensure_ascii=False,
        )

    print("\n" + "=" * 65)
    print("SELECTED DISCOVERY BATCH")
    print("=" * 65)

    for location in batch:

        print(
            f"{location['city_id']:<15}"
            f"{location['location_id']:<12}"
            f"{location['location_name']}"
        )

    print("\n" + "=" * 65)
    print("BATCH VALIDATION")
    print("=" * 65)

    print("Location ID uniqueness: PASSED")
    print("Completed location exclusion: PASSED")
    print("Candidate reconciliation: PASSED")
    print("Batch size validation: PASSED")

    print("\n" + "=" * 65)
    print("BATCH SUMMARY")
    print("=" * 65)

    print(f"Requested batch size: {BATCH_SIZE}")
    print(f"Actual batch size: {len(batch)}")
    print(f"Cities represented: {len(selected_city_counts)}")

    print("Unselected available candidates: " f"{len(candidates) - len(batch)}")

    print("API requests made: 0")
    print(f"Output file: {output_path}")

    print("\nNEXT SENSOR DISCOVERY BATCH CREATED")

    return output_path


if __name__ == "__main__":
    main()
