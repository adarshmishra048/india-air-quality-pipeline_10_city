import json
from pathlib import Path
from datetime import datetime, timezone
from collections import defaultdict

INPUT_DIR = Path("data/discovery/unmatched_location_reviews")
OUTPUT_DIR = Path("data/discovery/manual_location_decisions")


# These are investigation hypotheses, not verified decisions.
REVIEW_HINTS = {
    6299494: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "delhi_ncr",
        "reason": "Khora is associated with the Ghaziabad area, outside Delhi NCT.",
    },
    3409476: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "mumbai_metropolitan_region",
        "reason": "CBD Belapur is associated with Navi Mumbai.",
    },
    3409478: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "mumbai_metropolitan_region",
        "reason": "Bhayandar West is associated with Mira-Bhayandar.",
    },
    6981: {
        "category": "boundary_investigation",
        "proposed_city_id": "kolkata",
        "proposed_region_id": None,
        "reason": "Fort William appears to be within Kolkata; investigate the downloaded boundary.",
    },
    10851: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "kolkata_metropolitan_region",
        "reason": "Bidhannagar has a separate municipal administration.",
    },
    1236037: {
        "category": "geographic_investigation",
        "proposed_city_id": None,
        "proposed_region_id": "kolkata_metropolitan_region",
        "reason": "Dhopagachi requires precise locality and administrative-boundary verification.",
    },
    3409509: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "kolkata_metropolitan_region",
        "reason": "Barrackpore has a separate municipal administration.",
    },
    3409434: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "bengaluru_metropolitan_region",
        "reason": "Jigani has a separate local administrative identity from BBMP.",
    },
    5599: {
        "category": "boundary_investigation",
        "proposed_city_id": "hyderabad",
        "proposed_region_id": None,
        "reason": "Bollaram requires verification against the applicable GHMC boundary version.",
    },
    344104: {
        "category": "boundary_investigation",
        "proposed_city_id": "hyderabad",
        "proposed_region_id": None,
        "reason": "Kompally requires verification against the applicable GHMC boundary version.",
    },
    346258: {
        "category": "boundary_investigation",
        "proposed_city_id": "hyderabad",
        "proposed_region_id": None,
        "reason": "Kokapet requires verification against current Hyderabad-area municipal boundaries.",
    },
    3409433: {
        "category": "boundary_investigation",
        "proposed_city_id": "jaipur",
        "proposed_region_id": None,
        "reason": "Investigate whether the Sitapura station falls within the intended Jaipur municipal boundary.",
    },
    11608: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "pune_metropolitan_region",
        "reason": "Bhosari is associated with Pimpri-Chinchwad rather than Pune Municipal Corporation.",
    },
    11610: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "pune_metropolitan_region",
        "reason": "Nigdi is associated with Pimpri-Chinchwad rather than Pune Municipal Corporation.",
    },
    3409331: {
        "category": "likely_outside_city",
        "proposed_city_id": None,
        "proposed_region_id": "pune_metropolitan_region",
        "reason": "Bhosari is associated with Pimpri-Chinchwad rather than Pune Municipal Corporation.",
    },
    3409523: {
        "category": "geographic_investigation",
        "proposed_city_id": None,
        "proposed_region_id": "pune_metropolitan_region",
        "reason": "Bhumkar Nagar requires precise administrative-boundary verification.",
    },
    228297: {
        "category": "boundary_investigation",
        "proposed_city_id": "ahmedabad",
        "proposed_region_id": None,
        "reason": "Investigate whether the airport location is included in the intended Ahmedabad boundary.",
    },
    228303: {
        "category": "boundary_investigation",
        "proposed_city_id": "ahmedabad",
        "proposed_region_id": None,
        "reason": "Investigate whether the Bopal location is included in the intended Ahmedabad boundary.",
    },
}


def load_latest_review():
    files = sorted(
        INPUT_DIR.glob("*.json"),
        key=lambda path: path.stat().st_mtime,
    )

    if not files:
        raise FileNotFoundError("No unmatched review file found.")

    source_file = files[-1]

    with source_file.open("r", encoding="utf-8") as file:
        report = json.load(file)

    return source_file, report["review_records"]


def main():
    print("=" * 65)
    print("MANUAL LOCATION DECISION PREPARATION")
    print("=" * 65)

    source_file, records = load_latest_review()

    print(f"\nSource: {source_file}")
    print(f"Source records: {len(records)}")

    target_location_ids = set(REVIEW_HINTS)

    records = [
        record for record in records if record["location_id"] in target_location_ids
    ]

    found_location_ids = {record["location_id"] for record in records}

    missing_location_ids = target_location_ids - found_location_ids

    if missing_location_ids:
        raise ValueError(
            f"Missing expected location IDs: {sorted(missing_location_ids)}"
        )

    if len(records) != len(target_location_ids):
        raise ValueError("Unexpected number of review candidates.")

    print(f"Target candidates selected: {len(records)}")

    decisions = []

    for record in records:
        location_id = record["location_id"]

        hint = REVIEW_HINTS.get(location_id)

        if hint is None:
            raise ValueError(
            f"No review hypothesis defined for location ID {location_id}"
        )

        decision = {
            "location_id": location_id,
            "location_name": record["location_name"],
            "latitude": record["latitude"],
            "longitude": record["longitude"],
            "provider": record["provider"],
            "owner": record["owner"],
            "discovery_city_ids": record["discovery_city_ids"],
            "review_category": hint["category"],
            "proposed_city_id": hint["proposed_city_id"],
            "proposed_region_id": hint["proposed_region_id"],
            "decision_reason": hint["reason"],
            # Evidence must be supplied before a final decision.
            "evidence_source": None,
            "evidence_notes": None,
            "confidence": None,
            # No automatic administrative decision.
            "classification_status": "pending",
            "review_status": "not_reviewed",
            "reviewed_at": None,
        }

        decisions.append(decision)

    # Identify distinct OpenAQ IDs sharing exact coordinates.
    coordinate_groups = defaultdict(list)

    for decision in decisions:
        coordinate = (
            decision["latitude"],
            decision["longitude"],
        )
        coordinate_groups[coordinate].append(decision["location_id"])

    shared_coordinate_groups = [
        {
            "latitude": coordinate[0],
            "longitude": coordinate[1],
            "location_ids": location_ids,
        }
        for coordinate, location_ids in coordinate_groups.items()
        if len(location_ids) > 1
    ]

    for decision in decisions:
        coordinate = (
            decision["latitude"],
            decision["longitude"],
        )

        decision["shared_coordinate_location_ids"] = (
            coordinate_groups[coordinate]
            if len(coordinate_groups[coordinate]) > 1
            else []
        )

    category_counts = defaultdict(int)

    for decision in decisions:
        category_counts[decision["review_category"]] += 1

    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")

    output = {
        "run_id": run_id,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_review_file": str(source_file),
        "total_records": len(decisions),
        "category_counts": dict(category_counts),
        "shared_coordinate_groups": shared_coordinate_groups,
        "decisions": decisions,
    }

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    output_file = OUTPUT_DIR / f"{run_id}.json"

    with output_file.open("w", encoding="utf-8") as file:
        json.dump(output, file, indent=2, ensure_ascii=False)

    print("\n" + "=" * 65)
    print("DECISION REVIEW SUMMARY")
    print("=" * 65)

    for category, count in sorted(category_counts.items()):
        print(f"{category:30} {count}")

    print(f"\nTotal decision records: {len(decisions)}")
    print(f"Shared coordinate groups: {len(shared_coordinate_groups)}")
    print(f"Pending decisions: {len(decisions)}")

    for group in shared_coordinate_groups:
        print(f"Shared coordinates: {group}")

    print(f"\nOutput file: {output_file}")
    print("\nMANUAL DECISION FILE CREATED")


if __name__ == "__main__":
    main()
