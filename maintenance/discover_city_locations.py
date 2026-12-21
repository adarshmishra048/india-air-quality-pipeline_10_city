import json
import os

from pathlib import Path
from datetime import datetime, timezone
from math import ceil

import requests

# ==================================================
# CONFIGURATION
# ==================================================

API_BASE_URL = "https://api.openaq.org/v3"

COORDINATES_FILE = Path("config/city_coordinates.json")
CITIES_FILE = Path("config/cities.json")

RAW_DISCOVERY_DIR = Path("data/discovery/openaq/locations")

CANDIDATE_DIR = Path("data/discovery/location_candidates")

LIMIT = 100
MAX_PAGES = 100

RUN_ID = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")


# ==================================================
# LOAD CONFIGURATION
# ==================================================


def load_json(file_path):

    if not file_path.exists():
        raise FileNotFoundError(f"File not found: {file_path}")

    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def load_city_configurations():

    cities = load_json(CITIES_FILE)
    coordinates = load_json(COORDINATES_FILE)

    if not isinstance(cities, list):
        raise ValueError("cities.json must contain a list.")

    if not isinstance(coordinates, list):
        raise ValueError("city_coordinates.json must contain a list.")

    city_ids = {city["city_id"] for city in cities}

    for config in coordinates:

        if config["city_id"] not in city_ids:
            raise ValueError(
                f"Unknown city in coordinates configuration: " f"{config['city_id']}"
            )

    return coordinates


# ==================================================
# SAVE ORIGINAL API RESPONSE
# ==================================================


def save_raw_discovery_response(response, city_id, page):

    output_dir = RAW_DISCOVERY_DIR / f"city_id={city_id}"

    output_dir.mkdir(parents=True, exist_ok=True)

    filename = f"{RUN_ID}_page_{page:03d}.json"

    file_path = output_dir / filename

    file_path.write_text(response.text, encoding="utf-8")

    return file_path


# ==================================================
# FETCH ALL LOCATION PAGES FOR ONE CITY
# ==================================================


def fetch_city_locations(session, city_config):

    city_id = city_config["city_id"]

    latitude = city_config["latitude"]
    longitude = city_config["longitude"]

    radius = city_config["search_radius_meters"]

    url = f"{API_BASE_URL}/locations"

    all_locations = []
    raw_file_paths = []

    page = 1
    expected_pages = None

    while page <= MAX_PAGES:

        params = {
            "coordinates": f"{latitude},{longitude}",
            "radius": radius,
            "iso": "IN",
            "limit": LIMIT,
            "page": page,
        }

        print(f"\nFetching {city_id} - page {page}")

        response = session.get(url, params=params, timeout=(10, 30))

        response.raise_for_status()

        # Archive the original body before parsing.
        raw_path = save_raw_discovery_response(response, city_id, page)

        raw_file_paths.append(str(raw_path))

        data = response.json()

        if not isinstance(data, dict):
            raise ValueError("Invalid API response: expected a JSON object.")

        results = data.get("results")
        meta = data.get("meta", {})

        if not isinstance(results, list):
            raise ValueError("Invalid API response: results must be a list.")

        if not isinstance(meta, dict):
            raise ValueError("Invalid API response: meta must be an object.")

        returned_page = meta.get("page")

        if returned_page is not None and returned_page != page:
            raise ValueError(
                f"Requested page {page}, " f"but API returned page {returned_page}."
            )

        found = meta.get("found")

        # Exact integer totals allow us to calculate
        # the number of pages.
        if (
            expected_pages is None
            and isinstance(found, int)
            and not isinstance(found, bool)
        ):
            expected_pages = max(1, ceil(found / LIMIT))

        all_locations.extend(results)

        print(f"Page {page}: " f"{len(results)} locations retrieved.")

        # Stop when all known pages have been retrieved.
        if expected_pages is not None and page >= expected_pages:
            break

        # For unknown totals, stop at a short or empty page.
        if len(results) < LIMIT:
            break

        page += 1

    else:
        raise RuntimeError(
            f"Maximum page limit ({MAX_PAGES}) reached " f"for city {city_id}."
        )

    return {
        "locations": all_locations,
        "pages_retrieved": page,
        "raw_file_paths": raw_file_paths,
    }


# ==================================================
# DISCOVER LOCATIONS FOR ALL CITIES
# ==================================================


def discover_all_city_locations():

    api_key = os.getenv("OPENAQ_API_KEY")

    if not api_key:
        raise RuntimeError("OPENAQ_API_KEY environment variable is missing.")

    city_configs = load_city_configurations()

    session = requests.Session()

    session.headers.update({"X-API-Key": api_key, "Accept": "application/json"})

    candidate_locations = {}

    city_summaries = []

    print("=" * 60)
    print("OPENAQ MULTI-CITY LOCATION DISCOVERY")
    print("=" * 60)

    print(f"Cities to search: {len(city_configs)}")

    try:

        for city_config in city_configs:

            city_id = city_config["city_id"]

            print("\n" + "=" * 60)
            print(f"CITY: {city_id.upper()}")
            print("=" * 60)

            summary = {
                "city_id": city_id,
                "status": "failed",
                "locations_found": 0,
                "pages_retrieved": 0,
                "raw_file_paths": [],
                "error": None,
            }

            try:

                result = fetch_city_locations(session, city_config)

                locations = result["locations"]

                summary["status"] = "success"
                summary["locations_found"] = len(locations)
                summary["pages_retrieved"] = result["pages_retrieved"]
                summary["raw_file_paths"] = result["raw_file_paths"]

                # Deduplicate locations across city searches.
                for location in locations:

                    location_id = location.get("id")

                    if location_id is None:
                        print(
                            "WARNING: Location without ID "
                            "found; preserved in raw response only."
                        )
                        continue

                    if location_id not in candidate_locations:

                        candidate_locations[location_id] = {
                            "location": location,
                            "discovered_near_city_ids": [],
                        }

                    nearby_cities = candidate_locations[location_id][
                        "discovered_near_city_ids"
                    ]

                    if city_id not in nearby_cities:
                        nearby_cities.append(city_id)

                print(f"Locations discovered: {len(locations)}")

            except Exception as error:

                summary["error"] = str(error)

                print(f"Discovery failed for {city_id}: {error}")

            city_summaries.append(summary)

    finally:
        session.close()

    # ==================================================
    # SAVE CANDIDATE REPORT
    # ==================================================

    CANDIDATE_DIR.mkdir(parents=True, exist_ok=True)

    candidate_report = {
        "run_id": RUN_ID,
        "created_at": datetime.now(timezone.utc).isoformat(),
        "country_code": "IN",
        "total_city_searches": len(city_configs),
        "successful_city_searches": sum(
            1 for item in city_summaries if item["status"] == "success"
        ),
        "failed_city_searches": sum(
            1 for item in city_summaries if item["status"] == "failed"
        ),
        "unique_locations_discovered": len(candidate_locations),
        "city_summaries": city_summaries,
        "candidates": list(candidate_locations.values()),
    }

    report_path = CANDIDATE_DIR / f"{RUN_ID}.json"

    with report_path.open("w", encoding="utf-8") as file:

        json.dump(candidate_report, file, indent=4, ensure_ascii=False)

    # ==================================================
    # FINAL SUMMARY
    # ==================================================

    print("\n" + "=" * 60)
    print("LOCATION DISCOVERY SUMMARY")
    print("=" * 60)

    print(f"Cities searched: {len(city_configs)}")

    print("Successful searches: " f"{candidate_report['successful_city_searches']}")

    print("Failed searches: " f"{candidate_report['failed_city_searches']}")

    print("Unique locations discovered: " f"{len(candidate_locations)}")

    print(f"\nCandidate report: {report_path}")

    print("\nLOCATION DISCOVERY COMPLETED")


if __name__ == "__main__":
    discover_all_city_locations()
