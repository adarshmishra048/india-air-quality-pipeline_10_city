import json
from pathlib import Path
from collections import Counter

CANDIDATE_DIR = Path("data/discovery/location_candidates")


def main():
    files = sorted(CANDIDATE_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No candidate reports found.")

    report_file = files[-1]
    with report_file.open("r", encoding="utf-8") as file:
        report = json.load(file)

    candidates = report.get("candidates", [])

    print("=" * 65)
    print("LOCATION CANDIDATE INSPECTION")
    print("=" * 65)

    print(f"Report: {report_file}")
    print(f"Unique candidates: {len(candidates)}")

    print("\nTOP-LEVEL REPORT FIELDS")
    for key in report:
        print(f"- {key}")

    print("\nCITY SEARCH SUMMARY")
    for city in report.get("city_summaries", []):
        print(city)

    print("\nCANDIDATE FIELD STRUCTURE")
    if candidates:
        first = candidates[0]
        location = first.get("location", first)
        print("Candidate fields:", list(first.keys()))
        print("Location fields:", list(location.keys()))

    print("\nFIRST 20 CANDIDATES")
    for candidate in candidates[:20]:
        location = candidate.get("location", candidate)

        coordinates = location.get("coordinates") or {}
        if not isinstance(coordinates, dict):
            coordinates = {}

        print("-" * 55)
        print("ID:", location.get("id"))
        print("Name:", location.get("name"))
        print("Locality:", location.get("locality"))
        print("Country:", location.get("country"))
        print("Provider:", location.get("provider"))
        print("Latitude:", coordinates.get("latitude"))
        print("Longitude:", coordinates.get("longitude"))
        print("Discovered near:", candidate.get("discovered_near_city_ids", []))

    print("\nINSPECTION COMPLETED")


if __name__ == "__main__":
    main()
