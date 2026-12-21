import json
from pathlib import Path
from datetime import datetime, timezone

import requests

BOUNDARY_DIR = Path("data/reference/city_boundaries")

BOUNDARY_SOURCES = {
    "delhi": {
        "filename": "Delhi_Boundary.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/delhi/Delhi_Boundary.geojson",
        "boundary_type": "municipal_boundary",
        "license": "CC BY 4.0",
    },
    "mumbai": {
        "filename": "BMC_Wards.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/mumbai/BMC_Wards.geojson",
        "boundary_type": "ward_union_proxy",
        "license": "CC BY 4.0",
    },
    "kolkata": {
        "filename": "kolkata.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/kolkata/kolkata.geojson",
        "boundary_type": "ward_union_proxy",
        "license": "CC BY 4.0",
    },
    "chennai": {
        "filename": "Wards.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/chennai/Wards.geojson",
        "boundary_type": "ward_union_proxy",
        "license": "CC BY 4.0",
    },
    "bengaluru": {
        "filename": "BBMP.checked.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/bangalore/BBMP.checked.geojson",
        "boundary_type": "municipal_boundary",
        "license": "CC BY 4.0",
    },
    "hyderabad": {
        "filename": "ghmc-area.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/hyderabad/ghmc-area.geojson",
        "boundary_type": "municipal_boundary",
        "license": "CC BY 4.0",
    },
    "lucknow": {
        "filename": "Lucknow_city_boundary.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/lucknow/Lucknow_city_boundary.geojson",
        "boundary_type": "municipal_boundary",
        "license": "CC BY 4.0",
    },
    "jaipur": {
        "filename": "Jaipur_Boundary.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/jaipur/Jaipur_Boundary.geojson",
        "boundary_type": "municipal_boundary",
        "license": "CC BY 4.0",
    },
    "pune": {
        "filename": "pune-admin-wards_2017.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/pune/pune-admin-wards_2017.geojson",
        "boundary_type": "ward_union_proxy",
        "license": "CC BY 4.0",
    },
    "ahmedabad": {
        "filename": "Wards.geojson",
        "url": "https://raw.githubusercontent.com/yashveeeeeeer/india-geodata/main/data/urban/municipal-boundaries/ahmedabad/Wards.geojson",
        "boundary_type": "ward_union_proxy",
        "license": "CC BY-SA 2.5 India",
    },
}


def validate_geojson(data, city_id):
    if not isinstance(data, dict):
        raise ValueError(f"{city_id}: GeoJSON must be an object.")

    geojson_type = data.get("type")

    if geojson_type == "FeatureCollection":
        features = data.get("features")

        if not isinstance(features, list) or not features:
            raise ValueError(f"{city_id}: FeatureCollection has no features.")

    elif geojson_type == "Feature":
        if not data.get("geometry"):
            raise ValueError(f"{city_id}: Feature has no geometry.")

    else:
        raise ValueError(f"{city_id}: Unsupported GeoJSON type: {geojson_type}")


def download_boundary(session, city_id, source):
    response = session.get(source["url"], timeout=(10, 60))

    response.raise_for_status()

    try:
        data = response.json()
    except ValueError as error:
        raise ValueError(f"{city_id}: Downloaded content is not valid JSON.") from error

    validate_geojson(data, city_id)

    output_file = BOUNDARY_DIR / city_id / source["filename"]
    output_file.parent.mkdir(parents=True, exist_ok=True)

    output_file.write_text(response.text, encoding="utf-8")

    return {
        "city_id": city_id,
        "status": "success",
        "file_path": str(output_file),
        "filename": source["filename"],
        "source_url": source["url"],
        "boundary_type": source["boundary_type"],
        "license": source["license"],
        "geojson_type": data["type"],
        "feature_count": (
            len(data["features"]) if data["type"] == "FeatureCollection" else 1
        ),
    }


def main():
    print("=" * 65)
    print("CITY BOUNDARY DATA DOWNLOAD")
    print("=" * 65)

    results = []

    with requests.Session() as session:
        session.headers.update({"User-Agent": "IndiaAirQualityPipeline/1.0"})

        for city_id, source in BOUNDARY_SOURCES.items():
            print(f"\nDownloading: {city_id}")

            try:
                result = download_boundary(session, city_id, source)

                results.append(result)

                print(f"Status: SUCCESS")
                print(f"Features: {result['feature_count']}")
                print(f"Saved: {result['file_path']}")

            except Exception as error:
                results.append(
                    {
                        "city_id": city_id,
                        "status": "failed",
                        "error": str(error),
                        "source_url": source["url"],
                    }
                )

                print(f"Status: FAILED")
                print(f"Error: {error}")

    manifest = {
        "created_at": datetime.now(timezone.utc).isoformat(),
        "source_dataset": ("DataMeet Municipal Spatial Data"),
        "catalog_url": (
            "https://yashveeeeeeer.github.io/" "india-geodata/datasets/urban-municipal/"
        ),
        "coordinate_reference_system": "EPSG:4326",
        "total_cities": len(results),
        "successful_downloads": sum(item["status"] == "success" for item in results),
        "failed_downloads": sum(item["status"] == "failed" for item in results),
        "downloads": results,
    }

    manifest_path = BOUNDARY_DIR / "manifest.json"

    BOUNDARY_DIR.mkdir(parents=True, exist_ok=True)

    manifest_path.write_text(
        json.dumps(manifest, indent=4, ensure_ascii=False), encoding="utf-8"
    )

    print("\n" + "=" * 65)
    print("DOWNLOAD SUMMARY")
    print("=" * 65)

    print(f"Cities: {len(results)}")
    print(f"Successful: {manifest['successful_downloads']}")
    print(f"Failed: {manifest['failed_downloads']}")
    print(f"Manifest: {manifest_path}")


if __name__ == "__main__":
    main()
