import json
from pathlib import Path

BASE_DIR = Path("data/reference/city_boundaries")


def inspect():
    manifest_path = BASE_DIR / "manifest.json"

    with manifest_path.open(encoding="utf-8") as file:
        manifest = json.load(file)

    print("=" * 65)
    print("CITY BOUNDARY DATASET METADATA")
    print("=" * 65)

    print(json.dumps(manifest, indent=4, ensure_ascii=False))

    print("\n" + "=" * 65)
    print("GEOJSON FILE INSPECTION")
    print("=" * 65)

    for path in sorted(BASE_DIR.rglob("*.geojson")):
        with path.open(encoding="utf-8") as file:
            data = json.load(file)

        print(f"\nFile: {path}")
        print("Type:", data.get("type"))
        print("Name:", data.get("name"))
        print("CRS:", data.get("crs"))
        print("Features:", len(data.get("features", [])))

        if data.get("features"):
            properties = data["features"][0].get("properties", {})
            print("First feature property names:", list(properties.keys()))


if __name__ == "__main__":
    inspect()
