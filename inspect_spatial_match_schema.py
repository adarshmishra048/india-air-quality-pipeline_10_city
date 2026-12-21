import json
from pathlib import Path

BASE_DIR = Path("data/discovery/location_spatial_matches")


def main():
    print("=" * 65)
    print("SPATIAL MATCH SCHEMA INSPECTION")
    print("=" * 65)

    files = sorted(BASE_DIR.glob("*.json"))

    if not files:
        raise FileNotFoundError("No spatial match files found.")

    source_file = files[-1]

    with source_file.open(encoding="utf-8") as file:
        data = json.load(file)

    print(f"\nSource file: {source_file}")
    print(f"Root type: {type(data).__name__}")

    if not isinstance(data, dict):
        raise ValueError("Expected a JSON object.")

    print("\nTOP-LEVEL FIELDS")
    print("-" * 65)

    for key, value in data.items():
        print(f"{key:<30} {type(value).__name__}")

        if isinstance(value, list):
            print(f"  Total records: {len(value)}")

            if value:
                print("\n  First record:")
                print(
                    json.dumps(
                        value[0],
                        indent=4,
                        ensure_ascii=False,
                    )
                )

        elif isinstance(value, dict):
            print(
                json.dumps(
                    value,
                    indent=4,
                    ensure_ascii=False,
                )
            )

        else:
            print(f"  Value: {value}")

    print("\n" + "=" * 65)
    print("SCHEMA INSPECTION COMPLETED")
    print("=" * 65)


if __name__ == "__main__":
    main()
