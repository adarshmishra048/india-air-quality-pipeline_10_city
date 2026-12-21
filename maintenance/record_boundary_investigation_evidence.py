"""Record ward geometry evidence for three pending OpenAQ decisions.

Run from the pipeline root with Python 3.10+, Shapely 2.1+ and PyProj 3+.
By default, read the corrected 18-record batch. Use --source for a partial
or complete report. Recheck stored evidence before filling missing entries.
A complete matching report needs no new file. Inputs are always read-only.
"""

import argparse
from collections import Counter
from copy import deepcopy
from datetime import datetime, timezone
from hashlib import sha256
import json
from pathlib import Path

import pyproj
import shapely
from pyproj import CRS, Transformer
from shapely.geometry import Point, Polygon, shape
from shapely.ops import nearest_points

DISCOVERY = Path("data/discovery")
DEFAULT_SOURCE = DISCOVERY / "manual_location_decisions/20261220T112619686614Z.json"
OUTPUT_DIR = DISCOVERY / "boundary_investigation_evidence"
WARD_DIR = Path("data/reference/city_boundaries")

# Only these IDs should acquire evidence in this investigation.
TARGETS = {6981: "kolkata", 228297: "ahmedabad", 228303: "ahmedabad"}
# Filename, property containing the ward label, projected CRS, feature count.
LAYERS = {
    "kolkata": ("kolkata.geojson", "WARD", "EPSG:32645", 141),
    "ahmedabad": ("Wards.geojson", "Name", "EPSG:32643", 48),
}
LIMITATION = (
    "Ward polygons are a proxy for municipal limits. The applicable date "
    "and full administrative coverage are unconfirmed. A gap or a short "
    "distance alone cannot establish municipal membership."
)


def read_source(path):
    raw = path.read_bytes()
    data = json.loads(raw)
    if not isinstance(data, dict) or not isinstance(data.get("decisions"), list):
        raise ValueError("Expected a JSON object with a decisions list.")
    rows = data["decisions"]
    if len(rows) != 18 or data.get("total_records") != len(rows):
        raise ValueError("Select the corrected batch of 18 manual decisions.")
    if any(not isinstance(r, dict) or type(r.get("location_id")) is not int for r in rows):
        raise ValueError("Each decision needs an integer location_id.")
    indexed = {r["location_id"]: r for r in rows}
    if len(indexed) != len(rows):
        raise ValueError("Duplicate location IDs in the manual decisions.")
    missing = TARGETS.keys() - indexed.keys()
    if missing:
        raise ValueError(f"Missing target IDs {sorted(missing)}")
    if Counter(r.get("review_category") for r in rows) != data.get("category_counts"):
        raise ValueError("Review category counts disagree with the records.")
    for location_id, city in TARGETS.items():
        row = indexed[location_id]
        if (row.get("proposed_city_id") != city
                or row.get("review_category") != "boundary_investigation"
                or row.get("classification_status") != "pending"):
            raise ValueError(f"Check the proposed city, category and status of {location_id}.")
        existing = row.get("spatial_evidence")
        if existing is not None and not isinstance(existing, dict):
            raise ValueError(
                f"Location {location_id} has malformed spatial_evidence. "
                "Expected an object or null. Check the original decision file."
            )
    return data, sha256(raw).hexdigest()


def load_wards(city):
    filename, label_key, utm, count = LAYERS[city]
    path = WARD_DIR / city / filename
    raw = path.read_bytes()
    data = json.loads(raw)
    features = data.get("features")
    if (data.get("type") != "FeatureCollection"
            or not isinstance(features, list) or len(features) != count):
        raise ValueError(f"Expected {count} ward features in {path}.")
    crs = (data.get("crs") or {}).get("properties", {}).get("name", "OGC:CRS84")
    if not CRS.from_user_input(crs).equals(CRS.from_epsg(4326), ignore_axis_order=True):
        raise ValueError(f"Check the coordinate system of {path}.")

    forward = Transformer.from_crs(crs, utm, always_xy=True)
    inverse = Transformer.from_crs(utm, "EPSG:4326", always_xy=True)
    original, projected, labels = [], [], []
    for index, feature in enumerate(features):
        if not feature.get("geometry"):
            raise ValueError(f"Missing geometry in {path} at index {index}.")
        ward = shapely.force_2d(shape(feature["geometry"]))
        if ward.geom_type not in {"Polygon", "MultiPolygon"} or ward.is_empty or not ward.is_valid:
            raise ValueError(f"Invalid ward in {path} at index {index}.")
        metric = shapely.transform(ward, forward.transform, interleaved=False)
        if metric.is_empty or not metric.is_valid:
            raise ValueError(f"Invalid projected ward at index {index} in {path}.")
        original.append(ward)
        projected.append(metric)
        labels.append(str(feature["properties"][label_key]))

    union = shapely.union_all(original)
    if union.is_empty or not union.is_valid:
        raise ValueError(f"Invalid combined geometry in {path}.")
    metadata = {
        "file_path": str(path),
        "sha256": sha256(raw).hexdigest(),
        "layer_name": data.get("name"),
        "boundary_type": "ward_union_proxy",
        "feature_count": len(features),
        "input_crs": crs,
        "distance_crs": utm,
        "ward_label_property": label_key,
        "limitation": LIMITATION,
    }
    return metadata, union, projected, labels, forward, inverse


def position_in_layer(point, union):
    """Check coverage first so an island inside a hole is handled correctly."""
    if union.contains(point):
        return "inside_ward_union"
    if union.covers(point):
        return "on_ward_union_boundary"
    for part in shapely.get_parts(union):
        if Polygon(part.exterior).contains(point):
            return "enclosed_gap"
    return "outside_outer_rings"


def measure(row, layer):
    metadata, union, wards, labels, forward, inverse = layer
    lon, lat = row["longitude"], row["latitude"]
    if (type(lon) not in (float, int) or type(lat) not in (float, int)
            or not -180 <= lon <= 180 or not -90 <= lat <= 90):
        raise ValueError(f"Invalid coordinates for {row['location_id']}.")
    point = Point(lon, lat)
    projected = Point(*forward.transform(lon, lat, errcheck=True))
    position = position_in_layer(point, union)

    # Measure to the line around each ward. The first point is on that line.
    distances = sorted((g.boundary.distance(projected), i) for i, g in enumerate(wards))
    nearest = []
    for distance, index in distances[:3]:
        edge, _ = nearest_points(wards[index].boundary, projected)
        x, y = inverse.transform(edge.x, edge.y, errcheck=True)
        nearest.append({
            "feature_index": index,
            "ward": labels[index],
            "distance_meters": round(distance, 2),
            "nearest_boundary_point": {
                "latitude": round(y, 8),
                "longitude": round(x, 8),
                "utm_easting_m": round(edge.x, 3),
                "utm_northing_m": round(edge.y, 3),
            },
        })
    return {
        "layer_id": row["proposed_city_id"],
        "distance_crs": metadata["distance_crs"],
        "inside_layer_bounds": bool(union.envelope.covers(point)),
        "inside_or_on_ward_union": bool(union.covers(point)),
        "position": position,
        "nearest_wards": nearest,
    }


def build_report(path):
    source, digest = read_source(path)
    return enrich_decisions(path, source, digest)


def enrich_decisions(path, source, digest):
    layers = {city: load_wards(city) for city in LAYERS}
    report = deepcopy(source)
    added, matched = [], []
    for row in report["decisions"]:
        city = TARGETS.get(row["location_id"])
        if city is None:
            continue
        evidence = measure(row, layers[city])
        existing = row.get("spatial_evidence") or {}
        # Existing values and extra reviewer fields must never be overwritten.
        conflicts = [key for key in evidence
                     if key in existing and existing[key] != evidence[key]]
        if conflicts:
            raise ValueError(
                f"Location {row['location_id']} differs from the current ward "
                f"calculation in {', '.join(conflicts)}. Check the coordinates "
                "and ward files, or use --source with the original manual decisions."
            )
        if evidence.keys() <= existing.keys():
            matched.append(row["location_id"])
            continue

        added.append(row["location_id"])
        row["spatial_evidence"] = {**evidence, **existing}
        best = evidence["nearest_wards"][0]
        if row.get("evidence_source") is None:
            row["evidence_source"] = layers[city][0]["file_path"]
        if row.get("evidence_notes") is None:
            row["evidence_notes"] = (
                f"Ward map position = {evidence['position']}. "
                f"Nearest ward edge = {best['ward']} at {best['distance_meters']:.2f} m. "
                "Municipal membership remains unresolved."
            )

    if not added:
        # Return the input unchanged, including its original run ID and lineage.
        return source

    now = datetime.now(timezone.utc)
    report.update({
        "run_id": now.strftime("%Y%m%dT%H%M%S%fZ"),
        "created_at": now.isoformat(),
        "boundary_layers": {
            **source.get("boundary_layers", {}),
            **{city: layer[0] for city, layer in layers.items()},
        },
        "method": "2D point coverage on the ward union. Nearest three ward edges "
                  "ranked in local UTM before rounding. Feature indexes start at zero.",
        "software": {"shapely": shapely.__version__, "pyproj": pyproj.__version__},
        "evidence_location_ids": sorted(TARGETS),
        "evidence_added_ids": sorted(added),
        "evidence_matched_ids": sorted(matched),
        "classification_counts": dict(Counter(r["classification_status"]
                                               for r in report["decisions"])),
    })
    # When completing a partial report, retain its original decision references.
    prefix = "parent_report" if "source_decision_run_id" in source else "source_decision"
    report.update({
        f"{prefix}_file": str(path),
        f"{prefix}_sha256": digest,
        f"{prefix}_run_id": source["run_id"],
        f"{prefix}_created_at": source.get("created_at"),
    })
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", type=Path, default=DEFAULT_SOURCE)
    args = parser.parse_args()
    print("BOUNDARY INVESTIGATION EVIDENCE")
    print(f"Input file: {args.source.resolve()}", flush=True)
    try:
        source, digest = read_source(args.source)
        report = enrich_decisions(args.source, source, digest)
    except (ValueError, FileNotFoundError) as error:
        parser.exit(1, f"Cannot process input. {error} No report written.\n")

    changed = report is not source
    added = report["evidence_added_ids"] if changed else []
    matched = report["evidence_matched_ids"] if changed else sorted(TARGETS)
    counts = Counter(r["classification_status"] for r in report["decisions"])
    print(f"Source decisions: {report['total_records']}")
    print(f"Evidence added or completed: {len(added)}")
    print(f"Existing results matched: {len(matched)}")
    print(f"Classifications unchanged: {dict(counts)}")
    for row in report["decisions"]:
        if row["location_id"] in TARGETS:
            result = row["spatial_evidence"]
            edge = result["nearest_wards"][0]
            print(f"{row['location_id']} | {row['location_name']} | "
                  f"{edge['ward']} | {edge['distance_meters']:.2f} m | {result['position']}")
    if not changed:
        print("All three results match. No new report written.")
        return

    payload = json.dumps(report, indent=2, ensure_ascii=False, allow_nan=False)
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    path = OUTPUT_DIR / (report["run_id"] + ".json")
    with path.open("x", encoding="utf-8") as output:
        output.write(payload + "\n")
    print(f"Report saved: {path}")


if __name__ == "__main__":
    main()
