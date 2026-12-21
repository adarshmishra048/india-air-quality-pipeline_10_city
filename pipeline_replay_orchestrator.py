"""Replay a complete development Bronze -> Silver -> Gold processing run."""

import argparse
from datetime import datetime, timezone
import hashlib
import json
import math
import os
from pathlib import Path
from time import monotonic
from uuid import uuid4

from silver_batch_processing import run_processing
from gold_batch_processing import run_gold

RUN_DIR = Path("data/metadata/pipeline_runs")
SILVER_DIR = Path("data/silver/openaq/measurement_batches")
GOLD_DIR = Path("data/gold/openaq/daily_summary_batches")


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def require(condition, message):
    if not condition:
        raise ValueError(message)


def sha256(path):
    with Path(path).open("rb") as file:
        return hashlib.file_digest(file, "sha256").hexdigest()


def read_json(path):
    with Path(path).open(encoding="utf-8") as file:
        result = json.load(file)
    require(isinstance(result, dict), f"Expected JSON object: {path}")
    return result


def write_run(path, data):
    """Atomically update only this pipeline run's own status document."""
    temp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        with temp.open("x", encoding="utf-8") as file:
            json.dump(data, file, indent=2, ensure_ascii=False, allow_nan=False)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


def snapshot_inputs(manifest_path):
    # Hash the exact manifest bytes that determine the input paths.
    raw = manifest_path.read_bytes()
    manifest = json.loads(raw)
    require(isinstance(manifest, dict), "Invalid extraction manifest.")
    require(isinstance(manifest.get("run_id"), str) and manifest["run_id"],
            "Missing extraction run ID.")
    require(type(manifest.get("total_measurements")) is int
            and manifest["total_measurements"] >= 0, "Invalid Bronze count.")
    extractions = manifest.get("extractions")
    require(isinstance(extractions, list) and extractions, "No extraction records.")
    files = {}
    for extraction in extractions:
        require(isinstance(extraction, dict), "Invalid extraction record.")
        paths = extraction.get("raw_file_paths")
        require(isinstance(paths, list), "Missing raw file paths.")
        for path in paths:
            require(isinstance(path, str) and path, "Invalid Bronze path.")
            resolved = str(Path(path).resolve(strict=True))
            require(resolved not in files, f"Repeated Bronze file: {path}")
            files[resolved] = sha256(path)
    snapshot = {
        "extraction_manifest_sha256": hashlib.sha256(raw).hexdigest(),
        "bronze_files": [{"path": p, "sha256": digest} for p, digest in sorted(files.items())],
    }
    verify_inputs(manifest_path, snapshot)
    return manifest, snapshot


def verify_inputs(manifest_path, snapshot):
    require(sha256(manifest_path) == snapshot["extraction_manifest_sha256"],
            "Extraction manifest changed during replay.")
    for file in snapshot["bronze_files"]:
        require(sha256(file["path"]) == file["sha256"],
                f"Bronze input changed during replay: {file['path']}")


def reconcile(manifest_path, manifest, silver_path, silver, gold_path, gold):
    """Cross-check all stage counts, lineage IDs, paths and development flags."""
    require(silver["extraction_run_id"] == manifest["run_id"]
            and gold["source_extraction_run_id"] == manifest["run_id"]
            and gold["source_silver_run_id"] == silver["run_id"],
            "Pipeline run ID lineage mismatch.")
    require(Path(silver["source_manifest"]).resolve() == manifest_path.resolve()
            and Path(gold["source_extraction_manifest"]).resolve() == manifest_path.resolve()
            and Path(gold["source_silver_file"]).resolve() == silver_path.resolve(),
            "Pipeline file lineage mismatch.")
    require(gold["source_silver_sha256"] == sha256(silver_path),
            "Gold source Silver checksum mismatch.")
    total = manifest["total_measurements"]
    accepted = silver["quality_counts"]["accepted"]
    excluded = total - accepted
    require(0 <= accepted <= total
            and total == silver["total_bronze_records"] == silver["total_silver_records"]
            == len(silver["records"]) == gold["total_silver_records"],
            "Bronze/Silver/Gold record count mismatch.")
    require(sum(silver["quality_counts"].values()) == total
            and gold["total_accepted_measurements"] == accepted
            and gold["total_excluded_records"] == excluded,
            "Silver/Gold quality count mismatch.")
    require(manifest["total_sensors"] == silver["total_sensors"]
            == gold["total_summaries"] == len(gold["daily_summaries"]),
            "Sensor and daily summary count mismatch.")
    silver_ids = {s["sensor_id"] for s in silver["sensor_summaries"]}
    gold_ids = {r["sensor_id"] for r in gold["daily_summaries"]}
    require(silver_ids == gold_ids and len(gold_ids) == gold["total_summaries"],
            "Gold sensor ID reconciliation failed.")
    require(sum(r["measurement_count"] for r in gold["daily_summaries"]) == accepted,
            "Gold summary measurement count mismatch.")
    require(sum(r["development_aggregation_eligible"] is True
                for r in gold["daily_summaries"]) == gold["development_eligible_summaries"],
            "Gold eligibility count mismatch.")
    for batch in (silver, gold):
        require(batch["registry_type"] == "development_pilot"
                and batch["production_approved"] is False,
                "Production safety validation failed.")
    require(all(r["production_approved"] is False for r in gold["daily_summaries"]),
            "Production safety validation failed at summary level.")
    return {
        "bronze_records": total,
        "silver_records": len(silver["records"]),
        "accepted_silver_records": accepted,
        "excluded_silver_records": excluded,
        "gold_daily_summaries": gold["total_summaries"],
        "development_eligible_summaries": gold["development_eligible_summaries"],
        "gold_quality_status_counts": gold["quality_status_counts"],
        "gold_date_utc": gold["date"],
        "gold_file_sha256": sha256(gold_path),
        "lineage_validation": "passed",
        "count_reconciliation": "passed",
        "production_safety_validation": "passed",
    }


def run_pipeline(manifest_path, min_coverage=75.0, *, run_dir=RUN_DIR,
                 silver_dir=SILVER_DIR, gold_dir=GOLD_DIR):
    """Run the local stages and retain a separate status manifest for each attempt."""
    require(type(min_coverage) in (float, int) and math.isfinite(min_coverage)
            and 0 < min_coverage <= 100, "Invalid minimum coverage.")
    manifest_path = Path(manifest_path)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ") + "_" + uuid4().hex[:12]
    run_dir = Path(run_dir)
    run_dir.mkdir(parents=True, exist_ok=True)
    run_path = run_dir / f"{run_id}.json"
    stages = {name: {"status": "pending"} for name in
              ("input_snapshot", "silver", "gold", "reconciliation")}
    run = {
        "run_id": run_id, "started_at": utc_now(), "completed_at": None,
        "execution_mode": "offline_replay", "status": "running",
        "production_approved": False, "api_requests_made": 0,
        "source_extraction_manifest": str(manifest_path),
        "source_extraction_run_id": None, "minimum_coverage_percentage": min_coverage,
        "input_snapshot": None, "silver_file": None, "gold_file": None,
        "stages": stages, "summary": None, "error": None,
    }
    # Reserve the unique run manifest name, without overwriting any previous run.
    with run_path.open("x", encoding="utf-8") as file:
        json.dump(run, file, indent=2, ensure_ascii=False)
    started = monotonic()
    current = None

    def begin(stage):
        nonlocal current
        current = stage
        stages[stage].update(status="running", started_at=utc_now())
        write_run(run_path, run)
        print(f"\nSTARTING STAGE: {stage.upper()}")

    def finish(stage):
        stages[stage].update(status="success", completed_at=utc_now())
        write_run(run_path, run)
        print(f"STAGE PASSED: {stage.upper()}")

    try:
        begin("input_snapshot")
        manifest, snapshot = snapshot_inputs(manifest_path)
        run["source_extraction_run_id"] = manifest["run_id"]
        run["input_snapshot"] = snapshot
        finish("input_snapshot")

        begin("silver")
        silver_path = Path(run_processing(manifest_path, output_dir=Path(silver_dir)))
        run["silver_file"] = str(silver_path)
        silver = read_json(silver_path)
        run["silver_sha256"] = sha256(silver_path)
        verify_inputs(manifest_path, snapshot)
        finish("silver")

        begin("gold")
        gold_path = Path(run_gold(silver_path, output_dir=Path(gold_dir),
                                  threshold=min_coverage))
        run["gold_file"] = str(gold_path)
        gold = read_json(gold_path)
        finish("gold")

        begin("reconciliation")
        verify_inputs(manifest_path, snapshot)
        require(sha256(silver_path) == run["silver_sha256"], "Silver changed during replay.")
        require(gold["minimum_coverage_percentage"] == min_coverage,
                "Gold coverage policy mismatch.")
        run["summary"] = reconcile(manifest_path, manifest, silver_path, silver, gold_path, gold)
        finish("reconciliation")
        run["status"] = "success"

    except (Exception, KeyboardInterrupt) as error:
        status = "interrupted" if isinstance(error, KeyboardInterrupt) else "failed"
        if current:
            stages[current].update(status=status, completed_at=utc_now())
        run["status"] = status
        run["error"] = {"stage": current, "type": type(error).__name__, "message": str(error)}
        print(f"\nPIPELINE {status.upper()}: {error}")
        raise

    finally:
        run["completed_at"] = utc_now()
        run["elapsed_seconds"] = round(monotonic() - started, 3)
        write_run(run_path, run)
        print(f"\nPipeline run manifest: {run_path}")

    print("\n" + "=" * 72)
    print("OFFLINE PIPELINE REPLAY SUMMARY")
    print("=" * 72)
    for stage, details in stages.items():
        print(f"{stage:<22} {details['status'].upper()}")
    for key, value in run["summary"].items():
        if key != "gold_file_sha256":
            print(f"{key}: {value}")
    print("API requests made: 0")
    print("Production approved: False")
    print("PIPELINE REPLAY COMPLETED")
    return run_path


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True, type=Path)
    parser.add_argument("--min-coverage", type=float, default=75.0)
    args = parser.parse_args()
    run_pipeline(args.manifest, args.min_coverage)
