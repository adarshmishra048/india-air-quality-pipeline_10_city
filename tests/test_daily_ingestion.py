"""Synthetic offline tests: no credentials, SDK, cloud or persistent ledger."""

from datetime import datetime, timedelta, timezone
import gzip
import hashlib
import json
from pathlib import Path

import tempfile
import unittest

from supabase_integration import daily_ingestion as d

LIVE_ID = "20261229T082856555264Z_b5368cd2a72a"
EXTRACTION_ID = "20261229T082929964027Z_20e6cc47139e"
PROCESSING_ID = "20261229T082929973429Z_fe9253af7c98"


def _raises(exception, match=None):
    case = unittest.TestCase()
    return (
        case.assertRaisesRegex(exception, match)
        if match
        else case.assertRaises(exception)
    )


def write(path, document):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(document, ensure_ascii=False), encoding="utf-8")


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def stages(*names):
    return {n: {"status": "success"} for n in names}


def mutate(path, function):
    doc = json.loads(path.read_text())
    function(doc)
    write(path, doc)


def build_batch(tmp_path):
    root = tmp_path
    day = (datetime.now(timezone.utc).date() - timedelta(days=1)).isoformat()
    next_day = (datetime.fromisoformat(day) + timedelta(days=1)).date().isoformat()
    live = root / f"data/metadata/live_pipeline_runs/{LIVE_ID}.json"
    ext = root / f"data/metadata/extraction_manifests/{EXTRACTION_ID}.json"
    proc = (
        root
        / f"data/metadata/live_pipeline_runs/{LIVE_ID}/processing/{PROCESSING_ID}.json"
    )
    registry = root / "data/discovery/refreshed_pilot_registries/test"
    silver = root / "data/silver/openaq/measurements/batch.json"
    gold = root / "data/gold/openaq/daily_summary_batches/batch.json"
    cities, locations, sensors = [], [], []
    for i, city in enumerate(sorted(d.CITIES), 1):
        cities.append(
            dict(city_id=city, city_name=city.capitalize(), country_code="IN")
        )
        locations.append(
            dict(
                location_id=200 + i,
                city_id=city,
                development_enabled=True,
                production_enabled=False,
                pipeline_status="enabled_for_testing",
                is_monitor=True,
                is_mobile=False,
            )
        )
        sensors.append(
            dict(
                sensor_id=100 + i,
                location_id=200 + i,
                city_id=city,
                development_ingestion_eligible=True,
                pipeline_enabled=True,
                production_enabled=False,
                activation_scope="development_pilot",
                parameter="pm25",
                parameter_id=2,
                unit="µg/m³",
                standard_unit="µg/m³",
                conversion_factor=1.0,
            )
        )
    write(registry / "cities.json", cities)
    write(registry / "locations.json", locations)
    write(registry / "sensors.json", sensors)
    write(
        registry / "manifest.json",
        dict(
            activation_scope="development_pilot",
            target_parameter="pm25",
            standard_unit="µg/m³",
            sensors_per_city=1,
            selected_cities=10,
            selected_locations=10,
            selected_sensors=10,
            pipeline_enabled_sensors=10,
            production_enabled_sensors=0,
            selected_sensor_ids=[row["sensor_id"] for row in sensors],
        ),
    )
    write(silver, {"synthetic": True})
    write(gold, {"synthetic": True})
    rows, snapshot, raw_paths = [], [], []
    for i, city in enumerate(sorted(d.CITIES), 1):
        count = i + 2
        sensor = 100 + i
        path = root / f"data/bronze/openaq/measurements/sensor_id={sensor}/page.json"
        write(
            path,
            {
                "meta": {"page": 1, "found": count},
                "results": [{"value": j} for j in range(count)],
            },
        )
        raw_paths.append(path)
        rows.append(
            dict(
                city_id=city,
                sensor_id=sensor,
                location_id=200 + i,
                parameter="pm25",
                unit="µg/m³",
                status="success",
                registry_type="development_pilot",
                registry_dir=str(registry),
                datetime_from=f"{day}T00:00:00Z",
                datetime_to=f"{next_day}T00:00:00Z",
                measurement_count=count,
                api_reported_total=count,
                pages_retrieved=1,
                pages_validated=1,
                raw_file_paths=[str(path.relative_to(root))],
                request_budget_protected=True,
                request_budget_reconciled=True,
                api_requests_made=1,
            )
        )
        snapshot.append({"path": str(path), "sha256": sha(path)})
    count = sum(row["measurement_count"] for row in rows)
    extraction = dict(
        run_id=EXTRACTION_ID,
        total_sensors=10,
        processed_sensors=10,
        successful_sensors=10,
        no_data_sensors=0,
        failed_sensors=0,
        interrupted_sensors=0,
        unprocessed_sensors=0,
        partial_measurements=0,
        total_pages_retrieved=10,
        total_measurements=count,
        total_api_requests=10,
        extractions=rows,
    )
    write(ext, extraction)
    summary = dict(
        bronze_records=count,
        silver_records=count,
        accepted_silver_records=count,
        excluded_silver_records=0,
        gold_daily_summaries=10,
        gold_date_utc=day,
        gold_file_sha256=sha(gold),
        lineage_validation="passed",
        count_reconciliation="passed",
        production_safety_validation="passed",
    )
    write(
        proc,
        dict(
            run_id=PROCESSING_ID,
            status="success",
            execution_mode="offline_replay",
            production_approved=False,
            error=None,
            api_requests_made=0,
            source_extraction_run_id=EXTRACTION_ID,
            source_extraction_manifest=str(ext.relative_to(root)),
            input_snapshot=dict(
                extraction_manifest_sha256=sha(ext), bronze_files=snapshot
            ),
            stages=stages("input_snapshot", "silver", "gold", "reconciliation"),
            silver_file=str(silver),
            silver_sha256=sha(silver),
            gold_file=str(gold),
            summary=summary,
        ),
    )
    write(
        live,
        dict(
            run_id=LIVE_ID,
            status="success",
            execution_mode="live_development",
            production_approved=False,
            error=None,
            request_budget_protected=True,
            request_budget_reconciled=True,
            parameter="pm25",
            unit="µg/m³",
            planned_sensors=10,
            date_utc=day,
            extraction_run_id=EXTRACTION_ID,
            extraction_manifest=str(ext),
            extraction_manifest_sha256=sha(ext),
            processing_run_manifest=str(proc),
            registry_dir=str(registry),
            api_requests_made=10,
            request_budget_usage=dict(
                measurement_requests_consumed=10, total_requests_consumed=10
            ),
            stages=stages("preflight", "extraction", "processing"),
            silver_file=str(silver),
            gold_file=str(gold),
            summary=summary,
        ),
    )
    return root, live, ext, proc, raw_paths, silver, gold


def prepare(batch):
    return d.prepare_daily_batch(batch[1], project_root=batch[0])


def refresh_extraction_hash(batch):
    _, live, ext, proc, *_ = batch
    mutate(live, lambda x: x.update(extraction_manifest_sha256=sha(ext)))
    mutate(
        proc, lambda x: x["input_snapshot"].update(extraction_manifest_sha256=sha(ext))
    )


def _test_valid_plan_deterministic_and_read_only(batch):
    root, _, _, _, raw, *_ = batch
    before = {p: sha(p) for p in root.rglob("*") if p.is_file()}
    plan, objects = prepare(batch)
    assert d.plan_sha256(plan) == d.plan_sha256(prepare(batch)[0])
    assert len(objects) == len(plan["objects"]) == 10
    assert plan["total_measurements"] == 75
    assert plan["max_cloud_requests"] == 20
    assert plan["max_download_read_bytes"] == plan["total_compressed_bytes"] + 10
    assert plan["execution_authorized"] is False
    assert plan["production_enabled"] is False
    assert (
        plan["allow_overwrite"]
        is plan["allow_delete"]
        is plan["allow_automatic_retry"]
        is False
    )
    assert {gzip.decompress(o.body) for o in objects} == {p.read_bytes() for p in raw}
    assert all(
        o.sha256_hex == p["compressed_sha256"] for o, p in zip(objects, plan["objects"])
    )
    assert before == {p: sha(p) for p in root.rglob("*") if p.is_file()}


def _test_live_failure(batch, field, value):
    mutate(batch[1], lambda x: x.update({field: value}))
    with _raises(d.DailyIngestionError):
        prepare(batch)


def _test_extraction_counts(batch, field, value):
    mutate(batch[2], lambda x: x.update({field: value}))
    refresh_extraction_hash(batch)
    with _raises(d.DailyIngestionError):
        prepare(batch)


def _test_row_validation(batch, field, value):
    mutate(batch[2], lambda x: x["extractions"][0].update({field: value}))
    refresh_extraction_hash(batch)
    with _raises(d.DailyIngestionError):
        prepare(batch)


def _test_duplicate_city(batch):
    mutate(
        batch[2],
        lambda x: x["extractions"][1].update(city_id=x["extractions"][0]["city_id"]),
    )
    refresh_extraction_hash(batch)
    with _raises(d.DailyIngestionError):
        prepare(batch)


def _test_changed_raw(batch):
    batch[4][0].write_text("{}")
    with _raises(d.DailyIngestionError, match="checksum"):
        prepare(batch)


def _test_changed_extraction(batch):
    mutate(batch[2], lambda x: x.update(extra="changed"))
    with _raises(d.DailyIngestionError, match="lineage"):
        prepare(batch)


def _test_changed_processed_artifact(batch):
    batch[5].write_text("{}")
    with _raises(d.DailyIngestionError, match="checksum"):
        prepare(batch)


def _test_duplicate_snapshot(batch):
    mutate(
        batch[3],
        lambda x: x["input_snapshot"]["bronze_files"].__setitem__(
            1, x["input_snapshot"]["bronze_files"][0]
        ),
    )
    with _raises(d.DailyIngestionError, match="Duplicate snapshot"):
        prepare(batch)


def _test_symlink_raw(batch):
    path = batch[4][0]
    other = path.with_name("other.json")
    path.rename(other)
    path.symlink_to(other)
    with _raises(d.DailyIngestionError):
        prepare(batch)


def _test_raw_size_cap(batch):
    batch[4][0].write_bytes(b"x" * (d.MAX_RAW_PER_OBJECT + 1))
    with _raises(d.DailyIngestionError, match="bounded"):
        prepare(batch)


def _test_no_live_cli_option():
    with _raises(SystemExit):
        d.main(["--live-manifest", "bogus", "--dry-run", "--execute"])


def _test_reject_duplicate_json_keys():
    with _raises(d.DailyIngestionError, match="Duplicate JSON"):
        d.parse_json(b'{"a":1,"a":2}', "test")


def _test_reject_nonfinite():
    with _raises(d.DailyIngestionError, match="Non-finite"):
        d.parse_json(b'{"a":NaN}', "test")


class DailyIngestionTests(unittest.TestCase):
    def test_valid_plan_deterministic_and_read_only(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_valid_plan_deterministic_and_read_only(build_batch(Path(tmp)))

    def test_live_failure_0(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(build_batch(Path(tmp)), "status", "failed")

    def test_live_failure_1(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(build_batch(Path(tmp)), "production_approved", True)

    def test_live_failure_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(
                build_batch(Path(tmp)), "request_budget_protected", False
            )

    def test_live_failure_3(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(
                build_batch(Path(tmp)), "request_budget_reconciled", False
            )

    def test_live_failure_4(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(build_batch(Path(tmp)), "planned_sensors", True)

    def test_live_failure_5(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(build_batch(Path(tmp)), "parameter", "pm10")

    def test_live_failure_6(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(build_batch(Path(tmp)), "date_utc", "2099-01-01")

    def test_live_failure_7(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_live_failure(build_batch(Path(tmp)), "api_requests_made", 11)

    def test_extraction_counts_0(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_extraction_counts(build_batch(Path(tmp)), "successful_sensors", 9)

    def test_extraction_counts_1(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_extraction_counts(build_batch(Path(tmp)), "total_pages_retrieved", 11)

    def test_extraction_counts_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_extraction_counts(build_batch(Path(tmp)), "partial_measurements", 1)

    def test_extraction_counts_3(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_extraction_counts(build_batch(Path(tmp)), "total_measurements", 1001)

    def test_row_validation_0(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "status", "no_data")

    def test_row_validation_1(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "pages_retrieved", 2)

    def test_row_validation_2(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "pages_validated", 2)

    def test_row_validation_3(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "measurement_count", 101)

    def test_row_validation_4(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "api_reported_total", 0)

    def test_row_validation_5(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "sensor_id", True)

    def test_row_validation_6(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "city_id", "unknown")

    def test_row_validation_7(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(build_batch(Path(tmp)), "unit", "ppm")

    def test_row_validation_8(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_row_validation(
                build_batch(Path(tmp)), "request_budget_reconciled", False
            )

    def test_duplicate_city(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_duplicate_city(build_batch(Path(tmp)))

    def test_changed_raw(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_changed_raw(build_batch(Path(tmp)))

    def test_changed_extraction(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_changed_extraction(build_batch(Path(tmp)))

    def test_changed_processed_artifact(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_changed_processed_artifact(build_batch(Path(tmp)))

    def test_duplicate_snapshot(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_duplicate_snapshot(build_batch(Path(tmp)))

    def test_symlink_raw(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_symlink_raw(build_batch(Path(tmp)))

    def test_raw_size_cap(self):
        with tempfile.TemporaryDirectory() as tmp:
            _test_raw_size_cap(build_batch(Path(tmp)))

    def test_no_live_cli_option(self):
        _test_no_live_cli_option()

    def test_reject_duplicate_json_keys(self):
        _test_reject_duplicate_json_keys()

    def test_reject_nonfinite(self):
        _test_reject_nonfinite()


if __name__ == "__main__":
    unittest.main()
