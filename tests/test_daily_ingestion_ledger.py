import json
from datetime import datetime, timezone, timedelta
import pytest
from supabase_integration import daily_ingestion_ledger as l
from supabase_integration import daily_ingestion as p


def candidate(day=None):
    day = day or (datetime.now(timezone.utc).date() - timedelta(days=2)).isoformat()
    if day in p.HISTORICAL_PILOT_DATES:
        day = "2026-12-14"
    run = "20261229T082929964027Z_20e6cc47139e"
    h = "a" * 64
    objects = [
        dict(
            city_id=c,
            sensor_id=i,
            location_id=i,
            page_number=1,
            key=f"raw/openaq/measurements/parameter=pm25/date={day}/city={c}/sensor_id={i}/run_id={run}/page_0001.json.gz",
            measurement_count=1,
            original_size_bytes=100,
            compressed_size_bytes=50,
            original_sha256=h,
            compressed_sha256=h,
        )
        for i, c in enumerate(sorted(p.CITIES), 1)
    ]
    return dict(
        schema_version=1,
        plan_type="daily_ingestion_candidate",
        provider="supabase",
        endpoint=p.ENDPOINT,
        region=p.REGION,
        bucket=p.BUCKET,
        extraction_run_id=run,
        live_run_id=run,
        measurement_date_utc=day,
        parameter=p.PARAMETER,
        unit=p.UNIT,
        date_scope=f"pm25:{day}",
        historical_pilot_date=False,
        live_manifest_sha256=h,
        extraction_manifest_sha256=h,
        processing_manifest_sha256=h,
        registry_file_sha256={
            f: h
            for f in ("cities.json", "locations.json", "sensors.json", "manifest.json")
        },
        total_measurements=10,
        total_original_bytes=1000,
        total_compressed_bytes=500,
        max_upload_attempts=10,
        max_download_attempts=10,
        max_cloud_requests=20,
        max_upload_bytes=500,
        max_download_read_bytes=510,
        hard_ceilings=dict(
            objects=10,
            measurements_per_object=100,
            raw_bytes_per_object=100000,
            compressed_bytes_per_object=10000,
            raw_bytes_total=1000000,
            compressed_bytes_total=100000,
            upload_attempts=10,
            download_attempts=10,
            cloud_requests=20,
            download_read_bytes=100010,
        ),
        allow_overwrite=False,
        allow_delete=False,
        allow_automatic_retry=False,
        execution_authorized=False,
        production_enabled=False,
        objects=objects,
    )


@pytest.fixture
def ledger(tmp_path):
    path = tmp_path / "usage.sqlite3"
    l.initialize_daily_ledger(path, authorized=True)
    return l.DailyIngestionLedger(path)


def claim(ledger, plan):
    h = ledger.register(plan, authorized=True)
    ledger.claim(plan["date_scope"], expected_plan_sha256=h, authorized=True)


def put(ledger, o):
    ledger.reserve_upload(
        o["key"],
        compressed_sha256=o["compressed_sha256"],
        compressed_size_bytes=o["compressed_size_bytes"],
    )


def verify(ledger, o):
    put(ledger, o)
    ledger.confirm_upload(o["key"])
    ledger.reserve_download(o["key"])
    ledger.confirm_download(
        o["key"],
        **{
            f: o[f]
            for f in (
                "compressed_sha256",
                "compressed_size_bytes",
                "original_sha256",
                "original_size_bytes",
            )
        },
    )


def test_complete(ledger):
    plan = candidate()
    claim(ledger, plan)
    for o in plan["objects"]:
        verify(ledger, o)
    ledger.complete()
    s = l.DailyIngestionLedger(ledger.path).snapshot()
    assert s["batches"][plan["date_scope"]]["status"] == "COMPLETED"
    assert s["usage"][datetime.now(timezone.utc).date().isoformat()] == [
        10,
        10,
        20,
        500,
        510,
    ]


def test_duplicate(ledger):
    plan = candidate()
    claim(ledger, plan)
    with pytest.raises(l.DailyLedgerError):
        ledger.register(plan, authorized=True)


def test_interrupted(ledger):
    plan = candidate()
    claim(ledger, plan)
    put(ledger, plan["objects"][0])
    other = l.DailyIngestionLedger(ledger.path)
    with pytest.raises(l.DailyLedgerError):
        other.confirm_upload(plan["objects"][0]["key"])
    with pytest.raises(l.DailyLedgerError):
        other.register(
            candidate(
                (datetime.now(timezone.utc).date() - timedelta(days=4)).isoformat()
            ),
            authorized=True,
        )
    assert other.snapshot()["batches"][plan["date_scope"]]["status"] == "IN_PROGRESS"


def test_no_refund(ledger):
    plan = candidate()
    claim(ledger, plan)
    put(ledger, plan["objects"][0])
    ledger.fail()
    assert (
        ledger.snapshot()["usage"][datetime.now(timezone.utc).date().isoformat()][0]
        == 1
    )


def test_bad_order(ledger):
    plan = candidate()
    claim(ledger, plan)
    with pytest.raises(l.DailyLedgerError):
        ledger.reserve_download(plan["objects"][0]["key"])
    with pytest.raises(l.DailyLedgerError):
        ledger.complete()
    assert not ledger.snapshot()["usage"]


@pytest.mark.parametrize(
    "field,value",
    [
        ("allow_overwrite", True),
        ("max_cloud_requests", 21),
        ("total_measurements", 11),
        ("historical_pilot_date", True),
        ("execution_authorized", True),
    ],
)
def test_tamper(ledger, field, value):
    plan = candidate()
    plan[field] = value
    with pytest.raises(l.DailyLedgerError):
        ledger.register(plan, authorized=True)


@pytest.mark.parametrize("day", ["2026-12-15", "2026-12-28"])
def test_historical(day):
    plan = candidate()
    plan["measurement_date_utc"] = day
    with pytest.raises(l.DailyLedgerError):
        l.validate_plan(plan)


def test_init(tmp_path):
    path = tmp_path / "db"
    with pytest.raises(l.DailyLedgerError):
        l.initialize_daily_ledger(path)
    l.initialize_daily_ledger(path, authorized=True)
    with pytest.raises(l.DailyLedgerError):
        l.initialize_daily_ledger(path, authorized=True)


def test_daily_budget(ledger):
    plan = candidate(
        (datetime.now(timezone.utc).date() - timedelta(days=5)).isoformat()
    )
    claim(ledger, plan)
    for o in plan["objects"]:
        verify(ledger, o)
    ledger.complete()
    other = l.DailyIngestionLedger(ledger.path)
    second = candidate(
        (datetime.now(timezone.utc).date() - timedelta(days=4)).isoformat()
    )
    claim(other, second)
    with pytest.raises(l.DailyLedgerError):
        put(other, second["objects"][0])
    assert (
        other.snapshot()["usage"][datetime.now(timezone.utc).date().isoformat()][2]
        == 20
    )
