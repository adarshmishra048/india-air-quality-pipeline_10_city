"""Offline tests; all ledger files are confined to pytest temporary paths."""

import copy
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

import pytest
from supabase_integration import batch_ingestion_ledger as m


@pytest.fixture(autouse=True)
def no_network():
    with patch(
        "socket.socket.connect", side_effect=AssertionError("Network prohibited")
    ):
        yield


@pytest.fixture
def plan():
    return m.build_batch_plan(
        compressed_sha256_by_city={r[0]: "a" * 64 for r in m.INVENTORY},
        extraction_manifest_sha256="b" * 64,
        processing_manifest_sha256="c" * 64,
    )


@pytest.fixture
def ledger(tmp_path, plan):
    path = tmp_path / "batch.sqlite3"
    m.initialize_batch_ledger(plan, path=path, authorized=True)
    return m.BatchIngestionLedger(path)


def claim(ledger, plan):
    return ledger.claim(expected_plan_sha256=m.batch_plan_sha256(plan), authorized=True)


def put(ledger, obj):
    return ledger.reserve_upload(
        obj["key"],
        compressed_sha256=obj["compressed_sha256"],
        compressed_size_bytes=obj["compressed_size_bytes"],
    )


def verify(ledger, obj):
    return ledger.confirm_download(
        obj["key"],
        **{
            k: obj[k]
            for k in (
                "compressed_sha256",
                "compressed_size_bytes",
                "original_sha256",
                "original_size_bytes",
            )
        }
    )


def test_initial(ledger):
    s = ledger.snapshot()
    assert (
        s["status"] == "AVAILABLE"
        and s["event_count"] == 0
        and s["remaining_cloud_requests"] == 20
    )


@pytest.mark.parametrize(
    "field,value",
    [
        ("bucket", "wrong"),
        ("max_cloud_requests", 21),
        ("allow_overwrite", True),
        ("allow_delete", True),
        ("production_enabled", True),
        ("total_measurements", 697),
        ("allow_automatic_retry", True),
    ],
)
def test_plan_scope(plan, field, value):
    plan[field] = value
    with pytest.raises(m.BatchLedgerError):
        m.validate_batch_plan(plan)


@pytest.mark.parametrize(
    "field,value",
    [
        ("sensor_id", 1),
        ("key", "wrong"),
        ("original_sha256", "d" * 64),
        ("compressed_size_bytes", 1),
        ("measurement_count", 0),
        ("compressed_sha256", "bad"),
    ],
)
def test_object_scope(plan, field, value):
    plan["objects"][0][field] = value
    with pytest.raises(m.BatchLedgerError):
        m.validate_batch_plan(plan)


def test_init_unauthorized(tmp_path, plan):
    p = tmp_path / "db"
    with pytest.raises(m.BatchLedgerError):
        m.initialize_batch_ledger(plan, path=p)
    assert not p.exists()


def test_missing(tmp_path):
    p = tmp_path / "db"
    with pytest.raises(m.BatchLedgerError):
        m.BatchIngestionLedger(p).snapshot()
    assert not p.exists()


def test_no_reinitialize(ledger, plan):
    with pytest.raises(m.BatchLedgerError):
        m.initialize_batch_ledger(plan, path=ledger.path, authorized=True)
    assert ledger.snapshot()["event_count"] == 0


def test_claim_unauthorized(ledger, plan):
    with pytest.raises(m.BatchLedgerError):
        ledger.claim(expected_plan_sha256=m.batch_plan_sha256(plan))
    assert ledger.snapshot()["status"] == "AVAILABLE"


def test_wrong_hash(ledger):
    with pytest.raises(m.BatchLedgerError):
        ledger.claim(expected_plan_sha256="f" * 64, authorized=True)
    assert ledger.snapshot()["event_count"] == 0


def test_concurrent_claim(ledger, plan):
    def attempt(_):
        try:
            claim(m.BatchIngestionLedger(ledger.path), plan)
            return True
        except m.BatchLedgerError:
            return False

    with ThreadPoolExecutor(max_workers=8) as pool:
        assert sum(pool.map(attempt, range(8))) == 1
    assert ledger.snapshot()["event_count"] == 1


def test_no_takeover(ledger, plan):
    claim(ledger, plan)
    other = m.BatchIngestionLedger(ledger.path)
    with pytest.raises(m.BatchLedgerError):
        claim(other, plan)
    with pytest.raises(m.BatchLedgerError):
        put(other, plan["objects"][0])


def test_unclaimed(ledger, plan):
    with pytest.raises(m.BatchLedgerError):
        put(ledger, plan["objects"][0])


@pytest.mark.parametrize("action", ["confirm_upload", "reserve_download", "complete"])
def test_order(ledger, plan, action):
    claim(ledger, plan)
    with pytest.raises(m.BatchLedgerError):
        if action == "complete":
            ledger.complete()
        else:
            getattr(ledger, action)(plan["objects"][0]["key"])
    assert ledger.snapshot()["event_count"] == 1


def test_wrong_payload(ledger, plan):
    claim(ledger, plan)
    obj = copy.deepcopy(plan["objects"][0])
    obj["compressed_sha256"] = "f" * 64
    with pytest.raises(m.BatchLedgerError):
        put(ledger, obj)
    assert ledger.snapshot()["cloud_requests_reserved"] == 0


def test_duplicate_put(ledger, plan):
    claim(ledger, plan)
    obj = plan["objects"][0]
    put(ledger, obj)
    with pytest.raises(m.BatchLedgerError):
        put(ledger, obj)
    assert ledger.snapshot()["cloud_requests_reserved"] == 1


def test_duplicate_get(ledger, plan):
    claim(ledger, plan)
    obj = plan["objects"][0]
    put(ledger, obj)
    ledger.confirm_upload(obj["key"])
    ledger.reserve_download(obj["key"])
    with pytest.raises(m.BatchLedgerError):
        ledger.reserve_download(obj["key"])
    assert ledger.snapshot()["cloud_requests_reserved"] == 2


def test_wrong_download(ledger, plan):
    claim(ledger, plan)
    obj = copy.deepcopy(plan["objects"][0])
    put(ledger, obj)
    ledger.confirm_upload(obj["key"])
    ledger.reserve_download(obj["key"])
    obj["original_sha256"] = "f" * 64
    with pytest.raises(m.BatchLedgerError):
        verify(ledger, obj)
    assert ledger.snapshot()["verified_objects"] == 0


def test_full_batch(ledger, plan):
    claim(ledger, plan)
    for obj in plan["objects"]:
        put(ledger, obj)
        ledger.confirm_upload(obj["key"])
        ledger.reserve_download(obj["key"])
        verify(ledger, obj)
    s = ledger.complete()
    assert (
        s["status"] == "COMPLETED"
        and s["verified_objects"] == 10
        and s["event_count"] == 42
    )
    assert s["cloud_requests_reserved"] == 20 and s["remaining_cloud_requests"] == 0
    assert (
        s["upload_bytes_reserved"] == 15656
        and s["download_read_bytes_reserved"] == 15666
    )
    assert m.BatchIngestionLedger(ledger.path).snapshot() == s
    with pytest.raises(m.BatchLedgerError):
        claim(m.BatchIngestionLedger(ledger.path), plan)


def test_failure_no_refund(ledger, plan):
    claim(ledger, plan)
    put(ledger, plan["objects"][0])
    s = ledger.fail()
    assert s["status"] == "FAILED" and s["cloud_requests_reserved"] == 1
    with pytest.raises(m.BatchLedgerError):
        claim(m.BatchIngestionLedger(ledger.path), plan)
    with pytest.raises(m.BatchLedgerError):
        ledger.confirm_upload(plan["objects"][0]["key"])


@pytest.mark.parametrize(
    "sql",
    [
        'UPDATE batch_plan SET plan_sha256="bad"',
        "DELETE FROM batch_plan",
        "UPDATE events SET reserved_bytes=1",
        "DELETE FROM events",
    ],
)
def test_immutable(ledger, plan, sql):
    claim(ledger, plan)
    with sqlite3.connect(ledger.path) as db:
        with pytest.raises(sqlite3.IntegrityError):
            db.execute(sql)


def test_missing_trigger(ledger):
    with sqlite3.connect(ledger.path) as db:
        db.execute("DROP TRIGGER no_event_delete")
    with pytest.raises(m.BatchLedgerError):
        ledger.snapshot()


def test_corruption(ledger):
    ledger.path.write_bytes(b"not sqlite")
    with pytest.raises(m.BatchLedgerError):
        ledger.snapshot()


def test_deleted(ledger):
    ledger.path.unlink()
    with pytest.raises(m.BatchLedgerError):
        ledger.snapshot()
    assert not ledger.path.exists()
