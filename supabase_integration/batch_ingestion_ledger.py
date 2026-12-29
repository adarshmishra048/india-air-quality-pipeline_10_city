"""Local, one-use request ledger for the December 28 ten-city development batch.

This module has no network or credential access. It records reservations and
caller-reported confirmations, not HTTP evidence. A future transport integration
must enforce the exact plan, conditional PUT, bounded GET, and no retries.
An incomplete execution is intentionally not resumable.
"""

from contextlib import contextmanager
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from uuid import uuid4

EXTRACTION_RUN_ID = "20261229T082929964027Z_20e6cc47139e"
MEASUREMENT_DATE = "2026-12-28"
PROVIDER = "supabase"
ENDPOINT = "https://rardtflenoaiknactbkr.storage.supabase.co/storage/v1/s3"
REGION = "ap-northeast-1"
BUCKET = "air-quality-raw"
SCHEMA_VERSION = 1
LEDGER_PATH = (
    Path(__file__).resolve().parents[1]
    / "data/metadata/supabase_batch_ingestion_ledger"
    / f"{EXTRACTION_RUN_ID}.sqlite3"
)

# city, sensor, location, measurements, raw bytes, gzip bytes, raw SHA-256
INVENTORY = (
    (
        "delhi",
        23534,
        8118,
        24,
        16394,
        809,
        "5920e5a0d0bf864b1e917dd6828c060c7ce713c73ff11e09ace4f4f6e8c04e09",
    ),
    (
        "mumbai",
        23320,
        8039,
        24,
        16397,
        812,
        "f68f9f8dde90230611083360322e173e0fd5a9096bb661f8c2b0e17ab55b1e7b",
    ),
    (
        "kolkata",
        12235680,
        10633,
        70,
        47657,
        1610,
        "d563d7ce4177e41bc19bc8bd8a346291914e8c0eb118f182a4ddc5ec0e53ccf8",
    ),
    (
        "chennai",
        12235531,
        5655,
        90,
        61274,
        1826,
        "9c0b12ea1388632640cc959697918160532ec934e448a3789986adf45a3d32e3",
    ),
    (
        "bengaluru",
        12235285,
        6975,
        59,
        40149,
        1337,
        "597cb489d7577979c739ec86fca1ff4f530e6b2f1aba6a0f610522de41a665df",
    ),
    (
        "hyderabad",
        12235583,
        407,
        86,
        58482,
        1758,
        "819def89cbc816f5abb595e05f7e20f5993dbe52cd6618fd71506db74dd458ae",
    ),
    (
        "lucknow",
        12235574,
        2456,
        78,
        53120,
        1748,
        "a6c2d5984e87ece59063e118c848d086ed4b1d7fbfdce45e6969af8d83e6ac1a",
    ),
    (
        "jaipur",
        12234876,
        5612,
        87,
        59173,
        1848,
        "f1ef97296e777278d25fb56b44a5d7c06c76fdd9b1c472b70766a03029e5e94f",
    ),
    (
        "pune",
        12236463,
        11613,
        89,
        60630,
        1936,
        "d052c619f3701cfe164e7992729ddb00af7cf251baa2c932e0923c5ef9c8fa91",
    ),
    (
        "ahmedabad",
        12235740,
        6942,
        89,
        60608,
        1972,
        "4cc80270175e3eca4b1ed5d8b52bf8721b1e65ddf766e10d6b9511cda52d3c77",
    ),
)

MAX_UPLOAD_ATTEMPTS = 10
MAX_DOWNLOAD_ATTEMPTS = 10
MAX_CLOUD_REQUESTS = 20
MAX_UPLOAD_BYTES = 15656
# Local response-body read allowance including one overflow-detection byte/object.
# This is NOT an upper bound on network traffic or provider billing.
MAX_DOWNLOAD_READ_BYTES = 15666
TOTAL_ORIGINAL_BYTES = 473884
TOTAL_MEASUREMENTS = 696


class BatchLedgerError(RuntimeError):
    """Validation, reservation or persistence failure."""


def _require(condition, message):
    if not condition:
        raise BatchLedgerError(message)


def _digest(value):
    _require(
        type(value) is str and re.fullmatch(r"[0-9a-f]{64}", value) is not None,
        "Invalid SHA-256 digest.",
    )
    return value


def _canonical(value):
    return json.dumps(
        value,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    )


def _sha(value):
    return hashlib.sha256(_canonical(value).encode("utf-8")).hexdigest()


def _key(city, sensor):
    # Must also match s3_keys.build_measurement_key during preparation.
    return (
        f"raw/openaq/measurements/parameter=pm25/date={MEASUREMENT_DATE}/"
        f"city={city}/sensor_id={sensor}/run_id={EXTRACTION_RUN_ID}/page_0001.json.gz"
    )


def build_batch_plan(
    *, compressed_sha256_by_city, extraction_manifest_sha256, processing_manifest_sha256
):
    """Bind the fixed inventory to checksums computed from actual local bytes.

    The caller must independently reconcile the source manifests and verify every
    compressed payload before providing these digests. Nothing is read or written here.
    """
    _require(
        type(compressed_sha256_by_city) is dict
        and set(compressed_sha256_by_city) == {r[0] for r in INVENTORY},
        "Exactly ten compressed hashes, one per planned city, are required.",
    )
    objects = []
    for city, sensor, loc, count, raw_size, gzip_size, raw_hash in INVENTORY:
        objects.append(
            {
                "city_id": city,
                "sensor_id": sensor,
                "location_id": loc,
                "page_number": 1,
                "key": _key(city, sensor),
                "measurement_count": count,
                "original_size_bytes": raw_size,
                "compressed_size_bytes": gzip_size,
                "original_sha256": _digest(raw_hash),
                "compressed_sha256": _digest(compressed_sha256_by_city[city]),
            }
        )
    return {
        "schema_version": SCHEMA_VERSION,
        "provider": PROVIDER,
        "endpoint": ENDPOINT,
        "region": REGION,
        "bucket": BUCKET,
        "extraction_run_id": EXTRACTION_RUN_ID,
        "measurement_date_utc": MEASUREMENT_DATE,
        "parameter": "pm25",
        "unit": "µg/m³",
        "extraction_manifest_sha256": _digest(extraction_manifest_sha256),
        "processing_manifest_sha256": _digest(processing_manifest_sha256),
        "max_upload_attempts": MAX_UPLOAD_ATTEMPTS,
        "max_download_attempts": MAX_DOWNLOAD_ATTEMPTS,
        "max_cloud_requests": MAX_CLOUD_REQUESTS,
        "max_upload_bytes": MAX_UPLOAD_BYTES,
        "max_download_read_bytes": MAX_DOWNLOAD_READ_BYTES,
        "total_original_bytes": TOTAL_ORIGINAL_BYTES,
        "total_measurements": TOTAL_MEASUREMENTS,
        "allow_overwrite": False,
        "allow_delete": False,
        "allow_automatic_retry": False,
        "production_enabled": False,
        "objects": objects,
    }


def validate_batch_plan(plan):
    """Reject any changed scope, field, type, key, size or raw checksum."""
    try:
        expected = build_batch_plan(
            compressed_sha256_by_city={
                o["city_id"]: o["compressed_sha256"] for o in plan["objects"]
            },
            extraction_manifest_sha256=plan["extraction_manifest_sha256"],
            processing_manifest_sha256=plan["processing_manifest_sha256"],
        )
        _require(
            type(plan) is dict and _canonical(plan) == _canonical(expected),
            "Batch plan differs from the fixed inventory.",
        )
        _require(
            sum(o["original_size_bytes"] for o in expected["objects"])
            == TOTAL_ORIGINAL_BYTES,
            "Original size mismatch.",
        )
        _require(
            sum(o["compressed_size_bytes"] for o in expected["objects"])
            == MAX_UPLOAD_BYTES,
            "Compressed size mismatch.",
        )
        _require(
            sum(o["measurement_count"] for o in expected["objects"])
            == TOTAL_MEASUREMENTS,
            "Measurement count mismatch.",
        )
    except (KeyError, TypeError, ValueError, AttributeError) as exc:
        raise BatchLedgerError("Invalid batch plan.") from exc
    return expected


def batch_plan_sha256(plan):
    return _sha(validate_batch_plan(plan))


_SCHEMA = {
    "batch_plan": """CREATE TABLE batch_plan (
        id INTEGER PRIMARY KEY CHECK (id = 1),
        plan_json TEXT NOT NULL,
        plan_sha256 TEXT NOT NULL
    )""",
    "events": """CREATE TABLE events (
        seq INTEGER PRIMARY KEY,
        event_type TEXT NOT NULL,
        object_key TEXT NOT NULL,
        owner TEXT NOT NULL,
        reserved_bytes INTEGER NOT NULL CHECK (reserved_bytes >= 0),
        created_at_utc TEXT NOT NULL,
        UNIQUE(event_type, object_key)
    )""",
    "no_plan_update": """CREATE TRIGGER no_plan_update BEFORE UPDATE ON batch_plan
        BEGIN SELECT RAISE(ABORT, 'immutable plan'); END""",
    "no_plan_delete": """CREATE TRIGGER no_plan_delete BEFORE DELETE ON batch_plan
        BEGIN SELECT RAISE(ABORT, 'immutable plan'); END""",
    "no_event_update": """CREATE TRIGGER no_event_update BEFORE UPDATE ON events
        BEGIN SELECT RAISE(ABORT, 'append-only events'); END""",
    "no_event_delete": """CREATE TRIGGER no_event_delete BEFORE DELETE ON events
        BEGIN SELECT RAISE(ABORT, 'append-only events'); END""",
}


def _connect(path, *, writable):
    _require(
        path.is_file() and not path.is_symlink(),
        "Ledger missing or invalid; automatic creation is prohibited.",
    )
    try:
        db = sqlite3.connect(
            path.absolute().as_uri() + ("?mode=rw" if writable else "?mode=ro"),
            uri=True,
            timeout=10,
            isolation_level=None,
        )
        if writable:
            db.execute("PRAGMA synchronous=FULL")
        else:
            db.execute("PRAGMA query_only=ON")
        return db
    except sqlite3.Error as exc:
        raise BatchLedgerError("Cannot open batch ledger.") from exc


@contextmanager
def _transaction(path, *, writable):
    db = _connect(path, writable=writable)
    try:
        db.execute("BEGIN IMMEDIATE" if writable else "BEGIN")
        yield db
        db.commit()
    except sqlite3.Error as exc:
        db.rollback()
        raise BatchLedgerError("Batch ledger transaction failed.") from exc
    except BaseException:
        db.rollback()
        raise
    finally:
        db.close()


def _read(db):
    _require(
        db.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "Ledger integrity check failed.",
    )
    _require(
        db.execute("PRAGMA user_version").fetchone()[0] == SCHEMA_VERSION,
        "Unsupported ledger version.",
    )
    stored_schema = dict(
        db.execute("SELECT name, sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'")
    )
    _require(stored_schema == _SCHEMA, "Ledger schema or protection changed.")
    rows = db.execute("SELECT id, plan_json, plan_sha256 FROM batch_plan").fetchall()
    _require(len(rows) == 1 and rows[0][0] == 1, "Invalid ledger plan record.")
    _, payload, checksum = rows[0]
    try:
        plan = validate_batch_plan(json.loads(payload))
    except (ValueError, TypeError) as exc:
        raise BatchLedgerError("Unreadable ledger plan.") from exc
    _require(
        payload == _canonical(plan) and checksum == _sha(plan),
        "Persisted plan checksum mismatch.",
    )

    objects = {o["key"]: o for o in plan["objects"]}
    states = dict.fromkeys(objects, "AVAILABLE")
    owners = None
    status = "AVAILABLE"
    puts = gets = upload_bytes = download_bytes = 0
    last_time = None
    events = db.execute(
        "SELECT seq,event_type,object_key,owner,reserved_bytes,created_at_utc "
        "FROM events ORDER BY seq"
    ).fetchall()
    transitions = {
        "PUT_RESERVED": ("AVAILABLE", "PUT_RESERVED"),
        "PUT_CONFIRMED": ("PUT_RESERVED", "PUT_CONFIRMED"),
        "GET_RESERVED": ("PUT_CONFIRMED", "GET_RESERVED"),
        "VERIFIED": ("GET_RESERVED", "VERIFIED"),
    }
    for index, (seq, event, key, owner, size, stamp) in enumerate(events, 1):
        _require(
            seq == index and type(size) is int and size >= 0, "Invalid event sequence."
        )
        try:
            instant = datetime.fromisoformat(stamp)
            _require(
                instant.tzinfo is not None and instant.utcoffset().total_seconds() == 0,
                "Event timestamp must be UTC.",
            )
            _require(
                last_time is None or instant >= last_time, "Event timestamps regressed."
            )
            last_time = instant
        except (TypeError, ValueError, AttributeError) as exc:
            raise BatchLedgerError("Invalid event timestamp.") from exc

        if event == "CLAIMED":
            _require(
                status == "AVAILABLE"
                and not key
                and size == 0
                and re.fullmatch(r"[0-9a-f]{32}", owner) is not None,
                "Invalid execution claim.",
            )
            owners, status = owner, "IN_PROGRESS"
            continue
        _require(
            status == "IN_PROGRESS" and owner == owners,
            "Event has invalid execution ownership or state.",
        )
        if event in {"COMPLETED", "FAILED"}:
            _require(not key and size == 0, "Invalid terminal event.")
            if event == "COMPLETED":
                _require(
                    all(s == "VERIFIED" for s in states.values()),
                    "Incomplete batch cannot be completed.",
                )
            status = event
            continue
        _require(event in transitions and key in objects, "Unapproved object event.")
        before, after = transitions[event]
        _require(states[key] == before, "Invalid or repeated object transition.")
        expected_size = 0
        if event == "PUT_RESERVED":
            expected_size = objects[key]["compressed_size_bytes"]
            puts += 1
            upload_bytes += size
        elif event == "GET_RESERVED":
            expected_size = objects[key]["compressed_size_bytes"] + 1
            gets += 1
            download_bytes += size
        _require(size == expected_size, "Incorrect reservation byte count.")
        states[key] = after

    _require(
        puts <= MAX_UPLOAD_ATTEMPTS
        and gets <= MAX_DOWNLOAD_ATTEMPTS
        and puts + gets <= MAX_CLOUD_REQUESTS
        and upload_bytes <= MAX_UPLOAD_BYTES
        and download_bytes <= MAX_DOWNLOAD_READ_BYTES,
        "Ledger budget exceeded.",
    )
    return plan, {
        "plan_sha256": checksum,
        "status": status,
        "execution_id": owners,
        "upload_attempts_reserved": puts,
        "download_attempts_reserved": gets,
        "cloud_requests_reserved": puts + gets,
        "upload_bytes_reserved": upload_bytes,
        "download_read_bytes_reserved": download_bytes,
        "remaining_upload_attempts": MAX_UPLOAD_ATTEMPTS - puts,
        "remaining_download_attempts": MAX_DOWNLOAD_ATTEMPTS - gets,
        "remaining_cloud_requests": MAX_CLOUD_REQUESTS - puts - gets,
        "verified_objects": sum(s == "VERIFIED" for s in states.values()),
        "object_states": states,
        "event_count": len(events),
        "execution_claim_available": status == "AVAILABLE",
        "automatic_resume_enabled": False,
    }


def initialize_batch_ledger(plan, *, path=LEDGER_PATH, authorized=False):
    """Explicitly create a new ledger once, without authorizing cloud operations.

    A failed initialization is deliberately left in place and never auto-reset.
    The parent directory must already exist; create it only with local approval.
    """
    _require(authorized is True, "Explicit local initialization approval required.")
    plan = validate_batch_plan(plan)
    path = Path(path)
    _require(
        path.parent.is_dir() and not path.parent.is_symlink(),
        "Ledger parent directory must already exist.",
    )
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        os.close(fd)
    except OSError as exc:
        raise BatchLedgerError(
            "Exclusive ledger creation failed; no replacement allowed."
        ) from exc
    with _transaction(path, writable=True) as db:
        db.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        for statement in _SCHEMA.values():
            db.execute(statement)
        db.execute(
            "INSERT INTO batch_plan VALUES (1, ?, ?)", (_canonical(plan), _sha(plan))
        )
        _read(db)
    try:
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as exc:
        raise BatchLedgerError("Could not confirm durable directory entry.") from exc
    return BatchIngestionLedger(path).snapshot()


class BatchIngestionLedger:
    """One claim, append-only reservations, no retry or restart takeover.

    The claiming instance retains its owner token in memory. A new instance can
    inspect the ledger but cannot continue an already claimed execution.
    """

    def __init__(self, path=LEDGER_PATH):
        self.path = Path(path).absolute()
        self._owner = None
        self._pid = None
        self._plan_hash = None

    def snapshot(self):
        with _transaction(self.path, writable=False) as db:
            _, snapshot = _read(db)
            return snapshot

    @staticmethod
    def _append(db, event, key, owner, size=0):
        db.execute(
            "INSERT INTO events(event_type,object_key,owner,reserved_bytes,created_at_utc)"
            " VALUES (?,?,?,?,?)",
            (event, key, owner, size, datetime.now(timezone.utc).isoformat()),
        )

    def claim(self, *, expected_plan_sha256, authorized=False):
        """Claim the immutable batch once, following separate live approval."""
        _require(authorized is True, "Explicit execution approval required.")
        expected_plan_sha256 = _digest(expected_plan_sha256)
        _require(self._owner is None, "Instance has already claimed execution.")
        owner = uuid4().hex
        with _transaction(self.path, writable=True) as db:
            _, snapshot = _read(db)
            _require(snapshot["status"] == "AVAILABLE", "Batch already claimed.")
            _require(
                snapshot["plan_sha256"] == expected_plan_sha256,
                "Approved plan checksum mismatch.",
            )
            self._append(db, "CLAIMED", "", owner)
            _, result = _read(db)
        self._owner, self._pid, self._plan_hash = (
            owner,
            os.getpid(),
            expected_plan_sha256,
        )
        return result

    def _transition(
        self,
        event,
        key="",
        *,
        compressed_sha256=None,
        compressed_size_bytes=None,
        original_sha256=None,
        original_size_bytes=None,
    ):
        _require(
            self._owner is not None and self._pid == os.getpid(),
            "Only the original claiming process and instance may advance execution.",
        )
        with _transaction(self.path, writable=True) as db:
            plan, snapshot = _read(db)
            _require(
                snapshot["status"] == "IN_PROGRESS"
                and snapshot["execution_id"] == self._owner
                and snapshot["plan_sha256"] == self._plan_hash,
                "Execution state or plan no longer matches.",
            )
            size = 0
            if event in {"PUT_RESERVED", "PUT_CONFIRMED", "GET_RESERVED", "VERIFIED"}:
                objects = {o["key"]: o for o in plan["objects"]}
                _require(type(key) is str and key in objects, "Unapproved object key.")
                obj = objects[key]
                if event in {"PUT_RESERVED", "VERIFIED"}:
                    _require(
                        _digest(compressed_sha256) == obj["compressed_sha256"]
                        and type(compressed_size_bytes) is int
                        and compressed_size_bytes == obj["compressed_size_bytes"],
                        "Compressed payload differs from approved plan.",
                    )
                if event == "VERIFIED":
                    _require(
                        _digest(original_sha256) == obj["original_sha256"]
                        and type(original_size_bytes) is int
                        and original_size_bytes == obj["original_size_bytes"],
                        "Downloaded original payload differs from approved plan.",
                    )
                if event == "PUT_RESERVED":
                    size = obj["compressed_size_bytes"]
                elif event == "GET_RESERVED":
                    size = obj["compressed_size_bytes"] + 1
            self._append(db, event, key, self._owner, size)
            _, result = _read(db)  # validate entire history before committing
        return result

    def reserve_upload(self, key, *, compressed_sha256, compressed_size_bytes):
        """Commit one PUT attempt before transport; never refund it."""
        return self._transition(
            "PUT_RESERVED",
            key,
            compressed_sha256=compressed_sha256,
            compressed_size_bytes=compressed_size_bytes,
        )

    def confirm_upload(self, key):
        """Record caller-confirmed successful conditional PUT."""
        return self._transition("PUT_CONFIRMED", key)

    def reserve_download(self, key):
        """Commit one verification GET after confirmed PUT."""
        return self._transition("GET_RESERVED", key)

    def confirm_download(
        self,
        key,
        *,
        compressed_sha256,
        compressed_size_bytes,
        original_sha256,
        original_size_bytes,
    ):
        """Record caller-verified compressed and decompressed body integrity."""
        return self._transition(
            "VERIFIED",
            key,
            compressed_sha256=compressed_sha256,
            compressed_size_bytes=compressed_size_bytes,
            original_sha256=original_sha256,
            original_size_bytes=original_size_bytes,
        )

    def complete(self):
        """Succeed only when all ten objects were confirmed and verified."""
        return self._transition("COMPLETED")

    def fail(self):
        """End execution permanently without refunding any reservations."""
        return self._transition("FAILED")


if __name__ == "__main__":
    # Running the module is inspection only. No initialization or cloud access.
    try:
        print(json.dumps(BatchIngestionLedger().snapshot(), indent=2))
    except BatchLedgerError as error:
        print(f"LEDGER INSPECTION BLOCKED: {error}")
        raise SystemExit(1)
