"""Offline recurring reservation ledger. No network or automatic recovery."""

from contextlib import contextmanager
from datetime import datetime, timezone, date
import json
import os
from pathlib import Path
import sqlite3
from uuid import uuid4
from . import daily_ingestion as p

DEFAULT_PATH = (
    p.PROJECT_ROOT / "data/metadata/supabase_daily_ingestion_ledger/usage.sqlite3"
)
LIMITS = (10, 10, 20, 100000, 100010)
MONTH_LIMITS = tuple(x * 31 for x in LIMITS)


class DailyLedgerError(RuntimeError):
    pass


def require(ok, message):
    if not ok:
        raise DailyLedgerError(message)


def now():
    return datetime.now(timezone.utc).isoformat()


def validate_plan(plan):
    """Validate candidate structure independently; not proof of artifact provenance."""
    try:
        require(type(plan) is dict, "Invalid plan")
        day = date.fromisoformat(plan["measurement_date_utc"])
        require(
            day.isoformat() == plan["measurement_date_utc"]
            and day < datetime.now(timezone.utc).date(),
            "Invalid completed date",
        )
        require(
            day.isoformat() not in p.HISTORICAL_PILOT_DATES, "Historical date blocked"
        )
        for field in ("extraction_run_id", "live_run_id"):
            require(
                type(plan[field]) is str and p.RUN_ID.fullmatch(plan[field]),
                "Invalid run ID",
            )
        for field in (
            "live_manifest_sha256",
            "extraction_manifest_sha256",
            "processing_manifest_sha256",
        ):
            p.digest(plan[field])
        registry = plan["registry_file_sha256"]
        require(
            type(registry) is dict
            and set(registry)
            == {"cities.json", "locations.json", "sensors.json", "manifest.json"},
            "Invalid registry fingerprints",
        )
        for value in registry.values():
            p.digest(value)
        objects = plan["objects"]
        require(type(objects) is list and len(objects) == 10, "Invalid inventory size")
        cities, sensors, locations = set(), set(), set()
        for obj in objects:
            require(
                type(obj) is dict
                and set(obj)
                == {
                    "city_id",
                    "sensor_id",
                    "location_id",
                    "page_number",
                    "key",
                    "measurement_count",
                    "original_size_bytes",
                    "compressed_size_bytes",
                    "original_sha256",
                    "compressed_sha256",
                },
                "Invalid object fields",
            )
            city = obj["city_id"]
            sensor = p.integer(obj["sensor_id"], 1, 2**63 - 1, "sensor")
            loc = p.integer(obj["location_id"], 1, 2**63 - 1, "location")
            require(
                city in p.CITIES
                and city not in cities
                and sensor not in sensors
                and loc not in locations,
                "Duplicate or unknown inventory",
            )
            cities.add(city)
            sensors.add(sensor)
            locations.add(loc)
            p.equal_int(obj["page_number"], 1, "page")
            p.integer(obj["measurement_count"], 1, 100, "count")
            p.integer(obj["original_size_bytes"], 1, 100000, "raw bytes")
            p.integer(obj["compressed_size_bytes"], 1, 10000, "compressed bytes")
            p.digest(obj["original_sha256"])
            p.digest(obj["compressed_sha256"])
            require(
                obj["key"]
                == f"raw/openaq/measurements/parameter=pm25/date={day}/city={city}/sensor_id={sensor}/run_id={plan['extraction_run_id']}/page_0001.json.gz",
                "Invalid object key",
            )
        raw = sum(o["original_size_bytes"] for o in objects)
        compressed = sum(o["compressed_size_bytes"] for o in objects)
        expected = dict(
            schema_version=1,
            plan_type="daily_ingestion_candidate",
            provider="supabase",
            endpoint=p.ENDPOINT,
            region=p.REGION,
            bucket=p.BUCKET,
            extraction_run_id=plan["extraction_run_id"],
            live_run_id=plan["live_run_id"],
            measurement_date_utc=str(day),
            parameter=p.PARAMETER,
            unit=p.UNIT,
            date_scope=f"pm25:{day}",
            historical_pilot_date=False,
            live_manifest_sha256=plan["live_manifest_sha256"],
            extraction_manifest_sha256=plan["extraction_manifest_sha256"],
            processing_manifest_sha256=plan["processing_manifest_sha256"],
            registry_file_sha256=registry,
            total_measurements=sum(o["measurement_count"] for o in objects),
            total_original_bytes=raw,
            total_compressed_bytes=compressed,
            max_upload_attempts=10,
            max_download_attempts=10,
            max_cloud_requests=20,
            max_upload_bytes=compressed,
            max_download_read_bytes=compressed + 10,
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
            objects=sorted(objects, key=lambda o: o["city_id"]),
        )
        require(
            p.canonical(plan) == p.canonical(expected),
            "Plan differs from allowed scope",
        )
        return json.loads(p.canonical(expected))
    except (
        KeyError,
        TypeError,
        ValueError,
        p.DailyIngestionError,
        OverflowError,
    ) as exc:
        raise DailyLedgerError("Malformed candidate plan") from exc


SCHEMA = {
    "plans": "CREATE TABLE plans (scope TEXT PRIMARY KEY, payload TEXT NOT NULL, digest TEXT NOT NULL, created TEXT NOT NULL)",
    "events": "CREATE TABLE events (seq INTEGER PRIMARY KEY, scope TEXT NOT NULL REFERENCES plans(scope), kind TEXT NOT NULL, owner TEXT NOT NULL, object_key TEXT NOT NULL, bytes INTEGER NOT NULL CHECK(bytes >= 0), stamp TEXT NOT NULL, UNIQUE(scope,kind,object_key))",
}
for table in ("plans", "events"):
    for op in ("UPDATE", "DELETE"):
        name = f"no_{table}_{op.lower()}"
        SCHEMA[name] = (
            f"CREATE TRIGGER {name} BEFORE {op} ON {table} BEGIN SELECT RAISE(ABORT, 'immutable ledger'); END"
        )


@contextmanager
def transaction(path, write=False, initialize=False):
    path = Path(path).absolute()
    require(
        path.is_file() and not any(x.is_symlink() for x in (path, *path.parents)),
        "Missing or unsafe ledger",
    )
    db = None
    try:
        db = sqlite3.connect(
            path.as_uri() + ("?mode=rw" if write else "?mode=ro"),
            uri=True,
            isolation_level=None,
            timeout=10,
        )
        db.execute("PRAGMA foreign_keys=ON")
        if write:
            db.execute("PRAGMA synchronous=FULL")
        else:
            db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN IMMEDIATE" if write else "BEGIN")
        if not initialize:
            require(
                db.execute("PRAGMA quick_check").fetchall() == [("ok",)],
                "Integrity failure",
            )
            require(
                db.execute("PRAGMA foreign_key_check").fetchall() == [],
                "Foreign key failure",
            )
            require(
                db.execute("PRAGMA user_version").fetchone()[0] == 1, "Version mismatch"
            )
            require(
                dict(
                    db.execute(
                        "SELECT name,sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
                    )
                )
                == SCHEMA,
                "Schema changed",
            )
        yield db
        db.commit()
    except sqlite3.Error as exc:
        raise DailyLedgerError("Ledger transaction failed") from exc
    finally:
        if db is not None:
            db.close()


def initialize_daily_ledger(path=DEFAULT_PATH, *, authorized=False):
    require(authorized is True, "Explicit initialization approval required")
    path = Path(path).absolute()
    require(
        path.parent.is_dir() and not any(x.is_symlink() for x in path.parents),
        "Unsafe or missing parent",
    )
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
        os.close(fd)
        with transaction(path, True, True) as db:
            for sql in SCHEMA.values():
                db.execute(sql)
            db.execute("PRAGMA user_version=1")
        fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    except OSError as exc:
        raise DailyLedgerError(
            "Exclusive initialization failed; do not reset ledger"
        ) from exc
    return DailyIngestionLedger(path).snapshot()


def _read(db):
    batches = {}
    usage = {}
    previous = None
    for scope, payload, checksum, created in db.execute(
        "SELECT scope,payload,digest,created FROM plans"
    ):
        plan = validate_plan(json.loads(payload))
        require(
            scope == plan["date_scope"]
            and payload == p.canonical(plan).decode()
            and checksum == p.plan_sha256(plan),
            "Stored plan mismatch",
        )
        batches[scope] = dict(
            plan=plan,
            plan_sha256=checksum,
            status="AVAILABLE",
            owner=None,
            object_states={o["key"]: "AVAILABLE" for o in plan["objects"]},
            created=created,
        )
    transitions = {
        "PUT_RESERVED": ("AVAILABLE", "PUT_RESERVED"),
        "PUT_CONFIRMED": ("PUT_RESERVED", "PUT_CONFIRMED"),
        "GET_RESERVED": ("PUT_CONFIRMED", "GET_RESERVED"),
        "VERIFIED": ("GET_RESERVED", "VERIFIED"),
    }
    for index, row in enumerate(
        db.execute(
            "SELECT seq,scope,kind,owner,object_key,bytes,stamp FROM events ORDER BY seq"
        ),
        1,
    ):
        seq, scope, kind, owner, key, size, stamp = row
        instant = datetime.fromisoformat(stamp)
        require(
            seq == index
            and instant.utcoffset() == timezone.utc.utcoffset(None)
            and (previous is None or instant >= previous),
            "Invalid event order/time",
        )
        previous = instant
        b = batches[scope]
        states = b["object_states"]
        require(stamp >= b["created"], "Event predates plan")
        if kind == "CLAIMED":
            require(
                b["status"] == "AVAILABLE"
                and not key
                and size == 0
                and len(owner) == 32
                and all(c in "0123456789abcdef" for c in owner),
                "Invalid claim",
            )
            b.update(status="IN_PROGRESS", owner=owner)
            continue
        require(
            b["status"] == "IN_PROGRESS" and owner == b["owner"],
            "Invalid owner or status",
        )
        if kind in ("FAILED", "COMPLETED"):
            require(
                not key
                and size == 0
                and (kind == "FAILED" or all(s == "VERIFIED" for s in states.values())),
                "Invalid terminal event",
            )
            b["status"] = kind
            continue
        require(
            kind in transitions
            and key in states
            and states[key] == transitions[kind][0],
            "Invalid object transition",
        )
        obj = next(o for o in b["plan"]["objects"] if o["key"] == key)
        expected = (
            obj["compressed_size_bytes"] + (kind == "GET_RESERVED")
            if kind in ("PUT_RESERVED", "GET_RESERVED")
            else 0
        )
        require(size == expected, "Invalid reserved bytes")
        states[key] = transitions[kind][1]
        if kind in ("PUT_RESERVED", "GET_RESERVED"):
            put = kind == "PUT_RESERVED"
            delta = (
                int(put),
                int(not put),
                1,
                size if put else 0,
                size if not put else 0,
            )
            for period, limits in (
                (instant.date().isoformat(), LIMITS),
                (instant.strftime("%Y-%m"), MONTH_LIMITS),
            ):
                totals = usage.setdefault(period, [0] * 5)
                for i, n in enumerate(delta):
                    totals[i] += n
                require(
                    all(a <= b for a, b in zip(totals, limits)), "UTC budget exceeded"
                )
    require(
        previous is None or datetime.fromisoformat(now()) >= previous, "Clock regressed"
    )
    return batches, usage


class DailyIngestionLedger:
    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path)
        self.owner = None
        self.scope = None
        self.pid = None

    def snapshot(self):
        with transaction(self.path) as db:
            batches, usage = _read(db)
            return {
                "batches": {
                    k: {a: v for a, v in b.items() if a != "plan"}
                    for k, b in batches.items()
                },
                "usage": usage,
                "daily_limits": LIMITS,
                "monthly_limits": MONTH_LIMITS,
                "automatic_resume_enabled": False,
            }

    def register(self, plan, *, authorized=False):
        require(authorized is True, "Explicit registration approval required")
        plan = validate_plan(plan)
        scope = plan["date_scope"]
        checksum = p.plan_sha256(plan)
        with transaction(self.path, True) as db:
            batches, _ = _read(db)
            require(scope not in batches, "Measurement date already registered")
            require(
                not any(
                    b["status"] in ("IN_PROGRESS", "FAILED") for b in batches.values()
                ),
                "Unresolved execution blocks registration",
            )
            db.execute(
                "INSERT INTO plans VALUES (?,?,?,?)",
                (scope, p.canonical(plan).decode(), checksum, now()),
            )
            _read(db)
        return checksum

    def claim(self, scope, *, expected_plan_sha256, authorized=False):
        require(
            authorized is True and self.owner is None,
            "Explicit claim approval required",
        )
        owner = uuid4().hex
        with transaction(self.path, True) as db:
            batches, _ = _read(db)
            b = batches.get(scope)
            require(
                b is not None
                and b["status"] == "AVAILABLE"
                and b["plan_sha256"] == expected_plan_sha256,
                "Claim blocked",
            )
            require(
                not any(
                    x["status"] in ("IN_PROGRESS", "FAILED") for x in batches.values()
                ),
                "Unresolved execution blocks claim",
            )
            self._append(db, scope, "CLAIMED", owner, "", 0)
            _read(db)
        self.scope, self.owner, self.pid = scope, owner, os.getpid()

    @staticmethod
    def _append(db, scope, kind, owner, key, size):
        db.execute(
            "INSERT INTO events(scope,kind,owner,object_key,bytes,stamp) VALUES (?,?,?,?,?,?)",
            (scope, kind, owner, key, size, now()),
        )

    def _transition(self, kind, key="", **proof):
        require(
            self.owner is not None and self.pid == os.getpid(),
            "Original claiming process required",
        )
        with transaction(self.path, True) as db:
            batches, _ = _read(db)
            b = batches[self.scope]
            require(
                b["status"] == "IN_PROGRESS" and b["owner"] == self.owner,
                "Execution not active",
            )
            size = 0
            if kind not in ("FAILED", "COMPLETED"):
                obj = next((o for o in b["plan"]["objects"] if o["key"] == key), None)
                require(obj is not None, "Unknown object")
                fields = (
                    ()
                    if kind not in ("PUT_RESERVED", "VERIFIED")
                    else ("compressed_sha256", "compressed_size_bytes")
                )
                if kind == "VERIFIED":
                    fields += ("original_sha256", "original_size_bytes")
                require(
                    set(proof) == set(fields)
                    and all(
                        type(proof[f]) is type(obj[f]) and proof[f] == obj[f]
                        for f in fields
                    ),
                    "Payload proof mismatch",
                )
                if kind in ("PUT_RESERVED", "GET_RESERVED"):
                    size = obj["compressed_size_bytes"] + int(kind == "GET_RESERVED")
            self._append(db, self.scope, kind, self.owner, key, size)
            _read(db)

    def reserve_upload(self, key, **proof):
        self._transition("PUT_RESERVED", key, **proof)

    def confirm_upload(self, key):
        self._transition("PUT_CONFIRMED", key)

    def reserve_download(self, key):
        self._transition("GET_RESERVED", key)

    def confirm_download(self, key, **proof):
        self._transition("VERIFIED", key, **proof)

    def complete(self):
        self._transition("COMPLETED")

    def fail(self):
        self._transition("FAILED")
