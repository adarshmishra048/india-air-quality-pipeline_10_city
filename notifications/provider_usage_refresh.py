"""Explicitly authorized, hourly, at-most-once provider evidence refresh.

The journal is local and independent of notifications and pipeline pause.
An uncertain or failed attempt blocks future attempts for that provider.
"""

from __future__ import annotations

import os
import sqlite3
from contextlib import contextmanager
from pathlib import Path

from notifications import resource_monitor as rm
from notifications import resource_enforcement as enforcement

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_PATH = PROJECT_ROOT / "data/metadata/provider_refresh/history.sqlite3"
LIVE_PROVIDER_REFRESH_READY = False
AUTHORIZATION_ENV = "PIPELINE_PROVIDER_REFRESH_ENABLED"
PROVIDERS = ("supabase", "github_actions")

SCHEMA = (
    """CREATE TABLE reservations (
        provider TEXT NOT NULL CHECK(provider IN ('supabase','github_actions')),
        slot TEXT NOT NULL,
        reserved_at TEXT NOT NULL,
        PRIMARY KEY(provider, slot)
    ) STRICT""",
    """CREATE TABLE outcomes (
        provider TEXT NOT NULL,
        slot TEXT NOT NULL,
        completed_at TEXT NOT NULL,
        status TEXT NOT NULL CHECK(status IN ('COMPLETED_UNVERIFIED','BLOCKED','REVIEW_REQUIRED')),
        PRIMARY KEY(provider, slot),
        FOREIGN KEY(provider,slot) REFERENCES reservations(provider,slot)
    ) STRICT""",
    *(
        f"CREATE TRIGGER prevent_{table}_{op.lower()} BEFORE {op} ON {table} "
        "BEGIN SELECT RAISE(ABORT,'Immutable provider refresh history'); END"
        for table in ("reservations", "outcomes")
        for op in ("UPDATE", "DELETE")
    ),
)


class ProviderRefreshError(RuntimeError):
    pass


def require(condition, message):
    if not condition:
        raise ProviderRefreshError(message)


def refresh_authorized(*, authorized=False):
    from notifications import provider_resource_adapters as adapters

    return (
        authorized is True
        and LIVE_PROVIDER_REFRESH_READY is True
        and adapters.LIVE_PROVIDER_COLLECTION_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


def hour_slot(now):
    return now.replace(minute=0, second=0, microsecond=0).isoformat()


def _schema_sql(sql):
    return " ".join(sql.strip().rstrip(";").split())


class ProviderRefreshStore:
    def __init__(self, path=DEFAULT_PATH):
        self.path = Path(path).absolute()

    @contextmanager
    def _transaction(self, *, write=False, initialize=False):
        from notifications.ledger_security import prepare_file, validate_path

        if initialize:
            prepare_file(self.path)
        validate_path(self.path)
        mode = "rw" if write else "ro"
        db = sqlite3.connect(
            self.path.as_uri() + "?mode=" + mode,
            uri=True,
            timeout=5,
            isolation_level=None,
        )
        try:
            db.execute("PRAGMA foreign_keys=ON")
            db.execute("PRAGMA recursive_triggers=ON")
            if write:
                db.execute("PRAGMA synchronous=FULL")
                db.execute("BEGIN IMMEDIATE")
            else:
                db.execute("PRAGMA query_only=ON")
                db.execute("BEGIN")
            version = db.execute("PRAGMA user_version").fetchone()[0]
            rows = db.execute(
                "SELECT sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            ).fetchall()
            if initialize and not rows and version == 0:
                for statement in SCHEMA:
                    db.execute(statement)
                db.execute("PRAGMA user_version=1")
            require(
                db.execute("PRAGMA user_version").fetchone()[0] == 1,
                "Unexpected provider refresh schema version.",
            )
            rows = db.execute(
                "SELECT sql FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
            ).fetchall()
            require(
                len(rows) == len(SCHEMA)
                and all(type(row[0]) is str for row in rows)
                and {_schema_sql(row[0]) for row in rows}
                == {_schema_sql(s) for s in SCHEMA},
                "Unexpected provider refresh schema.",
            )
            require(
                not db.execute("PRAGMA foreign_key_check").fetchall(),
                "Invalid provider refresh references.",
            )
            self._validate_history(db)
            yield db
            db.commit()
        except BaseException:
            db.rollback()
            raise
        finally:
            db.close()

    @staticmethod
    def _validate_history(db):
        now = rm.utc_now()
        rows = db.execute(
            """SELECT r.provider,r.slot,r.reserved_at,o.completed_at,o.status
            FROM reservations r LEFT JOIN outcomes o USING(provider,slot)
            ORDER BY r.provider,r.slot"""
        )
        last = {}
        for provider, slot, reserved, finished, status in rows:
            stamp = rm.parse_utc_timestamp(reserved)
            require(
                provider in PROVIDERS
                and reserved == stamp.isoformat()
                and slot == hour_slot(stamp)
                and stamp <= now,
                "Invalid reservation chronology.",
            )
            require(
                provider not in last or last[provider] <= stamp,
                "Provider refresh clock regression.",
            )
            if finished is not None:
                end = rm.parse_utc_timestamp(finished)
                require(
                    finished == end.isoformat()
                    and stamp <= end <= now
                    and status
                    in ("COMPLETED_UNVERIFIED", "BLOCKED", "REVIEW_REQUIRED"),
                    "Invalid provider refresh outcome.",
                )
                last[provider] = end
            else:
                require(status is None, "Invalid pending outcome.")
                last[provider] = stamp

    def initialize(self):
        with self._transaction(write=True, initialize=True):
            pass

    def reserve(self, provider, slot, *, authorized=False):
        require(refresh_authorized(authorized=authorized), "Refresh not authorized.")
        require(provider in PROVIDERS, "Invalid provider.")
        with self._transaction(write=True) as db:
            now = rm.utc_now()
            require(slot == hour_slot(now), "Refresh slot expired.")
            require(refresh_authorized(authorized=authorized), "Authorization revoked.")
            if db.execute(
                """SELECT 1 FROM reservations r LEFT JOIN outcomes o
                              USING(provider,slot) WHERE r.provider=?
                              AND (o.status IS NULL OR o.status='REVIEW_REQUIRED') LIMIT 1""",
                (provider,),
            ).fetchone():
                return "UNRESOLVED_BLOCKED"
            if db.execute(
                "SELECT 1 FROM reservations WHERE provider=? AND slot=?",
                (provider, slot),
            ).fetchone():
                return "DUPLICATE_BLOCKED"
            db.execute(
                "INSERT INTO reservations VALUES(?,?,?)",
                (provider, slot, now.isoformat()),
            )
            return "RESERVED"

    def record_outcome(self, provider, slot, status):
        require(
            status in ("COMPLETED_UNVERIFIED", "BLOCKED", "REVIEW_REQUIRED"),
            "Invalid outcome.",
        )
        with self._transaction(write=True) as db:
            db.execute(
                "INSERT INTO outcomes VALUES(?,?,?,?)",
                (provider, slot, rm.utc_now().isoformat(), status),
            )
            self._validate_history(db)

    def snapshot(self):
        with self._transaction() as db:
            rows = db.execute("""SELECT r.provider,r.slot,COALESCE(o.status,'PENDING')
                                 FROM reservations r LEFT JOIN outcomes o USING(provider,slot)
                                 ORDER BY r.slot,r.provider""").fetchall()
        return {
            "reservations": len(rows),
            "unresolved": sum(row[2] in ("PENDING", "REVIEW_REQUIRED") for row in rows),
            "history": tuple(
                {"provider": p, "slot": s, "status": st} for p, s, st in rows
            ),
        }


def _prepare(provider, now):
    """Check prerequisites without sending anything or writing evidence."""
    if provider == "supabase":
        from notifications import supabase_usage_coordinator as sc
        from notifications import supabase_usage_catalog_cache as cc
        from notifications import supabase_usage_collector as uc
        from notifications import supabase_usage_evidence as ue

        require(
            sc.coordinator_authorized(authorized=True), "Supabase collector disabled."
        )
        uc.read_management_token()
        uc.read_organization_slug()
        end = now.replace(minute=0, second=0, microsecond=0)
        start = end.replace(day=1, hour=0)
        if start == end:
            return None
        plan = sc.build_collection_plan(
            start_at=start.isoformat(), end_at=end.isoformat()
        )
        require(plan["meter_count"] == 9, "Unexpected meter plan.")
        ue.SupabaseUsageEvidenceStore().snapshot()
        cached = cc.SupabaseUsageCatalogCache().read_current()
        if cached is not None:
            require(
                cached.get("status") == "AVAILABLE"
                and cached.get("expired") is False
                and cached.get("utc_day") == now.date().isoformat(),
                "Invalid current catalog cache.",
            )
            uc.validate_all_resource_meter_mappings(cached["catalog"])
        enforcement.check_monitoring_capacity(provider, catalog_required=cached is None)
        return lambda: sc.collect_and_record_supabase_usage(
            start_at=start.isoformat(), end_at=end.isoformat(), authorized=True
        )
    from notifications import github_actions_usage_collector as gh
    from notifications import github_actions_usage_evidence as ge

    require(
        gh.persistent_collection_authorized(authorized=True),
        "GitHub collector disabled.",
    )
    gh.read_billing_token()
    gh.gb.GitHubUsageRequestLedger().snapshot()
    ge.GitHubUsageEvidenceStore().snapshot()
    enforcement.check_monitoring_capacity(provider)
    return lambda: gh.collect_and_record_github_usage(
        year=now.year, month=now.month, authorized=True
    )


def _completed(provider, result):
    expected = (
        "COLLECTED_UNVERIFIED"
        if provider == "supabase"
        else "COLLECTED_AND_RECORDED_UNVERIFIED"
    )
    return (
        type(result) is dict
        and result.get("provider") == provider
        and result.get("status") == expected
        and result.get("evidence_persisted") is True
        and result.get("execution_authorized") is False
        and result.get("new_operations_allowed") is False
        and result.get("provider_billing_verified") is False
        and result.get("manual_review_required") is False
    )


def refresh_provider_usage(*, authorized=False, store=None):
    """Run each independently authorized collector at most once per UTC hour."""
    now = rm.utc_now()
    slot = hour_slot(now)
    result = {
        "status": "BLOCKED",
        "slot": slot,
        "providers": {},
        "cloud_requests": 0,
        "manual_review_required": False,
        "execution_authorized": False,
        "provider_billing_verified": False,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
    }
    if not refresh_authorized(authorized=authorized):
        return result
    if store is None:
        store = ProviderRefreshStore()
    require(type(store) is ProviderRefreshStore, "Invalid refresh store.")
    history = store.snapshot()["history"]  # Never initialize on the live path.
    for provider in PROVIDERS:
        prior = tuple(row for row in history if row["provider"] == provider)
        if any(row["status"] in ("PENDING", "REVIEW_REQUIRED") for row in prior):
            result["providers"][provider] = "UNRESOLVED_BLOCKED"
            result["manual_review_required"] = True
            continue
        if any(row["slot"] == slot for row in prior):
            result["providers"][provider] = "DUPLICATE_BLOCKED"
            continue
        try:
            if hour_slot(rm.utc_now()) != slot or not refresh_authorized(
                authorized=authorized
            ):
                result["providers"][provider] = "BLOCKED"
                continue
            invoke = _prepare(provider, now)
            if invoke is None:
                result["providers"][provider] = "NO_COMPLETED_MONTH_HOURS"
                continue
            reservation = store.reserve(provider, slot, authorized=authorized)
            if reservation != "RESERVED":
                result["providers"][provider] = reservation
                if reservation == "UNRESOLVED_BLOCKED":
                    result["manual_review_required"] = True
                continue
        except Exception:
            result["providers"][provider] = "PREFLIGHT_BLOCKED"
            continue

        status = "BLOCKED"
        try:
            if (
                refresh_authorized(authorized=authorized)
                and hour_slot(rm.utc_now()) == slot
            ):
                # Transport ledgers reserve each actual HTTP attempt. The wrapper
                # cannot infer actual transmitted counts from invocation counts.
                result["cloud_requests"] = None
                status = (
                    "COMPLETED_UNVERIFIED"
                    if _completed(provider, invoke())
                    else "REVIEW_REQUIRED"
                )
        except Exception:
            status = "REVIEW_REQUIRED"
        try:
            store.record_outcome(provider, slot, status)
        except Exception:
            status = "REVIEW_REQUIRED"
        result["providers"][provider] = status
        if status == "REVIEW_REQUIRED":
            result["manual_review_required"] = True

    result["status"] = (
        "REVIEW_REQUIRED"
        if result["manual_review_required"]
        else (
            "COMPLETED"
            if all(
                value in ("COMPLETED_UNVERIFIED", "DUPLICATE_BLOCKED")
                for value in result["providers"].values()
            )
            else "PARTIAL"
        )
    )
    return result
