"""Explicit, local-only recovery of a daily missing-credential failure before any request."""
import argparse
from datetime import date, datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
from contextlib import closing

from pipeline_lock import acquire_pipeline_lock
from pipeline_recovery import PipelineRecoveryError, inspect_extraction_history
from openaq_request_ledger import OpenAQRequestLedger, RequestLedgerError

ERROR = "OPENAQ_API_KEY environment variable is not set."
RECEIPT_DIR = "_manual_recovery_receipts"
APPROVAL = "APPROVE_ZERO_REQUEST_RECOVERY"
METADATA = Path("data/metadata")
RUN_ID = re.compile(r"[0-9]{8}T[0-9]{12}Z_[0-9a-f]{12}")
HEX = re.compile(r"[0-9a-f]{64}")


def require(ok, message):
    if not ok:
        raise PipelineRecoveryError(message)


def safe(path, *, directory=False):
    path = Path(os.path.abspath(path))
    require(not any(p.is_symlink() for p in (path, *path.parents)),
            "Unsafe symbolic link: " + str(path))
    require(path.is_dir() if directory else path.is_file(),
            "Missing or unsafe evidence: " + str(path))
    return path


def unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "Duplicate JSON key.")
        result[key] = value
    return result


def reject_constant(value):
    raise PipelineRecoveryError("Invalid JSON numeric constant.")


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def read_json(path):
    path = safe(path)
    require(path.stat().st_size <= 2_000_000, "Evidence exceeds size limit.")
    raw = path.read_bytes()
    try:
        value = json.loads(raw, object_pairs_hook=unique_pairs,
                           parse_constant=reject_constant)
    except (ValueError, UnicodeError) as exc:
        raise PipelineRecoveryError("Invalid evidence JSON.") from exc
    require(type(value) is dict, "Evidence must be a JSON object.")
    return value, hashlib.sha256(raw).hexdigest()


def equal(actual, expected, label):
    # Canonical JSON also distinguishes booleans from numeric values.
    require(canonical(actual) == canonical(expected), label + " mismatch.")


def fields(value, expected, label):
    require(type(value) is dict and expected <= value.keys(),
            label + " incomplete.")


def instant(value):
    require(type(value) is str, "Missing timestamp.")
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise PipelineRecoveryError("Invalid evidence timestamp.") from exc
    require(timestamp.tzinfo is not None and timestamp.utcoffset() == timezone.utc.utcoffset(None),
            "Evidence timestamp must be UTC.")
    return timestamp


def budget(authorized):
    return dict(authorized=authorized, metadata_limit=20, metadata_reserved=0,
                metadata_remaining=20, measurement_limit=30,
                measurement_reserved=0, measurement_remaining=30,
                total_limit=50, total_reserved=0, total_remaining=50)


def cumulative(day, month, daily, monthly, authorized):
    return dict(utc_day=day, utc_month=month, daily_limit=50, daily_reserved=daily,
                daily_remaining=50-daily, monthly_limit=1550,
                monthly_reserved=monthly, monthly_remaining=1550-monthly,
                effective_remaining=min(50-daily, 1550-monthly), authorized=authorized)


def prior_reservations(path, start, end):
    """Use the real ledger schema and historical timestamps, never today's snapshot."""
    path = safe(path)
    require(start.date() == end.date(), "Cross-day failure cannot be recovered.")
    day, month = start.date().isoformat(), start.strftime("%Y-%m")
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            db.execute("PRAGMA query_only=ON")
            db.execute("BEGIN")
            OpenAQRequestLedger._validate_configuration(db)
            triggers = dict(db.execute("SELECT name,sql FROM sqlite_master WHERE type='trigger'"))
            normalize = lambda sql: " ".join(sql.lower().split()).rstrip(";")
            for name, operation, message in (
                ("prevent_reservation_update", "update", "Request reservations are immutable"),
                ("prevent_reservation_delete", "delete", "Request reservations cannot be deleted"),
            ):
                expected = (f"CREATE TRIGGER {name} BEFORE {operation} ON request_reservations "
                            f"BEGIN SELECT RAISE(ABORT, '{message}'); END")
                require(name in triggers and normalize(triggers[name]) == normalize(expected),
                        "Persistent reservation trigger mismatch.")
            require(db.execute("PRAGMA quick_check").fetchall() == [("ok",)],
                    "Persistent request ledger integrity failed.")
            rows = db.execute("SELECT reservation_id,reserved_at_utc,utc_day,utc_month,stage "
                              "FROM request_reservations ORDER BY reservation_id").fetchall()
            prefix = []
            for row in rows:
                rid, stamp, row_day, row_month, stage = row
                when = instant(stamp)
                require(type(rid) is str and re.fullmatch(r"[0-9a-f]{32}", rid) is not None
                        and row_day == when.date().isoformat()
                        and row_month == when.strftime("%Y-%m")
                        and stage in ("metadata", "measurements"),
                        "Invalid persistent reservation.")
                require(not start <= when <= end,
                        "Persistent reservation within failed-run interval.")
                if when < start:
                    prefix.append(row)
            daily = sum(r[2] == day for r in prefix)
            monthly = sum(r[3] == month for r in prefix)
            require(0 <= daily <= 50 and daily <= monthly <= 1550,
                    "Invalid historical cumulative usage.")
            return {"utc_day": day, "utc_month": month, "daily_reserved": daily,
                    "monthly_reserved": monthly,
                    "prefix_sha256": hashlib.sha256(canonical(prefix)).hexdigest()}
    except (sqlite3.Error, RequestLedgerError) as exc:
        raise PipelineRecoveryError("Cannot validate historical request ledger.") from exc


def paths(daily_dir):
    daily = safe(daily_dir, directory=True)
    require(daily.name == "daily_pipeline_runs" and daily.parent.name == "metadata"
            and daily.parent.parent.name == "data", "Noncanonical recovery layout.")
    return daily, daily.parent


def evidence(daily_path):
    """Validate the exact failure and uniquely matching refresh report."""
    daily, meta = paths(Path(daily_path).parent)
    path = safe(daily_path)
    m, digest = read_json(path)
    rid = m.get("run_id")
    require(type(rid) is str and RUN_ID.fullmatch(rid) and path.name == rid + ".json",
            "Invalid daily run identity.")
    day = m.get("date_utc")
    try:
        require(type(day) is str and date.fromisoformat(day).isoformat() == day,
                "Invalid extraction date.")
    except ValueError as exc:
        raise PipelineRecoveryError("Invalid extraction date.") from exc
    expected = dict(status="failed", execution_mode="daily_development",
                    production_approved=False, parameter="pm25", unit="µg/m³",
                    planned_sensors=10, metadata_refresh_api_requests=0,
                    extraction_api_requests=0, api_requests_made=0,
                    request_budget_protected=True, persistent_accounting_enabled=True,
                    request_budget_reconciled=False,
                    error={"type": "RuntimeError", "message": ERROR})
    expected.update({k: None for k in ("refreshed_registry", "metadata_refresh_run_id",
                    "live_run_manifest", "live_run_id", "silver_file", "gold_file", "summary")})
    fields(m, expected.keys(), "Daily run")
    require(set(m) == set(expected) | {"run_id", "date_utc", "started_at", "completed_at",
            "minimum_coverage_percentage", "source_registry", "stages",
            "request_budget_usage", "cumulative_request_budget_usage"},
            "Unexpected daily manifest fields.")
    for k, v in expected.items():
        equal(m[k], v, "Daily " + k)
    require(m.get("extraction_manifest") is None, "Unexpected extraction manifest.")
    registry = m.get("source_registry")
    require(type(registry) is str and bool(registry), "Missing source registry.")
    coverage = m.get("minimum_coverage_percentage")
    require(type(coverage) in (int, float) and 0 < coverage <= 100, "Invalid coverage.")
    start, end = instant(m.get("started_at")), instant(m.get("completed_at"))
    require(start < end and date.fromisoformat(day) < start.date(), "Invalid daily interval.")
    stages = m.get("stages")
    fields(stages, {"metadata_refresh", "live_pipeline", "artifact_validation"}, "Stages")
    require(set(stages) == {"metadata_refresh", "live_pipeline", "artifact_validation"},
            "Unexpected stages.")
    stage = stages["metadata_refresh"]
    fields(stage, {"status", "started_at", "completed_at"}, "Metadata stage")
    s, t = instant(stage["started_at"]), instant(stage["completed_at"])
    require(stage["status"] == "failed" and start <= s <= t <= end, "Invalid metadata interval.")
    for k in ("live_pipeline", "artifact_validation"):
        equal(stages[k], dict(status="pending", started_at=None, completed_at=None), k)
    equal(m.get("request_budget_usage"), dict(before=budget(True), after=budget(False),
          metadata_requests_consumed=0, measurement_requests_consumed=0,
          total_requests_consumed=0), "Daily request budget")
    history = prior_reservations(meta / "openaq_request_ledger/usage.sqlite3", start, end)
    values = [history[k] for k in ("utc_day", "utc_month", "daily_reserved", "monthly_reserved")]
    equal(m.get("cumulative_request_budget_usage"),
          dict(before=cumulative(*values, True), after=cumulative(*values, False),
               inspection_error=None), "Historical cumulative budget")
    reports = safe(meta / "pilot_metadata_refresh_runs", directory=True)
    matches = []
    for p in sorted(reports.glob("*.json")):
        report, sha = read_json(p)
        a, b = instant(report.get("started_at")), instant(report.get("completed_at"))
        require(a <= b, "Invalid refresh report interval.")
        if a <= t and b >= s:
            require(s <= a <= b <= t, "Ambiguous overlapping refresh report.")
            matches.append((p, report, sha))
    require(len(matches) == 1, "Expected exactly one matching metadata refresh report.")
    p, r, sha = matches[0]
    refresh_id = r.get("run_id")
    require(type(refresh_id) is str and RUN_ID.fullmatch(refresh_id)
            and p.name == refresh_id + ".json", "Invalid refresh report identity.")
    refresh_expected = dict(source_registry=registry, status="failed", locations=[],
        output_registry=None, production_approved=False, request_budget_protected=True,
        request_budget_usage=dict(metadata_requests_consumed=0, total_requests_consumed=0,
                                  before=budget(True), after=budget(True)),
        request_budget_reconciled=True, recorded_api_attempts=0, error=ERROR)
    fields(r, refresh_expected.keys(), "Refresh report")
    require(set(r) == set(refresh_expected) | {"run_id", "started_at", "completed_at"},
            "Unexpected refresh report fields.")
    for k, v in refresh_expected.items():
        equal(r[k], v, "Refresh " + k)
    return dict(schema_version=1, recovery_type="missing_credential_zero_request",
                date_utc=day, daily_run_id=rid, daily_manifest_sha256=digest,
                refresh_run_id=refresh_id, refresh_report_sha256=sha,
                historical_request_evidence=history)


def receipt_path(daily_path):
    path = Path(daily_path)
    return path.parent / RECEIPT_DIR / path.name


def verified_receipt(daily_path, live_run_dir):
    """Return receipt evidence only if it still matches the preserved originals."""
    target = receipt_path(daily_path)
    if not target.exists() and not target.is_symlink():
        # A dangling or symlinked receipt directory must not be ignored.
        require(not target.parent.is_symlink(), "Unsafe recovery receipt directory.")
        return None
    daily, meta = paths(Path(daily_path).parent)
    require(Path(live_run_dir).absolute() == meta / "live_pipeline_runs",
            "Recovery receipt requires canonical live-run directory.")
    r, _ = read_json(target)
    expected = evidence(daily_path)
    approved = instant(r.get("approved_at_utc"))
    manifest, _ = read_json(daily_path)
    require(instant(manifest["completed_at"]) <= approved <= datetime.now(timezone.utc),
            "Invalid recovery approval timestamp.")
    expected.update(approved_at_utc=r["approved_at_utc"], approval=APPROVAL,
                    execution_authorized=False, automatic_retry_enabled=False,
                    automatic_resume_enabled=False)
    equal(r, expected, "Recovery receipt")
    return r


def _downstream_empty(meta):
    # The initial daily ledgers were verified empty; this narrow recovery
    # refuses any registered batch/job rather than attempting reconciliation.
    from supabase_integration.daily_ingestion_ledger import DailyIngestionLedger
    from databricks_integration.job_ledger import DatabricksJobLedger
    s = DailyIngestionLedger(safe(meta / "supabase_daily_ingestion_ledger/usage.sqlite3")).snapshot()
    d = DatabricksJobLedger(safe(meta / "databricks_job_ledger/usage.sqlite3")).snapshot()
    equal(s.get("batches"), {}, "Supabase daily batches")
    equal(d.get("jobs"), {}, "Databricks daily jobs")
    equal(s.get("usage"), {}, "Supabase usage")
    equal(d.get("usage"), {}, "Databricks usage")


def eligibility(daily_path):
    """Read-only preview; never classify a failure as recovered automatically."""
    from pipeline_recovery import inspect_previous_runs
    daily, meta = paths(Path(daily_path).parent)
    e = evidence(daily_path)
    require(not receipt_path(daily_path).exists() and not receipt_path(daily_path).is_symlink(),
            "Recovery receipt already exists.")
    report = inspect_previous_runs(e["date_utc"], daily_run_dir=daily,
                                   live_run_dir=meta / "live_pipeline_runs")
    require(report["successful_count"] == 0 and report["unresolved_count"] == 1
            and report["unresolved_runs"][0]["run_id"] == e["daily_run_id"]
            and report["unresolved_runs"][0]["run_type"] == "daily"
            and not report.get("reconciled_runs"), "Other execution history exists.")
    for location in (meta / "live_pipeline_runs", meta / "extraction_manifests",
                     meta / "pipeline_locks", meta / "pipeline_locks/daily_pipeline.lock"):
        require(not location.is_symlink(), "Unsafe recovery directory or lock.")
    history = inspect_extraction_history(e["date_utc"], extraction_dir=meta / "extraction_manifests")
    require(history["matching_count"] == 0, "Extraction history exists.")
    # No output named for either failed run may exist outside its two original reports.
    allowed = {Path(daily_path).absolute(),
               meta / "pilot_metadata_refresh_runs" / (e["refresh_run_id"] + ".json")}
    def walk_error(error):
        raise PipelineRecoveryError("Cannot inspect failed-run artifact inventory.") from error
    for root, dirs, files in os.walk(meta.parent, followlinks=False, onerror=walk_error):
        for name in dirs + files:
            p = Path(root) / name
            if any(rid in name for rid in (e["daily_run_id"], e["refresh_run_id"])):
                require(p not in allowed or p.is_file(), "Unsafe original evidence.")
                require(p in allowed, "Unexpected artifact associated with failed run.")
    _downstream_empty(meta)
    return e


def approve(daily_path, *, expected_daily_sha256, expected_refresh_sha256, expected_history_sha256, approval):
    require(approval == APPROVAL, "Explicit manual recovery approval required.")
    require(all(type(v) is str and HEX.fullmatch(v) for v in
                (expected_daily_sha256, expected_refresh_sha256, expected_history_sha256)), "Invalid approval SHA256.")
    daily, meta = paths(Path(daily_path).parent)
    # Same exclusive application lock as normal live execution.
    lock = meta / "pipeline_locks/daily_pipeline.lock"
    require(not any(p.is_symlink() for p in (lock, *lock.parents)), "Unsafe recovery lock.")
    with acquire_pipeline_lock(lock):
        e = eligibility(daily_path)
        require(e["daily_manifest_sha256"] == expected_daily_sha256
                and e["refresh_report_sha256"] == expected_refresh_sha256
                and e["historical_request_evidence"]["prefix_sha256"] == expected_history_sha256,
                "Approved evidence hash mismatch.")
        e.update(approved_at_utc=datetime.now(timezone.utc).isoformat(), approval=APPROVAL,
                 execution_authorized=False, automatic_retry_enabled=False,
                 automatic_resume_enabled=False)
        target = receipt_path(Path(daily_path).absolute())
        target.parent.mkdir(mode=0o700, exist_ok=True)
        safe(target.parent, directory=True)
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as f:
            f.write(canonical(e) + b"\n")
            f.flush()
            os.fsync(f.fileno())
        fd = os.open(target.parent, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        return verified_receipt(daily_path, meta / "live_pipeline_runs")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("inspect", "approve"))
    parser.add_argument("--daily-manifest", required=True, type=Path)
    parser.add_argument("--expected-daily-sha256")
    parser.add_argument("--expected-refresh-sha256")
    parser.add_argument("--expected-history-sha256")
    parser.add_argument("--approval")
    args = parser.parse_args()
    try:
        if args.mode == "inspect":
            require(not any((args.expected_daily_sha256, args.expected_refresh_sha256,
                             args.expected_history_sha256, args.approval)), "Approval options not allowed in inspect mode.")
            result = eligibility(args.daily_manifest)
        else:
            result = approve(args.daily_manifest, expected_daily_sha256=args.expected_daily_sha256,
                             expected_refresh_sha256=args.expected_refresh_sha256,
                             expected_history_sha256=args.expected_history_sha256,
                             approval=args.approval)
        print(json.dumps(result, indent=2, ensure_ascii=False))
        print("Local evidence only. No execution authorized.")
        return 0
    except (PipelineRecoveryError, OSError, RuntimeError, ValueError, TypeError, KeyError) as exc:
        # No exception content from third-party validators (which may include secrets).
        print("Recovery blocked:", str(exc) if isinstance(exc, PipelineRecoveryError)
              else type(exc).__name__)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
