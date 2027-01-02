"""Fail-closed downstream candidate, compatible with de63f6c Bronze evidence."""
from pathlib import Path
import hashlib
import hmac
import json
import math
from datetime import datetime, timedelta, timezone
from decimal import Decimal, ROUND_HALF_UP

from databricks_integration import notebook_daily_runtime as r
from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_ledger_store as s

LIVE_SILVER_READY = False
LIVE_GOLD_READY = False
TABLES = {"bronze": r.BRONZE_TABLE, "silver": "air_quality.silver.clean_measurements",
          "gold": "air_quality.gold.daily_summary"}
APPROVAL_KEYS = {stage: f"daily-notebook-{stage}-approval" for stage in ("silver", "gold")}
MAX_MEASUREMENT_ROWS = 33000
MAX_SUMMARY_ROWS = 330
MAX_EVIDENCE_BYTES = 4096
require = r.require

def gate(stage):
    require(stage in APPROVAL_KEYS, "Unknown downstream stage.")
    require((LIVE_SILVER_READY if stage == "silver" else LIVE_GOLD_READY) is True
            and r.LIVE_BRONZE_READY is True and l.LIVE_LEDGER_READY is True
            and s.LIVE_STORE_READY is True
            and (stage != "gold" or LIVE_SILVER_READY is True),
            "Live downstream execution disabled; deployment review required.")

def approval_value(v, stage):
    require(stage in APPROVAL_KEYS, "Unknown downstream stage.")
    return "|".join(("v1", stage, r.utc_day(), v["date_scope"], v["plan_sha256"]))

def check_approval(v, stage, value):
    require(type(value) is str and hmac.compare_digest(value.encode(), approval_value(v, stage).encode()),
            "Independent downstream approval missing or mismatched.")

def authorize(v, stage, dbutils):
    gate(stage)
    try:
        if n.approvals.verify_stage(v, stage):
            return
    except n.approvals.ApprovalError:
        raise r.DailyRuntimeError("Signed downstream approval rejected.") from None
    try:
        value = dbutils.secrets.get(scope=r.APPROVAL_SCOPE, key=APPROVAL_KEYS[stage])
    except Exception:
        raise r.DailyRuntimeError("Independent downstream approval unavailable.") from None
    check_approval(v, stage, value)

def evidence_path(root, v, stage, kind):
    require(stage in TABLES and kind in ("attempt", "completed"), "Invalid evidence name.")
    path = r.batch_directory(root, v) / f"_{stage}_{kind}.json"
    r._safe_path(path)
    return path

def read_evidence(path):
    r._safe_path(path)
    require(path.is_file(), "Required evidence missing.")
    with path.open("rb") as stream:
        data = stream.read(MAX_EVIDENCE_BYTES + 1)
    require(0 < len(data) <= MAX_EVIDENCE_BYTES, "Invalid evidence length.")
    value = json.loads(data.decode(), object_pairs_hook=n.reject_duplicate_keys,
                       parse_constant=n.reject_json_constant)
    require(type(value) is dict and n.canonical(value) == data, "Noncanonical evidence.")
    return value

def _base(v, record, before):
    require(type(before) is int and before >= 0, "Invalid baseline version.")
    return {"schema_version":1, "status":"ATTEMPT_RESERVED",
            "execution_id":record["execution_id"], "date_scope":v["date_scope"],
            "plan_sha256":v["plan_sha256"], "before_version":before,
            "automatic_retry_enabled":False, "automatic_resume_enabled":False}

def attempt_value(v, record, stage, before, upstream=None):
    base = _base(v, record, before)
    if stage != "bronze":
        require(stage in APPROVAL_KEYS and type(upstream) is dict, "Missing upstream evidence.")
        base.update(stage=stage, table=TABLES[stage], upstream_sha256=n.sha256(n.canonical(upstream)),
                    upstream_version=upstream["after_version"])
    return base

def expected_rows(v, stage):
    return n.MAX_OBJECTS if stage == "gold" else v["plan"]["total_measurements"]

def completion_value(v, stage, attempt):
    return {**attempt, "status":"COMPLETED", "after_version":attempt["before_version"]+1,
            "inserted_rows":expected_rows(v, stage), "updated_rows":0, "deleted_rows":0}

def verify_pair(root, v, record, stage, upstream=None):
    attempt = read_evidence(evidence_path(root, v, stage, "attempt"))
    expected = attempt_value(v, record, stage, attempt.get("before_version"), upstream)
    require(n.canonical(attempt) == n.canonical(expected), "Attempt binding mismatch.")
    completed = read_evidence(evidence_path(root, v, stage, "completed"))
    require(n.canonical(completed) == n.canonical(completion_value(v, stage, expected)),
            "Completion binding mismatch.")
    return completed

def verify_completed_batches(root, document, *, active_scope=None):
    """Read-only admission check for every prior daily ledger record.

    The reservation caller supplies the decoded document from its own CAS read
    and never excludes a scope. Downstream callers may exclude their already
    validated current batch, whose predecessor evidence they verify separately.
    """
    document = l.validate_control_document(document)
    # A completed daily batch always retains ten Gold rows. Even ignoring
    # historical pilot rows, a new batch cannot fit beyond this existing cap.
    # Bound evidence I/O before opening any prior path.
    planned_batches = len(document["records"]) + (1 if active_scope is None else 0)
    require(planned_batches <= MAX_SUMMARY_ROWS // n.MAX_OBJECTS,
            "Daily evidence history exceeds Gold row ceiling; review required.")
    # The validated ledger supplies safe path components; never list the Volume
    # or inspect pilot paths. Missing or partial evidence fails closed.
    for prior in document["records"]:
        if active_scope is not None and prior["date_scope"] == active_scope:
            continue
        require(prior["status"] == "COMPLETED", "Prior batch requires review.")
        prior_v = {"date_scope":prior["date_scope"], "plan_sha256":prior["plan_sha256"],
                   "plan":{"measurement_date_utc":prior["measurement_date_utc"],
                           "extraction_run_id":prior["extraction_run_id"],
                           "total_measurements":prior["expected_measurements"]}}
        prior_bronze = verify_pair(root, prior_v, prior, "bronze")
        prior_silver = verify_pair(root, prior_v, prior, "silver", prior_bronze)
        verify_pair(root, prior_v, prior, "gold", prior_silver)

def verify_chain(root, v, document, stage):
    require(stage in APPROVAL_KEYS, "Unknown stage.")
    record = r.completed_record(v, document)
    verify_completed_batches(root, document, active_scope=v["date_scope"])
    bronze = verify_pair(root, v, record, "bronze")
    silver = verify_pair(root, v, record, "silver", bronze) if stage == "gold" else None
    return record, bronze, silver

def ensure_unclaimed(root, v, stage):
    for kind in ("attempt", "completed"):
        require(not evidence_path(root, v, stage, kind).exists(),
                "Existing stage evidence; no automatic retry or resume.")

def claim(root, v, record, stage, before, upstream):
    ensure_unclaimed(root, v, stage)
    attempt = attempt_value(v, record, stage, before, upstream)
    r._write_evidence(evidence_path(root, v, stage, "attempt"), attempt)
    return attempt

def finish(root, v, stage, attempt, *, history, reconciled):
    require(reconciled is True, "Reconciliation not confirmed.")
    observed = read_evidence(evidence_path(root, v, stage, "attempt"))
    require(n.canonical(observed) == n.canonical(attempt), "Attempt evidence changed.")
    result = completion_value(v, stage, attempt)
    check_history(history, result)
    r._write_evidence(evidence_path(root, v, stage, "completed"), result)
    return result

def check_history(history, completion):
    require(type(history["version"]) is int and history["version"] == completion["after_version"]
            and history["operation"] == "MERGE", "Unexpected Delta commit.")
    metrics = history["operationMetrics"] or {}
    for metric, field in (("numTargetRowsInserted","inserted_rows"),
                          ("numTargetRowsUpdated","updated_rows"),("numTargetRowsDeleted","deleted_rows")):
        require(type(metrics.get(metric)) is str and metrics[metric] == str(completion[field]),
                "Delta operation metric mismatch.")

def history(spark, stage):
    return spark.sql(f"DESCRIBE HISTORY {TABLES[stage]} LIMIT 1").first().asDict()

def snapshot(spark, stage, version):
    frame = spark.read.format("delta").option("versionAsOf", version).table(TABLES[stage])
    cap = MAX_SUMMARY_ROWS if stage == "gold" else MAX_MEASUREMENT_ROWS
    count = frame.limit(cap+1).count()
    require(count <= cap, "Local processing row ceiling exceeded; review required.")
    return frame, count

def versions(spark):
    result = {stage:history(spark, stage)["version"] for stage in TABLES}
    require(all(type(v) is int and v >= 0 for v in result.values()), "Invalid Delta version.")
    return result

def _document(spark):
    return s.NotebookLedgerStore(s.DeltaControlBackend(spark)).read()[1]

def load_context(parameters, stage, *, spark, dbutils):
    gate(stage)
    v = r.validate(parameters)
    authorized_day = r.utc_day()
    authorize(v, stage, dbutils)
    ensure_unclaimed(r.VOLUME_ROOT, v, stage)
    record, bronze, silver = verify_chain(r.VOLUME_ROOT, v, _document(spark), stage)
    check_history(history(spark, "bronze"), bronze)
    if silver is not None:
        check_history(history(spark, "silver"), silver)
    baseline = versions(spark)
    require(baseline["bronze"] == bronze["after_version"] and
            (silver is None or baseline["silver"] == silver["after_version"]),
            "Predecessor snapshot changed.")
    require(r.utc_day()==authorized_day, "Authorization day changed.")
    return v, record, bronze, silver, baseline, authorized_day

def verify_inventory(rows, root, v):
    """Verify bounded exact path, hash, source ID and ordinal set for all rows."""
    from collections import defaultdict
    plan = v["plan"]
    require(len(rows) == plan["total_measurements"], "Inventory row count mismatch.")
    inventory = {obj["city_id"]:obj for obj in plan["objects"]}
    indices = defaultdict(set)
    ids = set()
    for row in rows:
        obj = inventory.get(row["city_id"])
        require(obj is not None, "Unknown input city.")
        ix = row["source_record_index"]
        require(type(ix) is int and 0 <= ix < obj["measurement_count"] and
                ix not in indices[obj["city_id"]], "Invalid or duplicate source index.")
        require(type(row["sensor_id"]) is int and row["sensor_id"] == obj["sensor_id"] and
                type(row["location_id"]) is int and row["location_id"] == obj["location_id"] and
                row["source_system"] == "openaq" and
                row["source_file_path"] == str(r.raw_destination(root, v, obj)) and
                row["source_file_sha256"] == obj["original_sha256"], "Source lineage mismatch.")
        identity = hashlib.sha256(f"openaq:{obj['sensor_id']}:{obj['original_sha256']}:{ix}".encode()).hexdigest()
        require(row["source_record_id"] == identity and identity not in ids, "Source identity mismatch.")
        ids.add(identity)
        indices[obj["city_id"]].add(ix)
    require(all(indices[city] == set(range(obj["measurement_count"])) for city,obj in inventory.items()),
            "Incomplete source inventory.")
    return ids

def frame_inventory(frame, v):
    cols = ("city_id","sensor_id","location_id","source_system","source_file_path",
            "source_file_sha256","source_record_index","source_record_id")
    rows = frame.select(*cols).limit(v["plan"]["total_measurements"]+1).collect()
    return verify_inventory([x.asDict() for x in rows], r.VOLUME_ROOT, v)

def reference_statistics(rows, day):
    """Independent bounded reference for clipping, grid and weighted statistics.
    Spark timestamps are collected in UTC; naive values interpreted as UTC.
    """
    start = datetime.fromisoformat(day).replace(tzinfo=timezone.utc)
    end = start + timedelta(days=1)
    groups = {}
    def utc(t):
        require(isinstance(t, datetime), "Invalid reference timestamp.")
        return t.replace(tzinfo=timezone.utc) if t.tzinfo is None else t.astimezone(timezone.utc)
    require(0 < len(rows) <= 1000, "Reference row limit exceeded.")
    for row in rows:
        groups.setdefault(row["city_id"], []).append(row)
    result = {}
    for city, group in groups.items():
        intervals = []
        durations, offsets = set(), set()
        for row in group:
            a,b = utc(row["datetime_from_utc"]),utc(row["datetime_to_utc"])
            seconds = (b-a).total_seconds()
            value = row["value"]
            require(seconds in (900,3600) and seconds == row["duration_seconds"] and
                    type(value) in (float,int) and math.isfinite(value) and value >= 0,
                    "Invalid reference input.")
            durations.add(seconds)
            offsets.add((a-datetime(1970,1,1,tzinfo=timezone.utc)).total_seconds()%seconds)
            left,right = max(start,a),min(end,b)
            require(right > left, "No overlap with requested day.")
            intervals.append((left,right,Decimal(str(value))))
        require(len(durations)==len(offsets)==1, "Inconsistent interval grid.")
        intervals.sort()
        require(all(a[1] <= b[0] for a,b in zip(intervals,intervals[1:])), "Overlapping intervals.")
        coverage = sum(Decimal(str((b-a).total_seconds())) for a,b,_ in intervals)
        require(0 < coverage <= 86400, "Invalid coverage.")
        weighted = sum(Decimal(str((b-a).total_seconds()))*x for a,b,x in intervals)/coverage
        percent = coverage*100/Decimal(86400)
        def rounded(x): return float(x.quantize(Decimal("0.01"),rounding=ROUND_HALF_UP))
        interval = int(next(iter(durations)))
        result[city] = {"measurement_count":len(group),"average_pm25":rounded(weighted),
            "minimum_pm25":rounded(min(x for _,_,x in intervals)),
            "maximum_pm25":rounded(max(x for _,_,x in intervals)),
            "coverage_percent":rounded(percent),"expected_interval_seconds":interval,
            "expected_measurement_count":86400//interval,
            "missing_measurement_count":max(0,86400//interval-len(group)),
            "unexpected_interval_count":0,"unique_interval_count":len(group),
            "coverage_quality_status":"complete" if coverage==86400 else "high_coverage" if percent>=90
                 else "moderate_coverage" if percent>=75 else "low_coverage",
            "meets_minimum_coverage":percent>=75,"is_complete_day":coverage==86400}
    return result

def verify_gold_reference(reference, rows):
    require(len(rows)==len(reference), "Gold reference group count mismatch.")
    seen=set()
    for row in rows:
        city=row["city_id"]
        require(city in reference and city not in seen, "Gold reference city mismatch.")
        seen.add(city)
        for field, expected in reference[city].items():
            actual=row[field]
            if type(expected) is float:
                require(type(actual) in (float,int) and math.isfinite(actual) and
                        abs(actual-expected)<=0.000001, "Gold reference statistic mismatch.")
            else:
                require(type(actual) is type(expected) and actual==expected, "Gold reference field mismatch.")

def commit_stage(stage, context, incoming, historical, *, spark, dbutils, F, DeltaTable):
    """Exactly one insert-only MERGE; failure after marker always blocks replay."""
    gate(stage)
    v, record, bronze, silver, baseline, authorized_day = context
    require(r.utc_day()==authorized_day, "Authorization day changed.")
    authorize(v,stage,dbutils)
    root=r.VOLUME_ROOT
    target=TABLES[stage]
    key="measurement_id" if stage=="silver" else "daily_summary_id"
    date_col="measurement_date" if stage=="silver" else "measurement_date_utc"
    day=F.lit(v["plan"]["measurement_date_utc"]).cast("date")
    expected=expected_rows(v,stage)
    cap=MAX_MEASUREMENT_ROWS if stage=="silver" else MAX_SUMMARY_ROWS
    count=historical.count()
    require(0 <= count <= cap-expected, "Target row ceiling exceeded.")
    require(historical.filter(F.col(date_col)==day).limit(1).count()==0, "Target date already exists.")
    require(historical.filter(F.col(key).isNull()).limit(1).count()==0 and
            historical.select(key).distinct().count()==count, "Invalid historical identities.")
    require(incoming.count()==expected and incoming.select(key).distinct().count()==expected
            and incoming.filter(F.col(key).isNull()).limit(1).count()==0
            and incoming.filter(F.col(date_col).isNull() | (F.col(date_col)!=day)).limit(1).count()==0,
            "Incoming identity/date mismatch.")
    require(incoming.columns==historical.columns and incoming.dtypes==historical.dtypes,
            "Target schema mismatch.")
    require(incoming.select(key).join(historical.select(key),key,"inner").limit(1).count()==0,
            "Historical identity collision.")
    require(r.utc_day()==authorized_day, "Authorization day changed.")
    authorize(v,stage,dbutils)
    observed=verify_chain(root,v,_document(spark),stage)
    require(n.canonical(observed)==n.canonical((record,bronze,silver)), "Upstream evidence changed.")
    require(versions(spark)==baseline, "Delta versions changed before claim.")
    attempt=claim(root,v,record,stage,baseline[stage],silver or bronze)
    try:
        require(r.utc_day()==authorized_day, "Authorization day changed.")
        authorize(v,stage,dbutils)
        require(versions(spark)==baseline, "Delta versions changed after claim.")
        (DeltaTable.forName(spark,target).alias("target")
         .merge(incoming.alias("source"),f"target.{key} = source.{key}")
         .whenNotMatchedInsertAll().execute())
        h=history(spark,stage)
        check_history(h,completion_value(v,stage,attempt))
        persisted,new_count=snapshot(spark,stage,h["version"])
        batch=persisted.filter(F.col(date_col)==day)
        require(new_count==count+expected and persisted.select(key).distinct().count()==new_count
                and batch.count()==expected and historical.exceptAll(persisted).count()==0
                and incoming.exceptAll(batch).count()==0 and batch.exceptAll(incoming).count()==0,
                "Post-MERGE reconciliation failed.")
        final_versions={**baseline,stage:h["version"]}
        require(versions(spark)==final_versions, "Unexpected concurrent table modification.")
        require(r.utc_day()==authorized_day, "Authorization day changed.")
        authorize(v,stage,dbutils)
        require(n.canonical(verify_chain(root,v,_document(spark),stage))==
                n.canonical((record,bronze,silver)), "Upstream evidence changed after commit.")
        return finish(root,v,stage,attempt,history=h,reconciled=True)
    except BaseException:
        # No retry, cleanup, marker removal, or compensation.
        raise r.DailyRuntimeError("Downstream attempt unresolved; inspect evidence and Delta history. Do not retry.") from None
