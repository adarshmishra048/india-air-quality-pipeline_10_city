"""Candidate daily ingestion/bronze contract. Live switches deliberately disabled."""
from datetime import datetime, timezone
from pathlib import Path
import hmac
import json

from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_ledger_store as s
from databricks_integration import notebook_request_guard as g
from databricks_integration import notebook_payload as p
from databricks_integration import notebook_execution as e

LIVE_INGESTION_READY = False
LIVE_BRONZE_READY = False
VOLUME_ROOT = Path("/Volumes/air_quality/bronze/raw_files")
SECRET_SCOPE = "air-quality-pipeline"
APPROVAL_SCOPE = "air-quality-pipeline-approvals"
APPROVAL_KEYS = {
    "ingestion": "daily-notebook-ingestion-approval",
    "bronze": "daily-notebook-bronze-approval",
}
BRONZE_TABLE = "air_quality.bronze.raw_measurements"

class DailyRuntimeError(RuntimeError):
    pass

def require(condition, message):
    if not condition:
        raise DailyRuntimeError(message)

def utc_day():
    return datetime.now(timezone.utc).date().isoformat()

def validate(parameters):
    validated = n.validate_daily_notebook_request(parameters)
    require(validated["budget"]["notebook_download_budget"]["max_decompressed_bytes"]
            == validated["plan"]["total_original_bytes"] + n.MAX_OBJECTS,
            "Decompression probe reservation missing; deploy patched validator.")
    return validated

def approval_value(validated, stage):
    """Expected operator-set secret value; not a widget or authorization flag."""
    require(stage in APPROVAL_KEYS, "Unknown approval stage.")
    return "|".join(("v1", stage, utc_day(), validated["date_scope"],
                     validated["plan_sha256"]))

def check_approval(validated, stage, trusted_value):
    expected = approval_value(validated, stage)
    require(type(trusted_value) is str and
            hmac.compare_digest(trusted_value.encode("utf-8"), expected.encode("utf-8")),
            "Independent daily approval missing or mismatched.")

def _trusted_approval(dbutils, validated, stage):
    try:
        if n.approvals.verify_stage(validated, stage):
            return
    except n.approvals.ApprovalError:
        raise DailyRuntimeError("Signed stage approval rejected.") from None
    try:
        value = dbutils.secrets.get(scope=APPROVAL_SCOPE, key=APPROVAL_KEYS[stage])
    except Exception:
        raise DailyRuntimeError("Independent daily approval unavailable.") from None
    check_approval(validated, stage, value)

def batch_directory(root, validated):
    plan = validated["plan"]
    # All components come from the strict plan validator.
    return Path(root) / "daily" / "pm25" / ("date=" + plan["measurement_date_utc"]) / (
        "run_id=" + plan["extraction_run_id"])

def _safe_path(path):
    require(not any(x.is_symlink() for x in (path, *path.parents)),
            "Symlink path prohibited.")

def raw_destination(root, validated, obj):
    require(obj in validated["plan"]["objects"], "Unplanned object.")
    path = (batch_directory(root, validated) / obj["city_id"] /
            f"sensor_{obj['sensor_id']}" / f"page_{obj['page_number']:04d}.json")
    _safe_path(path)
    return path

def read_raw(path, obj):
    _safe_path(path)
    require(path.is_file(), "Expected raw file missing.")
    with path.open("rb") as stream:
        raw = p.read_bounded_stream(stream, obj["original_size_bytes"],
                                    maximum_size=n.MAX_RAW_PER_OBJECT)
    require(n.sha256(raw) == obj["original_sha256"], "Raw checksum mismatch.")
    payload = json.loads(raw.decode("utf-8"), object_pairs_hook=n.reject_duplicate_keys,
                         parse_constant=n.reject_json_constant)
    n.canonical(payload)
    require(type(payload) is dict and type(payload.get("results")) is list and
            len(payload["results"]) == obj["measurement_count"] and
            all(type(item) is dict for item in payload["results"]), "Raw results mismatch.")
    meta = payload.get("meta")
    require(type(meta) is dict and type(meta.get("page")) is int and
            meta["page"] == obj["page_number"] and type(meta.get("found")) is int and
            meta["found"] == obj["measurement_count"], "Raw metadata mismatch.")
    return payload

def persist_raw(root, validated, obj, original):
    require(type(original) is bytes and len(original) == obj["original_size_bytes"]
            and n.sha256(original) == obj["original_sha256"], "Unverified raw bytes.")
    path = raw_destination(root, validated, obj)
    path.parent.mkdir(parents=True, exist_ok=True)
    _safe_path(path)
    with path.open("xb") as stream:
        require(stream.write(original) == len(original), "Incomplete file write.")
    read_raw(path, obj)
    return path

def completed_record(validated, document):
    document = l.validate_control_document(document)
    records = document["records"]
    require(not any(r["status"] in l.BLOCKING_STATES for r in records),
            "Unresolved download ledger; manual review required.")
    matches = [r for r in records if r["date_scope"] == validated["date_scope"]]
    require(len(matches) == 1, "No unique daily record.")
    r = matches[0]
    plan = validated["plan"]
    budget = validated["budget"]["notebook_download_budget"]
    require(r["status"] == "COMPLETED" and r["failure_code"] is None and
            r["plan_sha256"] == validated["plan_sha256"] and
            r["measurement_date_utc"] == plan["measurement_date_utc"] and
            r["extraction_run_id"] == plan["extraction_run_id"] and
            r["live_run_id"] == plan["live_run_id"] and
            r["verified_objects"] == r["expected_objects"] == n.MAX_OBJECTS and
            r["verified_measurements"] == r["expected_measurements"] == plan["total_measurements"] and
            r["resources"] == {"batches": 1, "download_attempts": n.MAX_OBJECTS,
                "read_bytes": budget["max_download_read_bytes"],
                "decompressed_bytes": budget["max_decompressed_bytes"]},
            "Completed ledger does not match approved plan.")
    return r

def bronze_inputs(validated, document, root):
    record = completed_record(validated, document)
    from databricks_integration import notebook_medallion_runtime as m

    m.verify_completed_batches(root, document, active_scope=validated["date_scope"])
    inputs = []
    for obj in validated["plan"]["objects"]:
        path = raw_destination(root, validated, obj)
        inputs.append({"inventory": obj, "source_file_path": str(path),
                       "payload": read_raw(path, obj)})
    require(sum(len(i["payload"]["results"]) for i in inputs)
            == validated["plan"]["total_measurements"], "Input total mismatch.")
    return record, inputs

def _run_ingestion(parameters, *, store, root, make_client, check_authorized):
    """Internal lifecycle; production entry supplies fixed adapters only.
    Offline tests use local directories, fake client and in-memory CAS.
    """
    v = validate(parameters)
    plan = v["plan"]
    day = utc_day()
    guard = g.DownloadRequestGuard(parameters, reservation_date=day)
    directory = batch_directory(root, v)
    _safe_path(directory)
    require(Path(root).is_dir(), "Raw volume unavailable.")
    require(not directory.exists(), "Existing batch directory; no resume.")
    check_authorized()
    execution_id = None
    client = None
    count = measurements = 0
    def verify(status):
        require(utc_day() == day, "UTC day changed.")
        return e.verify_execution_record(store, execution_id=execution_id,
            plan_sha256=v["plan_sha256"], expected_status=status,
            verified_objects=count, verified_measurements=measurements)
    def transition(status, **kwargs):
        result = store.transition(execution_id=execution_id, target_status=status, **kwargs)
        require(result["persistence_confirmed"] is True, "Transition unconfirmed.")
    try:
        reservation = store.reserve(parameters, history_root=root)
        require(reservation["persistence_confirmed"] is True, "Reservation unconfirmed.")
        execution_id = reservation["execution_id"]
        verify("RESERVED")
        directory.mkdir(parents=True, exist_ok=False)
        transition("DOWNLOADING")
        verify("DOWNLOADING")
        check_authorized()
        client = make_client(guard)
        for obj in plan["objects"]:
            verify("DOWNLOADING")
            check_authorized()
            guard.arm(obj["key"])
            response = client.get_object(Bucket=n.EXPECTED_BUCKET, Key=obj["key"])
            original = p.verify_download_response(response, obj)
            guard.require_single_send()
            verify("DOWNLOADING")
            persist_raw(root, v, obj, original)
            guard.confirm_verified_object(obj["key"])
            count += 1
            measurements += obj["measurement_count"]
            transition("DOWNLOADING", verified_objects=count, verified_measurements=measurements)
        guard.require_complete()
        client.close()
        client = None
        verify("DOWNLOADING")
        check_authorized()
        for obj in plan["objects"]:
            read_raw(raw_destination(root, v, obj), obj)
        require(count == n.MAX_OBJECTS and measurements == plan["total_measurements"],
                "Incomplete batch.")
        require(utc_day() == day, "UTC day changed.")
        transition("COMPLETED", verified_objects=count, verified_measurements=measurements)
        _, document = store.read()
        record = completed_record(v, document)
        require(record["execution_id"] == execution_id, "Completion owner mismatch.")
        return {"status": "COMPLETED", "execution_id": execution_id,
                "date_scope": v["date_scope"], "plan_sha256": v["plan_sha256"],
                "verified_objects": count, "verified_measurements": measurements,
                "automatic_retry_enabled": False, "automatic_resume_enabled": False}
    except BaseException as error:
        guard.abort()
        if client is not None:
            try:
                client.close()
            except BaseException:
                pass
        if execution_id is not None:
            e.preserve_uncertain(store, execution_id=execution_id, plan_sha256=v["plan_sha256"])
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise KeyboardInterrupt("Interrupted; inspect ledger, do not retry.") from None
        raise DailyRuntimeError("Daily ingestion stopped; inspect ledger and files; do not retry.") from None

def _sdk_client(dbutils, guard):
    import boto3
    from botocore.config import Config
    client = boto3.client("s3", endpoint_url=n.EXPECTED_ENDPOINT, region_name=n.EXPECTED_REGION,
        aws_access_key_id=dbutils.secrets.get(scope=SECRET_SCOPE, key="supabase-access-key-id"),
        aws_secret_access_key=dbutils.secrets.get(scope=SECRET_SCOPE, key="supabase-secret-access-key"),
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"total_max_attempts": 1, "mode": "standard"},
                      connect_timeout=10, read_timeout=15,
                      max_pool_connections=1))
    try:
        client.meta.events.register_first("before-send.s3", guard.check)
    except BaseException:
        client.close()
        raise
    return client

def _ingestion_gate():
    require(LIVE_INGESTION_READY is True and l.LIVE_LEDGER_READY is True and
            s.LIVE_STORE_READY is True and g.LIVE_DOWNLOAD_READY is True,
            "Live ingestion disabled; deployment review required.")
    # Offline coordinator must never be repurposed.
    require(e.LIVE_EXECUTION_READY is False, "Offline coordinator interlock changed.")

def execute_live_ingestion(parameters, *, spark, dbutils):
    _ingestion_gate()
    v = validate(parameters)
    def authorize():
        _ingestion_gate()
        _trusted_approval(dbutils, v, "ingestion")
    authorize()
    store = s.NotebookLedgerStore(s.DeltaControlBackend(spark))
    return _run_ingestion(parameters, store=store, root=VOLUME_ROOT,
                          make_client=lambda guard: _sdk_client(dbutils, guard),
                          check_authorized=authorize)

def authorize_bronze(parameters, *, dbutils):
    require(LIVE_BRONZE_READY is True and s.LIVE_STORE_READY is True and
            l.LIVE_LEDGER_READY is True, "Live Bronze disabled; deployment review required.")
    v = validate(parameters)
    _trusted_approval(dbutils, v, "bronze")
    return v

def load_live_bronze_inputs(parameters, *, spark, dbutils):
    v = authorize_bronze(parameters, dbutils=dbutils)
    store = s.NotebookLedgerStore(s.DeltaControlBackend(spark))
    _, document = store.read()
    return bronze_inputs(v, document, VOLUME_ROOT)


def _write_evidence(path, evidence):
    _safe_path(path)
    raw = n.canonical(evidence)
    require(len(raw) <= 4096, "Bronze evidence exceeds byte limit.")
    with path.open("xb") as stream:
        require(stream.write(raw) == len(raw), "Incomplete Bronze evidence write.")
    with path.open("rb") as stream:
        observed = stream.read(len(raw) + 1)
    require(observed == raw, "Bronze evidence readback mismatch.")


def bronze_attempt_path(root, validated):
    path = batch_directory(root, validated) / "_bronze_attempt.json"
    _safe_path(path)
    return path


def claim_bronze_attempt(root, validated, record, *, before_version):
    """Exclusive attempt evidence. Any existing/partial file blocks a new attempt."""
    require(type(before_version) is int and before_version >= 0, "Invalid Bronze version.")
    require(record["status"] == "COMPLETED" and
            record["plan_sha256"] == validated["plan_sha256"] and
            record["date_scope"] == validated["date_scope"], "Invalid ingestion evidence.")
    evidence = {"schema_version": 1, "status": "ATTEMPT_RESERVED",
                "execution_id": record["execution_id"], "date_scope": validated["date_scope"],
                "plan_sha256": validated["plan_sha256"], "before_version": before_version,
                "automatic_retry_enabled": False, "automatic_resume_enabled": False}
    _write_evidence(bronze_attempt_path(root, validated), evidence)
    return evidence


def record_bronze_completion(root, validated, attempt, *, after_version, inserted_rows):
    require(type(after_version) is int and after_version == attempt["before_version"] + 1 and
            type(inserted_rows) is int and inserted_rows == validated["plan"]["total_measurements"] and
            attempt["status"] == "ATTEMPT_RESERVED" and
            attempt["plan_sha256"] == validated["plan_sha256"] and
            attempt["date_scope"] == validated["date_scope"], "Invalid Bronze completion evidence.")
    path = bronze_attempt_path(root, validated)
    raw = n.canonical(attempt)
    with path.open("rb") as stream:
        require(stream.read(len(raw)+1) == raw, "Bronze attempt evidence changed.")
    result = {**attempt, "status": "COMPLETED", "after_version": after_version,
              "inserted_rows": inserted_rows, "updated_rows": 0, "deleted_rows": 0}
    _write_evidence(path.with_name("_bronze_completed.json"), result)
    return result
