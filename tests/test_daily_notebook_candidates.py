"""Offline tests. No credentials, Spark, boto3, or external requests."""
import copy
from datetime import datetime, timedelta, timezone
import gzip
import io
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch
import uuid

from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_ledger_store as s
from databricks_integration import notebook_payload as p
from databricks_integration import notebook_daily_runtime as r

def fixture():
    day = datetime.now(timezone.utc).date() - timedelta(days=1)
    while day.isoformat() in n.HISTORICAL_PILOT_DATES:
        day -= timedelta(days=1)
    day = day.isoformat()
    run = "20260101T000000000000Z_0123456789ab"
    objects, bodies = [], {}
    for i, city in enumerate(sorted(n.EXPECTED_CITIES), 1):
        raw = n.canonical({"meta":{"page":1,"found":i}, "results":[{"value":j} for j in range(i)]})
        zipped = gzip.compress(raw, mtime=0)
        key = f"raw/openaq/measurements/parameter=pm25/date={day}/city={city}/sensor_id={i}/run_id={run}/page_0001.json.gz"
        obj = dict(city_id=city,sensor_id=i,location_id=i+20,page_number=1,key=key,
                   measurement_count=i,original_size_bytes=len(raw),compressed_size_bytes=len(zipped),
                   original_sha256=n.sha256(raw),compressed_sha256=n.sha256(zipped))
        objects.append(obj)
        bodies[key] = zipped
    plan = dict(schema_version=1,plan_type="daily_ingestion_candidate",provider=n.EXPECTED_PROVIDER,
        endpoint=n.EXPECTED_ENDPOINT,region=n.EXPECTED_REGION,bucket=n.EXPECTED_BUCKET,
        extraction_run_id=run,live_run_id="20260101T000000000001Z_0123456789ab",
        measurement_date_utc=day,parameter=n.EXPECTED_PARAMETER,unit=n.EXPECTED_UNIT,date_scope=f"pm25:{day}",
        historical_pilot_date=False,registry_file_sha256={k:"a"*64 for k in n.EXPECTED_REGISTRY_FILES},
        total_measurements=sum(o["measurement_count"] for o in objects),
        total_original_bytes=sum(o["original_size_bytes"] for o in objects),
        total_compressed_bytes=sum(o["compressed_size_bytes"] for o in objects),
        max_upload_attempts=10,max_download_attempts=10,max_cloud_requests=20,
        max_upload_bytes=sum(o["compressed_size_bytes"] for o in objects),
        max_download_read_bytes=sum(o["compressed_size_bytes"] for o in objects)+10,
        hard_ceilings=n.expected_hard_ceilings(),allow_overwrite=False,allow_delete=False,
        allow_automatic_retry=False,execution_authorized=False,production_enabled=False,objects=objects)
    plan.update({k:"b"*64 for k in n.EXPECTED_LINEAGE_FIELDS})
    return params(plan), bodies

def params(plan):
    raw = n.canonical(plan)
    return {"measurement_date_utc":plan["measurement_date_utc"],"date_scope":plan["date_scope"],
            "plan_sha256":n.sha256(raw),"daily_ingestion_plan":raw.decode()}

class Backend:
    def __init__(self):
        self.row = s.build_control_row(l.empty_control_document(),write_id=uuid.uuid4().hex)
    def read_rows(self):
        return [copy.deepcopy(self.row)]
    def conditional_update(self, *, expected, replacement):
        if self.row != expected:
            raise RuntimeError("stale")
        self.row = copy.deepcopy(replacement)

class FakeClient:
    def __init__(self, validated, bodies, guard, fault=None):
        self.objects = {x["key"]: x for x in validated["plan"]["objects"]}
        self.bodies, self.guard, self.fault = bodies, guard, fault
        self.sends = 0
        self.closed = False
    def get_object(self, *, Bucket, Key):
        assert Bucket == n.EXPECTED_BUCKET
        request = SimpleNamespace(method="GET",url=self.guard.expected_url(Key))
        self.guard.check(request)
        self.sends += 1
        if self.fault == "duplicate":
            self.guard.check(request)
        obj = self.objects[Key]
        data = self.bodies[Key]
        if self.fault == "corrupt":
            data = bytes([data[0]^1])+data[1:]
        return {"Body":io.BytesIO(data),"ResponseMetadata":{"HTTPStatusCode":200},
                "ContentLength":len(data),"ContentType":"application/gzip",
                "Metadata":p.expected_object_metadata(obj)}
    def close(self):
        self.closed = True
        if self.fault == "close":
            raise RuntimeError("close failed")

class NoAccess:
    def __getattr__(self, name):
        raise AssertionError("External access prohibited")

class CandidatesTest(unittest.TestCase):
    def setUp(self):
        self.parameters,self.bodies = fixture()
        self.v = r.validate(self.parameters)
        self.backend = Backend()
        self.store = s.NotebookLedgerStore(self.backend)
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.clients = []

    def execute(self, fault=None, authorize=lambda:None):
        def make(guard):
            client = FakeClient(self.v,self.bodies,guard,fault)
            self.clients.append(client)
            return client
        return r._run_ingestion(self.parameters,store=self.store,root=self.root,
                               make_client=make,check_authorized=authorize)

    def test_disabled_ingestion_no_access(self):
        with self.assertRaisesRegex(r.DailyRuntimeError,"disabled"):
            r.execute_live_ingestion(self.parameters,spark=NoAccess(),dbutils=NoAccess())

    def test_disabled_bronze_no_access(self):
        with self.assertRaisesRegex(r.DailyRuntimeError,"disabled"):
            r.load_live_bronze_inputs(self.parameters,spark=NoAccess(),dbutils=NoAccess())

    def test_independent_approval(self):
        for stage in r.APPROVAL_KEYS:
            r.check_approval(self.v,stage,r.approval_value(self.v,stage))
            for bad in ("", self.parameters["plan_sha256"], True,
                        r.approval_value(self.v,"bronze" if stage=="ingestion" else "ingestion")):
                with self.subTest(stage=stage,bad=bad), self.assertRaises(r.DailyRuntimeError):
                    r.check_approval(self.v,stage,bad)
            with patch.object(r,"utc_day",return_value="2000-01-01"):
                stale = r.approval_value(self.v,stage)
            with self.assertRaises(r.DailyRuntimeError):
                r.check_approval(self.v,stage,stale)

    def test_approval_rejected_before_reservation(self):
        def deny(): raise PermissionError("not approved")
        with self.assertRaises(PermissionError):
            self.execute(authorize=deny)
        self.assertEqual(self.store.read()[1]["revision"],0)
        self.assertFalse(self.clients)

    def test_budget_includes_probe(self):
        candidate = l.build_reservation(self.parameters)
        self.assertEqual(candidate["resources"]["decompressed_bytes"],self.v["plan"]["total_original_bytes"]+10)
        self.assertEqual(candidate["resources"]["read_bytes"],self.v["plan"]["total_compressed_bytes"]+10)
        self.assertEqual(candidate["resources"]["download_attempts"],10)

    def test_full_ceiling_rejected(self):
        plan=copy.deepcopy(self.v["plan"])
        for obj in plan["objects"]: obj["original_size_bytes"]=n.MAX_RAW_PER_OBJECT
        plan["total_original_bytes"]=n.MAX_RAW_TOTAL
        with self.assertRaises(n.NotebookParameterError): r.validate(params(plan))

    def test_success_and_bronze_handoff(self):
        result=self.execute()
        row,document=self.store.read()
        record,inputs=r.bronze_inputs(self.v,document,self.root)
        self.assertEqual(record["execution_id"],result["execution_id"])
        self.assertEqual(document["revision"],13)
        self.assertEqual(len(inputs),10)
        self.assertEqual(sum(len(x["payload"]["results"]) for x in inputs),55)
        self.assertEqual(self.clients[0].sends,10)
        self.assertTrue(self.clients[0].closed)
        self.assertEqual(row["document_sha256"],n.sha256(row["document_json"].encode()))
        self.assertFalse((self.root/"multicity").exists())

    def test_replay_no_new_client(self):
        self.execute()
        with self.assertRaises(r.DailyRuntimeError): self.execute()
        self.assertEqual(len(self.clients),1)

    def test_corrupt_payload_no_resume(self):
        with self.assertRaises(r.DailyRuntimeError): self.execute("corrupt")
        self.assertEqual(self.clients[0].sends,1)
        self.assertEqual(self.store.read()[1]["records"][0]["status"],"UNCERTAIN")
        with self.assertRaises(r.DailyRuntimeError): self.execute()
        self.assertEqual(len(self.clients),1)

    def test_duplicate_send_stopped(self):
        with self.assertRaises(r.DailyRuntimeError): self.execute("duplicate")
        self.assertEqual(self.clients[0].sends,1)
        self.assertEqual(self.store.read()[1]["records"][0]["status"],"UNCERTAIN")

    def test_close_failure_blocks_bronze(self):
        with self.assertRaises(r.DailyRuntimeError): self.execute("close")
        with self.assertRaises(r.DailyRuntimeError): r.bronze_inputs(self.v,self.store.read()[1],self.root)
        self.assertEqual(self.store.read()[1]["records"][0]["status"],"UNCERTAIN")

    def test_raw_tampering_blocks_bronze(self):
        self.execute()
        dest=r.raw_destination(self.root,self.v,self.v["plan"]["objects"][0])
        dest.write_bytes(b"changed")
        with self.assertRaises(p.NotebookPayloadError): r.bronze_inputs(self.v,self.store.read()[1],self.root)

    def test_exclusive_creation(self):
        self.execute()
        obj=self.v["plan"]["objects"][0]
        raw=gzip.decompress(self.bodies[obj["key"]])
        with self.assertRaises(FileExistsError): r.persist_raw(self.root,self.v,obj,raw)
        self.assertEqual(r.raw_destination(self.root,self.v,obj).read_bytes(),raw)

    def test_mismatched_completed_plan_blocked(self):
        self.execute()
        plan=copy.deepcopy(self.v["plan"])
        plan["live_manifest_sha256"]="c"*64
        with self.assertRaises(r.DailyRuntimeError):
            r.bronze_inputs(r.validate(params(plan)),self.store.read()[1],self.root)

    def test_missing_or_incomplete_ledger(self):
        with self.assertRaises(r.DailyRuntimeError): r.bronze_inputs(self.v,self.store.read()[1],self.root)
        self.store.reserve(self.parameters)
        with self.assertRaises(r.DailyRuntimeError): r.bronze_inputs(self.v,self.store.read()[1],self.root)

    def test_preexisting_directory_stops_before_reservation(self):
        r.batch_directory(self.root,self.v).mkdir(parents=True)
        with self.assertRaises(r.DailyRuntimeError): self.execute()
        self.assertEqual(self.store.read()[1]["revision"],0)
        self.assertFalse(self.clients)

    def test_legacy_ledger_protected(self):
        self.assertNotEqual(s.CONTROL_TABLE,l.HISTORICAL_LEDGER_TABLE)
        self.assertEqual(r.VOLUME_ROOT,Path("/Volumes/air_quality/bronze/raw_files"))
        self.assertFalse(r.LIVE_INGESTION_READY)
        self.assertFalse(r.LIVE_BRONZE_READY)

    def test_bronze_attempt_marker_no_replay(self):
        self.execute()
        record = r.completed_record(self.v,self.store.read()[1])
        attempt = r.claim_bronze_attempt(self.root,self.v,record,before_version=7)
        with self.assertRaises(FileExistsError):
            r.claim_bronze_attempt(self.root,self.v,record,before_version=7)
        completion = r.record_bronze_completion(self.root,self.v,attempt,after_version=8,inserted_rows=55)
        self.assertEqual(completion["status"],"COMPLETED")
        with self.assertRaises(FileExistsError):
            r.record_bronze_completion(self.root,self.v,attempt,after_version=8,inserted_rows=55)

    def test_bronze_mismatched_completion_never_written(self):
        self.execute()
        record = r.completed_record(self.v,self.store.read()[1])
        attempt = r.claim_bronze_attempt(self.root,self.v,record,before_version=7)
        with self.assertRaises(r.DailyRuntimeError):
            r.record_bronze_completion(self.root,self.v,attempt,after_version=9,inserted_rows=55)
        self.assertFalse(r.bronze_attempt_path(self.root,self.v).with_name("_bronze_completed.json").exists())

    def test_daily_budget_blocks_second_scope(self):
        self.execute()
        plan = copy.deepcopy(self.v["plan"])
        day = datetime.fromisoformat(plan["measurement_date_utc"]).date() - timedelta(days=1)
        while day.isoformat() in n.HISTORICAL_PILOT_DATES:
            day -= timedelta(days=1)
        previous = plan["measurement_date_utc"]
        next_day = day.isoformat()
        old_run = plan["extraction_run_id"]
        plan["measurement_date_utc"] = next_day
        plan["date_scope"] = "pm25:" + next_day
        plan["extraction_run_id"] = old_run[:-1] + "c"
        plan["live_run_id"] = plan["live_run_id"][:-1] + "c"
        for obj in plan["objects"]:
            obj["key"] = obj["key"].replace("date="+previous, "date="+next_day).replace(old_run, plan["extraction_run_id"])
        with self.assertRaisesRegex(l.NotebookLedgerError, "Daily resource budget"):
            self.store.reserve(params(plan))

    def test_unknown_cas_outcome_no_client(self):
        def fail(*, expected, replacement):
            self.backend.row = copy.deepcopy(replacement)
            raise RuntimeError("ambiguous response")
        self.backend.conditional_update = fail
        with self.assertRaises(r.DailyRuntimeError):
            self.execute()
        self.assertFalse(self.clients)
        self.assertEqual(self.store.read()[1]["records"][0]["status"], "RESERVED")

    def test_live_gate_requires_all_switches(self):
        with patch.object(r, "LIVE_INGESTION_READY", True):
            with self.assertRaisesRegex(r.DailyRuntimeError, "disabled"):
                r.execute_live_ingestion(self.parameters, spark=NoAccess(), dbutils=NoAccess())

    def test_notebook_entrypoints_block_before_spark(self):
        import sys
        class Widgets:
            def text(self, name, default): pass
            def get(self, name): return self.parameters[name]
        widgets = Widgets()
        widgets.parameters = self.parameters
        notebook_dir = Path(__file__).resolve().parents[1] / "notebooks"
        files = [notebook_dir / name for name in (
            "05_dynamic_supabase_ingestion_candidate.ipynb",
            "06_dynamic_bronze_processing_candidate.ipynb",
        )]
        self.assertTrue(all(file.is_file() for file in files))
        import contextlib
        for file in files:
            nb = json.loads(file.read_text())
            code = "\n".join("".join(c["source"]) for c in nb["cells"] if c["cell_type"] == "code")
            with self.subTest(file=file.name), contextlib.redirect_stdout(io.StringIO()), patch.object(sys, "path", list(sys.path)):
                with self.assertRaisesRegex(r.DailyRuntimeError, "disabled"):
                    exec(compile(code, file.name, "exec"), {"dbutils":SimpleNamespace(widgets=widgets, secrets=NoAccess()),"spark":NoAccess()})

    def test_tampered_parameters_rejected(self):
        bad=dict(self.parameters,plan_sha256="f"*64)
        with self.assertRaises(n.NotebookParameterError): r.validate(bad)

if __name__ == "__main__":
    unittest.main()
