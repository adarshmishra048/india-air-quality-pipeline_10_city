"""Offline, temporary-directory tests for the narrow manual recovery path."""
import ast
import copy
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch, Mock

import pipeline_manual_recovery as r
from pipeline_recovery import (
    ensure_no_unresolved_runs, ensure_no_unresolved_extractions, PipelineRecoveryError,
)
from openaq_request_ledger import OpenAQRequestLedger
from openaq_request_budget import RequestAuthorizationError
from pipeline_lock import acquire_pipeline_lock

DAY = "2026-12-29"
ID = "20261230T130958797445Z_af467f11ad6b"
REF = "20261230T130958799828Z_2aa15aca534e"
START = "2026-12-30T13:09:58.797515+00:00"
END = "2026-12-30T13:09:58.800873+00:00"
S = "2026-12-30T13:09:58.798383+00:00"
T = "2026-12-30T13:09:58.800228+00:00"


class RecoveryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.meta = self.root / "data/metadata"
        self.daily = self.meta / "daily_pipeline_runs"
        self.live = self.meta / "live_pipeline_runs"
        self.refresh = self.meta / "pilot_metadata_refresh_runs"
        self.extract = self.meta / "extraction_manifests"
        for p in (self.daily, self.live, self.refresh, self.extract):
            p.mkdir(parents=True)
        self.db = self.meta / "openaq_request_ledger/usage.sqlite3"
        OpenAQRequestLedger.initialize(self.db)
        self.reserve("2026-12-29T12:00:00+00:00")
        self.path = self.daily / (ID + ".json")
        self.report = self.refresh / (REF + ".json")
        self.m = dict(run_id=ID, date_utc=DAY, status="failed",
            execution_mode="daily_development", production_approved=False,
            parameter="pm25", unit="µg/m³", planned_sensors=10,
            minimum_coverage_percentage=75.0, source_registry="/example/registry",
            started_at=START, completed_at=END, metadata_refresh_api_requests=0,
            extraction_api_requests=0, api_requests_made=0,
            request_budget_protected=True, persistent_accounting_enabled=True,
            request_budget_reconciled=False,
            error=dict(type="RuntimeError", message=r.ERROR),
            stages=dict(metadata_refresh=dict(status="failed", started_at=S, completed_at=T),
                        live_pipeline=dict(status="pending", started_at=None, completed_at=None),
                        artifact_validation=dict(status="pending", started_at=None, completed_at=None)),
            request_budget_usage=dict(before=r.budget(True), after=r.budget(False),
                        metadata_requests_consumed=0, measurement_requests_consumed=0,
                        total_requests_consumed=0),
            cumulative_request_budget_usage=dict(
                before=r.cumulative("2026-12-30","2026-12",0,1,True),
                after=r.cumulative("2026-12-30","2026-12",0,1,False), inspection_error=None))
        self.m.update({k:None for k in ("refreshed_registry","metadata_refresh_run_id",
                       "live_run_manifest","live_run_id","silver_file","gold_file","summary")})
        self.f = dict(run_id=REF, source_registry="/example/registry",
                       started_at="2026-12-30T13:09:58.799921+00:00",
                       completed_at="2026-12-30T13:09:58.799959+00:00",
                       status="failed", locations=[], output_registry=None,
                       production_approved=False, request_budget_protected=True,
                       request_budget_usage=dict(before=r.budget(True), after=r.budget(True),
                           metadata_requests_consumed=0,total_requests_consumed=0),
                       request_budget_reconciled=True, recorded_api_attempts=0, error=r.ERROR)
        self.write(self.path,self.m)
        self.write(self.report,self.f)
        self.down = patch.object(r, "_downstream_empty")
        self.down.start()
        self.addCleanup(self.down.stop)

    def write(self,path,obj):
        path.write_text(json.dumps(obj),encoding="utf-8")

    def reserve(self, stamp):
        parsed=datetime.fromisoformat(stamp)
        ledger=OpenAQRequestLedger(self.db,authorized=True)
        with patch.object(ledger,"_utc_now",return_value=parsed):
            # _current_period is a classmethod, so patch class clock.
            with patch.object(OpenAQRequestLedger,"_utc_now",return_value=parsed):
                ledger.reserve("metadata")

    def guard(self):
        return ensure_no_unresolved_runs(DAY,live_run_dir=self.live,daily_run_dir=self.daily)

    def preview(self):
        return r.eligibility(self.path)

    def approval_args(self):
        e=self.preview()
        return dict(expected_daily_sha256=e["daily_manifest_sha256"],
                    expected_refresh_sha256=e["refresh_report_sha256"],
                    expected_history_sha256=e["historical_request_evidence"]["prefix_sha256"],
                    approval=r.APPROVAL)

    def approve(self):
        return r.approve(self.path,**self.approval_args())

    def original_hashes(self):
        return [hashlib.sha256(p.read_bytes()).hexdigest() for p in (self.path,self.report,self.db)]

    def test_read_only_preview_and_block_without_approval(self):
        before=self.original_hashes()
        e=self.preview()
        self.assertEqual(e["historical_request_evidence"]["monthly_reserved"],1)
        self.assertEqual(before,self.original_hashes())
        self.assertFalse(r.receipt_path(self.path).exists())
        with self.assertRaises(PipelineRecoveryError): self.guard()

    def test_approval_preserves_evidence_and_resolves_only_failed_run(self):
        before=self.original_hashes()
        receipt=self.approve()
        self.assertEqual(before,self.original_hashes())
        self.assertFalse(receipt["execution_authorized"])
        self.assertFalse(receipt["automatic_retry_enabled"])
        self.assertFalse(receipt["automatic_resume_enabled"])
        self.assertEqual(self.guard()["reconciled_count"],1)
        self.assertEqual(r.receipt_path(self.path).stat().st_mode & 0o777,0o600)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_wrong_approval(self):
        args=self.approval_args()
        args["approval"]="yes"
        with self.assertRaises(PipelineRecoveryError): r.approve(self.path,**args)
        self.assertFalse(r.receipt_path(self.path).exists())

    def test_wrong_hash_each(self):
        for key in ("expected_daily_sha256","expected_refresh_sha256","expected_history_sha256"):
            with self.subTest(key=key):
                args=self.approval_args(); args[key]="0"*64
                with self.assertRaises(PipelineRecoveryError): r.approve(self.path,**args)
                self.assertFalse(r.receipt_path(self.path).exists())

    def test_reservation_in_interval_and_boundaries(self):
        for stamp in (START,S,END):
            with self.subTest(stamp=stamp):
                self.reserve(stamp)
                with self.assertRaisesRegex(PipelineRecoveryError,"within failed-run"):
                    self.preview()

    def test_historical_usage_mismatch(self):
        self.reserve("2026-12-30T01:00:00+00:00")
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_future_reservations_do_not_invalidate_receipt(self):
        self.approve()
        self.reserve("2026-12-30T14:00:00+00:00")
        self.assertEqual(self.guard()["reconciled_count"],1)

    def test_backdated_reservation_invalidates_receipt(self):
        self.approve()
        self.reserve("2026-12-29T13:00:00+00:00")
        with self.assertRaises(PipelineRecoveryError): self.guard()

    def test_daily_negative_fields(self):
        mutations={"api_requests_made":1,"metadata_refresh_api_requests":True,
                   "request_budget_reconciled":True,"persistent_accounting_enabled":False,
                   "live_run_id":"unexpected","status":"interrupted","production_approved":True,
                   "error":{"type":"RuntimeError","message":"timeout"},
                   "completed_at":"2026-12-31T00:00:00+00:00","planned_sensors":9}
        for key,value in mutations.items():
            with self.subTest(key=key):
                m=copy.deepcopy(self.m); m[key]=value; self.write(self.path,m)
                with self.assertRaises(PipelineRecoveryError): self.preview()
        self.write(self.path,self.m)

    def test_refresh_negative_fields(self):
        mutations={"recorded_api_attempts":1,"locations":[{}],"output_registry":"new",
                   "request_budget_reconciled":False,"source_registry":"different",
                   "error":"timeout","production_approved":True,"status":"success"}
        for key,value in mutations.items():
            with self.subTest(key=key):
                f=copy.deepcopy(self.f); f[key]=value; self.write(self.report,f)
                with self.assertRaises(PipelineRecoveryError): self.preview()
        self.write(self.report,self.f)

    def test_nested_budget_mismatch(self):
        self.m["request_budget_usage"]["after"]["metadata_reserved"]=1
        self.write(self.path,self.m)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_missing_field_not_equivalent_to_null(self):
        del self.m["live_run_id"]; self.write(self.path,self.m)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_missing_or_ambiguous_refresh(self):
        self.report.unlink()
        with self.assertRaises(PipelineRecoveryError): self.preview()
        self.write(self.report,self.f)
        self.write(self.refresh/"other.json",self.f)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_receipt_tamper(self):
        self.approve()
        p=r.receipt_path(self.path)
        receipt=json.loads(p.read_text()); receipt["execution_authorized"]=True
        self.write(p,receipt)
        with self.assertRaises(PipelineRecoveryError): self.guard()

    def test_original_tamper_after_approval(self):
        self.approve()
        self.path.write_bytes(self.path.read_bytes()+b" ")
        with self.assertRaises(PipelineRecoveryError): self.guard()

    def test_refresh_tamper_after_approval(self):
        self.approve()
        self.report.write_bytes(self.report.read_bytes()+b" ")
        with self.assertRaises(PipelineRecoveryError): self.guard()

    def test_other_failed_run_never_hidden(self):
        self.approve()
        m=copy.deepcopy(self.m); m["run_id"]="other"
        self.write(self.daily/"other.json",m)
        with self.assertRaises(PipelineRecoveryError): self.guard()

    def test_existing_extraction_blocks_approval_and_later_extraction_guard(self):
        manifest={"run_id":"orphan","total_sensors":1,"extractions":[
            {"parameter":"pm25","datetime_from":"2026-12-29T00:00:00Z",
             "datetime_to":"2026-12-30T00:00:00Z"}]}
        p=self.extract/"orphan.json"; self.write(p,manifest)
        with self.assertRaises(PipelineRecoveryError): self.preview()
        p.unlink(); self.approve(); self.write(p,manifest)
        self.assertEqual(self.guard()["reconciled_count"],1)
        with self.assertRaises(PipelineRecoveryError):
            ensure_no_unresolved_extractions(DAY,extraction_dir=self.extract)

    def test_other_run_before_approval(self):
        m=copy.deepcopy(self.m); m["run_id"]="another"
        self.write(self.live/"another.json",m)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_artifact_blocks_approval(self):
        p=self.meta.parent/"unexpected"/REF; p.mkdir(parents=True)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_downstream_failure_blocks_approval(self):
        with patch.object(r,"_downstream_empty",side_effect=PipelineRecoveryError("registered")):
            with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_missing_ledger(self):
        self.db.unlink()
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_schema_damage(self):
        with sqlite3.connect(self.db) as db: db.execute("DROP TRIGGER prevent_reservation_update")
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_symlink_receipt_directory(self):
        dest=self.root/"elsewhere"; dest.mkdir()
        (self.daily/r.RECEIPT_DIR).symlink_to(dest,target_is_directory=True)
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_exclusive_lock(self):
        args=self.approval_args()
        with acquire_pipeline_lock(self.meta/"pipeline_locks/daily_pipeline.lock"):
            with self.assertRaises(RuntimeError): r.approve(self.path,**args)
        self.assertFalse(r.receipt_path(self.path).exists())

    def test_preserved_receipt_does_not_bypass_successful_run_validation(self):
        self.approve()
        self.write(self.live/"success.json", {"run_id":"success","date_utc":DAY,"status":"success"})
        report=self.guard()
        self.assertEqual(report["successful_count"],1)
        self.assertEqual(report["reconciled_count"],1)

    def test_wrong_live_directory_rejected(self):
        self.approve()
        alternate=self.root/"other"; alternate.mkdir()
        with self.assertRaises(PipelineRecoveryError):
            ensure_no_unresolved_runs(DAY,live_run_dir=alternate,daily_run_dir=self.daily)

    def test_receipt_is_not_overwritten(self):
        args=self.approval_args()
        r.approve(self.path,**args)
        original=r.receipt_path(self.path).read_bytes()
        with self.assertRaises(PipelineRecoveryError): r.approve(self.path,**args)
        self.assertEqual(r.receipt_path(self.path).read_bytes(),original)

    def test_changed_evidence_after_preview(self):
        args=self.approval_args()
        self.report.write_bytes(self.report.read_bytes()+b" ")
        with self.assertRaisesRegex(PipelineRecoveryError,"hash mismatch"):
            r.approve(self.path,**args)
        self.assertFalse(r.receipt_path(self.path).exists())

    def test_noncanonical_ledger_reservation_rejected(self):
        with sqlite3.connect(self.db) as db:
            db.execute("INSERT INTO request_reservations VALUES (?,?,?,?,?)",
                       ("invalid","2026-12-29T12:00:00+00:00","2026-12-29","2026-12","metadata"))
        with self.assertRaises(PipelineRecoveryError): self.preview()

    def test_duplicate_json_keys(self):
        self.path.write_text('{"run_id":"x","run_id":"y"}')
        with self.assertRaises(PipelineRecoveryError): self.preview()


class CredentialPreflightTests(unittest.TestCase):
    def test_actual_daily_function_preflight(self):
        # Execute the exact source function with offline fakes for unrelated
        # dependencies; the incomplete source review lacks the full repo.
        from contextlib import redirect_stdout
        from io import StringIO
        from notifications.pipeline_control import require_pipeline_unpaused
        source=Path(__file__).resolve().parents[1]/"daily_pipeline_orchestrator.py"
        tree=ast.parse(source.read_text())
        fn=next(n for n in tree.body if isinstance(n,ast.FunctionDef) and n.name=="_run_daily_pipeline")
        ledger=Mock(side_effect=AssertionError("Ledger opened"))
        write=Mock(side_effect=AssertionError("Manifest written"))
        ns=dict(Path=Path,os=os,DEFAULT_MIN_COVERAGE=75.,DEFAULT_LEDGER_PATH=Path("ledger"),
                LIVE_RUN_DIR=Path("live"),DAILY_RUN_DIR=Path("daily"),EXTRACTION_DIR=Path("extract"),
                DEFAULT_LOCK_PATH=Path("lock"),PARAMETER="pm25",UNIT="µg/m³",
                resolve_extraction_date=lambda v:v,validate_coverage_threshold=lambda v:v,
                get_registry_identities=lambda v:range(10),find_successful_run=lambda **k:None,
                ensure_no_unresolved_runs=lambda **k:dict(successful_count=0,unresolved_count=0),
                ensure_no_unresolved_extractions=lambda **k:dict(matching_count=0,protected_count=0,unresolved_count=0),
                OpenAQRequestLedger=ledger,write_daily_manifest=write,
                RequestAuthorizationError=RequestAuthorizationError,
                require_pipeline_unpaused=require_pipeline_unpaused)
        exec(compile(ast.Module(body=[fn],type_ignores=[]),str(source),"exec"),ns)
        run=ns["_run_daily_pipeline"]
        for value in ("","  "):
            with patch.dict(os.environ,{"OPENAQ_API_KEY":value}),redirect_stdout(StringIO()):
                with self.assertRaisesRegex(RuntimeError,"OPENAQ_API_KEY"):
                    run("registry",DAY,execute=True,authorize_openaq=True)
                self.assertEqual(run("registry",DAY,execute=False)["status"],"dry_run")
        ledger.assert_not_called(); write.assert_not_called()
        with patch.dict(os.environ,{"OPENAQ_API_KEY":"synthetic-offline"}),redirect_stdout(StringIO()):
            with self.assertRaisesRegex(AssertionError,"Ledger opened"):
                run("registry",DAY,execute=True,authorize_openaq=True)
        ledger.assert_called_once()


if __name__=="__main__":
    unittest.main()
