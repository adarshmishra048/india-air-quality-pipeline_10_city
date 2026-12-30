"""Cross-stage admission tests using only synthetic evidence and in-memory CAS."""
import copy
from datetime import datetime, timedelta, timezone
import importlib.util
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import uuid

from databricks_integration import notebook_daily_runtime as r
from databricks_integration import notebook_medallion_runtime as m
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_ledger_store as s
from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_request_guard as g
from databricks_integration import notebook_execution as e

spec = importlib.util.spec_from_file_location(
    "_cross_stage_fixture", Path(__file__).with_name("test_daily_notebook_candidates.py"))
up = importlib.util.module_from_spec(spec)
spec.loader.exec_module(up)


class CountingBackend(up.Backend):
    def __init__(self):
        super().__init__()
        self.reads = 0
        self.updates = []

    def read_rows(self):
        self.reads += 1
        return super().read_rows()

    def conditional_update(self, *, expected, replacement):
        self.updates.append((copy.deepcopy(expected), copy.deepcopy(replacement)))
        super().conditional_update(expected=expected, replacement=replacement)


class CrossStageTests(unittest.TestCase):
    def setUp(self):
        self.parameters, self.bodies = up.fixture()
        self.v = r.validate(self.parameters)
        self.backend = CountingBackend()
        self.store = s.NotebookLedgerStore(self.backend)
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.clients = []

    def prior(self, index=1, status="COMPLETED", through="gold", same_day=False):
        """Seed one validated older reservation. No real download or Delta activity."""
        now = datetime.now(timezone.utc)
        plan = copy.deepcopy(self.v["plan"])
        old_day, old_run = plan["measurement_date_utc"], plan["extraction_run_id"]
        day = now.date() - timedelta(days=3*index+2)
        while day.isoformat() in n.HISTORICAL_PILOT_DATES:
            day -= timedelta(days=1)
        plan.update(measurement_date_utc=day.isoformat(), date_scope=f"pm25:{day}",
                    extraction_run_id=old_run[:-4]+f"{index:04x}",
                    live_run_id=plan["live_run_id"][:-4]+f"{index:04x}")
        for obj in plan["objects"]:
            obj["key"] = obj["key"].replace("date="+old_day, "date="+str(day)).replace(
                old_run, plan["extraction_run_id"])
        parameters = up.params(plan)
        v = r.validate(parameters)
        record = l.build_reservation(parameters, now=now if same_day else now-timedelta(days=3*index))
        if status == "COMPLETED":
            record.update(status=status, verified_objects=10,
                          verified_measurements=record["expected_measurements"])
        elif status in ("FAILED", "UNCERTAIN"):
            record.update(status=status, failure_code="SYNTHETIC_FAILURE")
        else:
            record["status"] = status
        document = s.decode_control_row(self.backend.row)
        document["records"].append(record)
        document["revision"] += 13 if status == "COMPLETED" else 1
        self.backend.row = s.build_control_row(document, write_id=uuid.uuid4().hex)
        if status == "COMPLETED" and through:
            r.batch_directory(self.root, v).mkdir(parents=True)
            attempt = r.claim_bronze_attempt(self.root, v, record, before_version=7)
            bronze = r.record_bronze_completion(self.root, v, attempt, after_version=8,
                                                inserted_rows=record["expected_measurements"])
            if through in ("silver", "gold"):
                silver = self.finish(v, record, "silver", 8, bronze)
                if through == "gold":
                    self.finish(v, record, "gold", 3, silver)
        return v, record

    def finish(self, v, record, stage, before, predecessor):
        attempt = m.claim(self.root, v, record, stage, before, predecessor)
        return m.finish(self.root, v, stage, attempt, reconciled=True,
                        history={"version":before+1,"operation":"MERGE","operationMetrics":{
                            "numTargetRowsInserted":str(m.expected_rows(v,stage)),
                            "numTargetRowsUpdated":"0","numTargetRowsDeleted":"0"}})

    def execute(self, authorize=lambda: None):
        def make(guard):
            client = up.FakeClient(self.v, self.bodies, guard)
            self.clients.append(client)
            return client
        return r._run_ingestion(self.parameters, store=self.store, root=self.root,
                               make_client=make, check_authorized=authorize)

    def files(self):
        return {str(path.relative_to(self.root)): path.read_bytes()
                for path in self.root.rglob("*") if path.is_file() and not path.is_symlink()}

    def assert_blocked(self):
        row = copy.deepcopy(self.backend.row)
        files = self.files()
        updates = len(self.backend.updates)
        with self.assertRaises(r.DailyRuntimeError):
            self.execute()
        self.assertEqual(self.backend.row,row)
        self.assertEqual(len(self.backend.updates),updates)
        self.assertFalse(self.clients)
        self.assertFalse(r.batch_directory(self.root,self.v).exists())
        self.assertEqual(self.files(),files)

    def test_first_batch_admitted(self):
        self.assertEqual(self.execute()["status"], "COMPLETED")
        self.assertEqual(self.clients[0].sends,10)
        self.assertEqual(len(self.backend.updates),13)

    def test_complete_prior_chain_admitted_and_preserved(self):
        self.prior()
        historical = self.files()
        prior_record = self.store.read()[1]["records"][0]
        current = copy.deepcopy(self.backend.row)
        observed = []
        actual = m.verify_completed_batches
        def spy(root, document, **kwargs):
            observed.append(n.canonical(document))
            self.assertEqual(kwargs,{})
            self.assertEqual(self.backend.updates,[])
            return actual(root,document,**kwargs)
        with patch.object(m,"verify_completed_batches",side_effect=spy):
            result = self.execute()
        self.assertEqual(result["status"],"COMPLETED")
        self.assertEqual(observed,[current["document_json"].encode()])
        expected, replacement = self.backend.updates[0]
        self.assertEqual(expected,current)
        self.assertEqual(replacement["revision"],current["revision"]+1)
        self.assertEqual(self.store.read()[1]["records"][0],prior_record)
        self.assertEqual(self.clients[0].sends,10)
        for path,data in historical.items():
            self.assertEqual((self.root/path).read_bytes(),data)

    def test_download_completed_without_bronze_blocks(self):
        self.prior(through=None)
        self.assert_blocked()

    def test_bronze_without_silver_blocks(self):
        self.prior(through="bronze")
        self.assert_blocked()

    def test_silver_without_gold_blocks(self):
        self.prior(through="silver")
        self.assert_blocked()

    def test_pending_gold_attempt_blocks(self):
        v, record = self.prior(through="silver")
        silver = m.read_evidence(m.evidence_path(self.root,v,"silver","completed"))
        m.claim(self.root,v,record,"gold",3,silver)
        self.assert_blocked()

    def test_missing_either_marker_for_every_stage(self):
        v,_ = self.prior()
        for stage in m.TABLES:
            for kind in ("attempt","completed"):
                with self.subTest(stage=stage,kind=kind):
                    path = m.evidence_path(self.root,v,stage,kind)
                    raw = path.read_bytes()
                    path.unlink()
                    try: self.assert_blocked()
                    finally: path.write_bytes(raw)

    def test_malformed_evidence_for_every_stage(self):
        v,_ = self.prior()
        for stage in m.TABLES:
            for kind in ("attempt","completed"):
                path = m.evidence_path(self.root,v,stage,kind)
                raw = path.read_bytes()
                for replacement in (b"",b"{",b"\xff",b'{"x":1,"x":1}',raw+b" ",
                                    b"x"*(m.MAX_EVIDENCE_BYTES+1)):
                    with self.subTest(stage=stage,kind=kind,replacement=replacement[:15]):
                        path.write_bytes(replacement)
                        try: self.assert_blocked()
                        finally: path.write_bytes(raw)

    def test_wrong_completion_field_rejected_at_every_stage(self):
        v,_ = self.prior()
        for stage in m.TABLES:
            path = m.evidence_path(self.root,v,stage,"completed")
            raw = path.read_bytes()
            value = m.read_evidence(path)
            for field,bad in (("plan_sha256","a"*64),("execution_id","f"*32),
                              ("date_scope","pm25:2000-01-01"),("inserted_rows",0),
                              ("after_version",999),("updated_rows",1),("deleted_rows",1),
                              ("automatic_retry_enabled",True),("automatic_resume_enabled",True),
                              ("status","RESERVED"),("schema_version",True),("extra",1)):
                with self.subTest(stage=stage,field=field):
                    path.write_bytes(n.canonical({**value,field:bad}))
                    try: self.assert_blocked()
                    finally: path.write_bytes(raw)

    def test_wrong_attempt_binding_rejected_at_every_stage(self):
        v,_ = self.prior()
        for stage in m.TABLES:
            path = m.evidence_path(self.root,v,stage,"attempt")
            raw = path.read_bytes()
            value = m.read_evidence(path)
            for field,bad in (("plan_sha256","a"*64),("execution_id","f"*32),
                              ("date_scope","pm25:2000-01-01"),("before_version",True),
                              ("automatic_retry_enabled",True),("automatic_resume_enabled",True),
                              ("status","COMPLETED"),("schema_version",True),("extra",1)):
                with self.subTest(stage=stage,field=field):
                    path.write_bytes(n.canonical({**value,field:bad}))
                    try: self.assert_blocked()
                    finally: path.write_bytes(raw)

    def test_invalid_control_checksum_blocks_before_evidence_io(self):
        self.prior()
        self.backend.row["document_sha256"]="0"*64
        with patch.object(m,"verify_completed_batches",side_effect=AssertionError("must not read")):
            self.assert_blocked()

    def test_evidence_paths_only_in_daily_namespace(self):
        v,_=self.prior()
        original=m.read_evidence
        seen=[]
        def read(path):
            seen.append(path)
            return original(path)
        with patch.object(m,"read_evidence",side_effect=read):
            self.store.reserve(self.parameters,history_root=self.root)
        self.assertEqual(len(seen),6)
        self.assertEqual(set(seen),{m.evidence_path(self.root,v,stage,kind)
                                   for stage in m.TABLES for kind in ("attempt","completed")})
        self.assertTrue(all(path.parent==r.batch_directory(self.root,v) for path in seen))

    def test_broken_upstream_checksum_and_version(self):
        v,_ = self.prior()
        for stage in ("silver","gold"):
            for field,bad in (("upstream_sha256","f"*64),("upstream_version",999),("stage","bronze"),
                              ("table","air_quality.metadata.invalid")):
                with self.subTest(stage=stage,field=field):
                    paths=[m.evidence_path(self.root,v,stage,kind) for kind in ("attempt","completed")]
                    original=[p.read_bytes() for p in paths]
                    try:
                        for path in paths:
                            path.write_bytes(n.canonical({**m.read_evidence(path),field:bad}))
                        self.assert_blocked()
                    finally:
                        for path,raw in zip(paths,original): path.write_bytes(raw)

    def test_symlink_marker_rejected(self):
        v,_ = self.prior()
        path=m.evidence_path(self.root,v,"gold","completed")
        other=self.root/"copy.json"
        other.write_bytes(path.read_bytes())
        path.unlink()
        path.symlink_to(other)
        self.assert_blocked()

    def test_all_prior_records_checked(self):
        self.prior(index=1,through="gold")
        self.prior(index=2,through="silver")
        self.assert_blocked()

    def test_multiple_completed_batches_admitted(self):
        self.prior(index=1)
        self.prior(index=2)
        self.assertEqual(self.execute()["status"],"COMPLETED")
        self.assertEqual(len(self.store.read()[1]["records"]),3)

    def test_all_unfinished_ledger_states_block(self):
        initial=copy.deepcopy(self.backend.row)
        for status in sorted(l.BLOCKING_STATES):
            with self.subTest(status=status):
                self.backend.row=copy.deepcopy(initial)
                self.prior(status=status)
                self.assert_blocked()

    def test_today_budget_still_blocks_even_with_gold_complete(self):
        self.prior(same_day=True)
        self.assert_blocked()

    def test_reservation_not_rebased_after_competing_write(self):
        self.prior()
        old=copy.deepcopy(self.backend.row)
        verifier=m.verify_completed_batches
        def change(root,document):
            verifier(root,document)
            # Competing reservation from the same snapshot (fake backend only).
            candidate=l.prepare_control_reservation(document,self.parameters)
            self.backend.row=s.build_control_row(candidate["document"],write_id=uuid.uuid4().hex)
        with patch.object(m,"verify_completed_batches",side_effect=change) as call:
            with self.assertRaises(s.NotebookStoreConflict):
                self.store.reserve(self.parameters,history_root=self.root)
        self.assertEqual(call.call_count,1)
        self.assertEqual(self.backend.reads,2)
        self.assertEqual(self.backend.updates,[])
        self.assertEqual(self.backend.row["revision"],old["revision"]+1)
        self.assertFalse(self.clients)

    def test_write_id_only_changed_after_verification(self):
        self.prior()
        original=copy.deepcopy(self.backend.row)
        verifier=m.verify_completed_batches
        def change(root,document):
            verifier(root,document)
            self.backend.row["write_id"]=uuid.uuid4().hex
        with patch.object(m,"verify_completed_batches",side_effect=change) as call:
            with self.assertRaises(s.NotebookStoreConflict):
                self.store.reserve(self.parameters,history_root=self.root)
        self.assertEqual(call.call_count,1)
        self.assertEqual(self.backend.updates,[])
        self.assertEqual(original["document_sha256"],self.backend.row["document_sha256"])
        self.assertEqual(original["revision"],self.backend.row["revision"])

    def test_same_revision_different_document_rejected(self):
        self.prior()
        verifier=m.verify_completed_batches
        def change(root,document):
            verifier(root,document)
            changed=copy.deepcopy(document)
            changed["records"][0]["plan_sha256"]="c"*64
            self.backend.row=s.build_control_row(changed,write_id=self.backend.row["write_id"])
        with patch.object(m,"verify_completed_batches",side_effect=change):
            with self.assertRaises(s.NotebookStoreConflict):
                self.store.reserve(self.parameters,history_root=self.root)
        self.assertEqual(self.backend.updates,[])

    def test_competing_write_between_precheck_and_cas(self):
        self.prior()
        competitor=[]
        def race(*,expected,replacement):
            self.backend.updates.append((expected,replacement))
            competitor.append({**expected,"write_id":uuid.uuid4().hex})
            self.backend.row=competitor[-1]
            raise RuntimeError("synthetic CAS conflict")
        self.backend.conditional_update=race
        with self.assertRaises(r.DailyRuntimeError): self.execute()
        self.assertEqual(len(self.backend.updates),1)
        self.assertEqual(self.backend.row,competitor[0])
        self.assertFalse(self.clients)
        self.assertFalse(r.batch_directory(self.root,self.v).exists())

    def test_uncertain_after_write_never_starts_client(self):
        self.prior()
        def ambiguous(*,expected,replacement):
            self.backend.updates.append((expected,replacement))
            self.backend.row=copy.deepcopy(replacement)
            raise RuntimeError("synthetic unknown outcome")
        self.backend.conditional_update=ambiguous
        with self.assertRaises(r.DailyRuntimeError): self.execute()
        self.assertEqual(len(self.backend.updates),1)
        self.assertEqual(self.store.read()[1]["records"][-1]["status"],"RESERVED")
        self.assertFalse(self.clients)
        self.assertFalse(r.batch_directory(self.root,self.v).exists())

    def test_guard_denial_does_not_read_or_write_on_approval_failure(self):
        self.prior()
        def deny(): raise PermissionError("synthetic denial")
        with patch.object(m,"verify_completed_batches",side_effect=AssertionError("not approved")):
            with self.assertRaises(PermissionError): self.execute(deny)
        self.assertEqual(self.backend.reads,0)
        self.assertFalse(self.backend.updates or self.clients)

    def test_bronze_rechecks_prior_before_raw_read(self):
        self.prior(through="silver")
        # A legacy/injected policy-only reserve can seed a current completed
        # record for this test, but cannot pass the downstream admission check.
        candidate=l.build_reservation(self.parameters)
        candidate.update(status="COMPLETED",verified_objects=10,
                         verified_measurements=candidate["expected_measurements"])
        document=self.store.read()[1]
        document["records"].append(candidate)
        document["revision"]+=13
        with patch.object(r,"read_raw",side_effect=AssertionError("must not read")):
            with self.assertRaisesRegex(r.DailyRuntimeError,"Required evidence missing"):
                r.bronze_inputs(self.v,document,self.root)

    def test_evidence_bound_before_path_access(self):
        for index in range(1,34):
            self.prior(index=index,through=None)
        with patch.object(m,"verify_pair",side_effect=AssertionError("must not read")):
            with self.assertRaisesRegex(r.DailyRuntimeError,"Gold row ceiling"):
                self.store.reserve(self.parameters,history_root=self.root)
        self.assertEqual(self.backend.updates,[])

    def test_live_delta_reserve_cannot_omit_or_redirect_root(self):
        live=s.NotebookLedgerStore(s.DeltaControlBackend(up.NoAccess()))
        for path in (None,self.root):
            with self.subTest(path=path):
                with self.assertRaisesRegex(s.NotebookStoreError,"fixed historical evidence root"):
                    live.reserve(self.parameters,history_root=path)
        with self.assertRaisesRegex(s.NotebookStoreError,"disabled"):
            live.reserve(self.parameters,history_root=r.VOLUME_ROOT)

    def test_unchanged_interlocks_and_limits(self):
        for module,flag in ((r,"LIVE_INGESTION_READY"),(r,"LIVE_BRONZE_READY"),
                            (m,"LIVE_SILVER_READY"),(m,"LIVE_GOLD_READY"),
                            (l,"LIVE_LEDGER_READY"),(s,"LIVE_STORE_READY"),
                            (g,"LIVE_DOWNLOAD_READY"),(e,"LIVE_EXECUTION_READY")):
            self.assertIs(getattr(module,flag),False)
        self.assertEqual(l.DAILY_LIMITS,{"batches":1,"download_attempts":10,
                                        "read_bytes":100010,"decompressed_bytes":1000000})
        self.assertEqual(l.MONTHLY_LIMITS,{k:v*31 for k,v in l.DAILY_LIMITS.items()})
        self.assertEqual(m.MAX_SUMMARY_ROWS,330)
        self.assertNotEqual(s.CONTROL_TABLE,l.HISTORICAL_LEDGER_TABLE)


if __name__ == "__main__":
    unittest.main()
