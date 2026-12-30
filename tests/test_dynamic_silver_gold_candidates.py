"""Offline regression tests; uses synthetic fixture and fake download from prior candidate."""
import copy
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import ast
import sys
import importlib.util

from databricks_integration import notebook_medallion_runtime as m
from databricks_integration import notebook_daily_runtime as r
from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_ledger_store as s

# Support both pytest on project and unittest on an extracted staging tree.
fixture_path = Path(__file__).with_name("test_daily_notebook_candidates.py")
if not fixture_path.exists():
    fixture_path = Path(r.__file__).resolve().parents[1] / "tests/test_daily_notebook_candidates.py"
spec = importlib.util.spec_from_file_location("_upstream_candidate_fixture", fixture_path)
up = importlib.util.module_from_spec(spec)
spec.loader.exec_module(up)

class ContractTests(unittest.TestCase):
    def setUp(self):
        self.parameters,self.bodies=up.fixture()
        self.v=r.validate(self.parameters)
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root=Path(self.temp.name)
        self.store=s.NotebookLedgerStore(up.Backend())
        r._run_ingestion(self.parameters,store=self.store,root=self.root,
            make_client=lambda guard:up.FakeClient(self.v,self.bodies,guard),check_authorized=lambda:None)
        _,self.document=self.store.read()
        self.record=r.completed_record(self.v,self.document)
        self.attempt=r.claim_bronze_attempt(self.root,self.v,self.record,before_version=7)
        self.bronze=r.record_bronze_completion(self.root,self.v,self.attempt,after_version=8,
                    inserted_rows=self.v["plan"]["total_measurements"])

    def test_disabled_before_access(self):
        for stage in m.APPROVAL_KEYS:
            with self.subTest(stage=stage), self.assertRaisesRegex(r.DailyRuntimeError,"disabled"):
                m.load_context(self.parameters,stage,spark=up.NoAccess(),dbutils=up.NoAccess())

    def test_commit_gate_blocks_direct_call(self):
        for stage in m.APPROVAL_KEYS:
            with self.assertRaisesRegex(r.DailyRuntimeError,"disabled"):
                m.commit_stage(stage,None,up.NoAccess(),up.NoAccess(),spark=up.NoAccess(),
                               dbutils=up.NoAccess(),F=up.NoAccess(),DeltaTable=up.NoAccess())

    def test_interlocks_false(self):
        self.assertIs(m.LIVE_SILVER_READY,False)
        self.assertIs(m.LIVE_GOLD_READY,False)

    def test_approval_stage_bound(self):
        for stage in m.APPROVAL_KEYS:
            m.check_approval(self.v,stage,m.approval_value(self.v,stage))
            for bad in (False,"",r.approval_value(self.v,"bronze"),
                        m.approval_value(self.v,"gold" if stage=="silver" else "silver")):
                with self.subTest(bad=bad),self.assertRaises(r.DailyRuntimeError):
                    m.check_approval(self.v,stage,bad)
            with patch.object(r,"utc_day",return_value="2000-01-01"):
                stale=m.approval_value(self.v,stage)
            with self.assertRaises(r.DailyRuntimeError):m.check_approval(self.v,stage,stale)

    def test_actual_bronze_contract(self):
        self.assertEqual(m.verify_chain(self.root,self.v,self.document,"silver"),
                         (self.record,self.bronze,None))

    def finish_silver(self):
        attempt=m.claim(self.root,self.v,self.record,"silver",12,self.bronze)
        metrics={"version":13,"operation":"MERGE","operationMetrics":{
            "numTargetRowsInserted":str(self.v["plan"]["total_measurements"]),
            "numTargetRowsUpdated":"0","numTargetRowsDeleted":"0"}}
        return m.finish(self.root,self.v,"silver",attempt,history=metrics,reconciled=True)

    def test_chain_silver_gold(self):
        silver=self.finish_silver()
        self.assertEqual(m.verify_chain(self.root,self.v,self.document,"gold"),
                         (self.record,self.bronze,silver))
        attempt=m.claim(self.root,self.v,self.record,"gold",2,silver)
        metrics={"version":3,"operation":"MERGE","operationMetrics":{
            "numTargetRowsInserted":"10","numTargetRowsUpdated":"0","numTargetRowsDeleted":"0"}}
        gold=m.finish(self.root,self.v,"gold",attempt,history=metrics,reconciled=True)
        self.assertEqual(gold["inserted_rows"],10)
        with self.assertRaises(r.DailyRuntimeError):m.claim(self.root,self.v,self.record,"gold",3,silver)

    def test_no_gold_without_silver(self):
        with self.assertRaises(r.DailyRuntimeError):m.verify_chain(self.root,self.v,self.document,"gold")

    def test_attempt_exclusive(self):
        m.claim(self.root,self.v,self.record,"silver",12,self.bronze)
        with self.assertRaises(r.DailyRuntimeError):m.claim(self.root,self.v,self.record,"silver",12,self.bronze)
        with self.assertRaises(r.DailyRuntimeError):m.verify_chain(self.root,self.v,self.document,"gold")

    def test_partial_marker_blocks(self):
        m.evidence_path(self.root,self.v,"silver","attempt").write_bytes(b"")
        with self.assertRaises(r.DailyRuntimeError):m.ensure_unclaimed(self.root,self.v,"silver")

    def test_bronze_tampering(self):
        path=m.evidence_path(self.root,self.v,"bronze","completed")
        for field,bad in (("schema_version",True),("inserted_rows",1),("after_version",9),
                          ("plan_sha256","a"*64),("execution_id","b"*32),("updated_rows",1),
                          ("automatic_resume_enabled",True),("extra","unexpected")):
            with self.subTest(field=field):
                path.write_bytes(n.canonical({**self.bronze,field:bad}))
                with self.assertRaises(r.DailyRuntimeError):m.verify_chain(self.root,self.v,self.document,"silver")
        path.write_bytes(n.canonical(self.bronze)+b"\n")
        with self.assertRaises(r.DailyRuntimeError):m.verify_chain(self.root,self.v,self.document,"silver")

    def test_silver_upstream_tampering(self):
        silver=self.finish_silver()
        path=m.evidence_path(self.root,self.v,"silver","completed")
        path.write_bytes(n.canonical({**silver,"upstream_sha256":"0"*64}))
        with self.assertRaises(r.DailyRuntimeError):m.verify_chain(self.root,self.v,self.document,"gold")

    def test_failed_metrics_leave_marker(self):
        attempt=m.claim(self.root,self.v,self.record,"silver",12,self.bronze)
        for metrics in ({},{"numTargetRowsInserted":str(self.v["plan"]["total_measurements"]),
                            "numTargetRowsUpdated":"1","numTargetRowsDeleted":"0"}):
            with self.assertRaises(r.DailyRuntimeError):
                m.finish(self.root,self.v,"silver",attempt,history={"version":13,"operation":"MERGE",
                        "operationMetrics":metrics},reconciled=True)
        self.assertFalse(m.evidence_path(self.root,self.v,"silver","completed").exists())
        with self.assertRaises(r.DailyRuntimeError):m.ensure_unclaimed(self.root,self.v,"silver")

    def test_unreconciled_commit_blocks(self):
        attempt=m.claim(self.root,self.v,self.record,"silver",12,self.bronze)
        with self.assertRaises(r.DailyRuntimeError):
            m.finish(self.root,self.v,"silver",attempt,history={},reconciled=False)

    def rows(self):
        result=[]
        for obj in self.v["plan"]["objects"]:
            for ix in range(obj["measurement_count"]):
                identity=hashlib.sha256(f"openaq:{obj['sensor_id']}:{obj['original_sha256']}:{ix}".encode()).hexdigest()
                result.append(dict(city_id=obj["city_id"],sensor_id=obj["sensor_id"],
                    location_id=obj["location_id"],source_system="openaq",
                    source_file_path=str(r.raw_destination(self.root,self.v,obj)),
                    source_file_sha256=obj["original_sha256"],source_record_index=ix,source_record_id=identity))
        return result

    def test_exact_inventory(self):
        self.assertEqual(len(m.verify_inventory(self.rows(),self.root,self.v)),self.v["plan"]["total_measurements"])

    def test_inventory_mutations(self):
        rows=self.rows()
        for field,bad in (("source_file_path","/wrong"),("source_record_index",True),("source_record_id","0"*64),
            ("source_file_sha256","0"*64),("sensor_id",True),("location_id",0),("source_system","other"),("city_id","unknown")):
            changed=copy.deepcopy(rows)
            changed[0][field]=bad
            with self.subTest(field=field),self.assertRaises(r.DailyRuntimeError):
                m.verify_inventory(changed,self.root,self.v)
        for changed in (rows[:-1],rows+[rows[0]],rows[:-1]+[rows[0]]):
            with self.assertRaises(r.DailyRuntimeError):m.verify_inventory(changed,self.root,self.v)

    def test_metrics_exact(self):
        h={"version":8,"operation":"MERGE","operationMetrics":{
            "numTargetRowsInserted":str(self.v["plan"]["total_measurements"]),
            "numTargetRowsUpdated":"0","numTargetRowsDeleted":"0"}}
        m.check_history(h,self.bronze)
        for field,bad in (("version",9),("operation","WRITE"),("operationMetrics",{})):
            with self.subTest(field=field),self.assertRaises(r.DailyRuntimeError):
                m.check_history({**h,field:bad},self.bronze)

class ReferenceTests(unittest.TestCase):
    day="2026-12-29"
    start=datetime(2026,12,29,tzinfo=timezone.utc)
    def row(self, offset, duration, value):
        a=self.start+timedelta(seconds=offset)
        return dict(city_id="delhi",datetime_from_utc=a,datetime_to_utc=a+timedelta(seconds=duration),
                    duration_seconds=duration,value=value)
    def test_weighted_clipping(self):
        rows=[self.row(-1800,3600,100.0),self.row(1800,3600,40.0)]
        result=m.reference_statistics(rows,self.day)["delhi"]
        self.assertEqual(result["average_pm25"],60.0)
        self.assertEqual(result["coverage_percent"],6.25)
        self.assertEqual(result["coverage_quality_status"],"low_coverage")
        self.assertEqual(result["expected_measurement_count"],24)
    def test_complete_shifted_grid(self):
        rows=[self.row(-1800+i*3600,3600,10.0) for i in range(25)]
        result=m.reference_statistics(rows,self.day)["delhi"]
        self.assertTrue(result["is_complete_day"])
        self.assertEqual(result["coverage_percent"],100.0)
        self.assertEqual(result["missing_measurement_count"],0)
    def test_thresholds(self):
        for count,status in ((72,"moderate_coverage"),(87,"high_coverage"),(71,"low_coverage"),(96,"complete")):
            rows=[self.row(i*900,900,10.0) for i in range(count)]
            self.assertEqual(m.reference_statistics(rows,self.day)["delhi"]["coverage_quality_status"],status)
    def test_invalid_intervals(self):
        for rows in ([self.row(0,900,1.0),self.row(0,900,2.0)],
                     [self.row(0,900,1.0),self.row(901,900,2.0)],
                     [self.row(0,900,-1.0)], [self.row(0,900,float("nan"))],
                     [self.row(-3600,900,1.0)], [self.row(0,600,1.0)]):
            with self.subTest(rows=rows),self.assertRaises(r.DailyRuntimeError):
                m.reference_statistics(rows,self.day)
    def test_reference_mismatch(self):
        reference=m.reference_statistics([self.row(0,3600,2.0)],self.day)
        row={"city_id":"delhi",**reference["delhi"]}
        m.verify_gold_reference(reference,[row])
        with self.assertRaises(r.DailyRuntimeError):m.verify_gold_reference(reference,[{**row,"average_pm25":99.0}])

class NotebookTests(unittest.TestCase):
    def test_disabled_notebooks_before_widgets_spark(self):
        directory=Path(__file__).resolve().parents[1]/"notebooks"
        for stage,number in (("silver","07"),("gold","08")):
            notebook=json.loads((directory/f"{number}_dynamic_{stage}_processing_candidate.ipynb").read_text())
            code="".join(next(c["source"] for c in notebook["cells"] if c["cell_type"]=="code"))
            tree=ast.parse(code)
            func=next(x for x in tree.body if isinstance(x,ast.FunctionDef) and x.name=="run")
            self.assertEqual(ast.unparse(func.body[0]),"m.gate(STAGE)")
            # Execute just the entrypoint with sentinel adapters, no workspace import.
            body=ast.Module(body=[func],type_ignores=[])
            scope=dict(m=m,STAGE=stage,spark=up.NoAccess(),dbutils=up.NoAccess())
            exec(compile(body,"<entrypoint>","exec"),scope)
            with self.assertRaisesRegex(r.DailyRuntimeError,"disabled"):scope["run"]()
            self.assertNotIn("2026-12-28",code)
            self.assertNotIn("20261229T082929964027Z",code)


    def test_historical_transform_fingerprints(self):
        import io, tokenize
        expected = {'silver': {'flattened_df': ['92b5eeab37a27b3fdded0a643032cc1448eb0041c5a04a2a30a63acf2d9ba406'], 'normalized_df': ['2bc5e45b65c8861cf839c474b56ab197d375b8d1a1c28faf94829f9256c51fe1'], 'expected_duration': ['e383b6025bdf3d38f7dc3317aee969c0eccff343591392e9e5f73e9ce5f65ddd'], 'expected_interval': ['4563efa9ff1a37308f36f74646700d054ee035c677045631eca97ce688cb3a01'], 'validated_df': ['31ae3ac8b0296513ef4af58279f10d8334bce862698812f1385fa731b2b5c3f7'], 'build_measurement_identity': ['8a3c0cb3ca6cee356973b02a82565f50fdd8ed3aa296af20913150dd6d6a47d2'], 'quality_df': ['a007f965007398140b272ada5462c62200ce0cea9797a9456887eb865d8d5eee'], 'duplicate_groups_df': ['1630dce73f98779be8c38cfeea49ac568765c68dff7f663d42b9412dd97c1e08'], 'incoming_silver_df': ['aae2792c2500342f26eee2c529b60747f93bb579692d33a7756b27a53b20dffd']}, 'gold': {'clipped_df': ['b76f74c9b87db7fca91621c497e0d3bbe3ddacd915f324014b2b3c34ca0d37a8'], 'interval_window': ['f06dfd6a200f8af1d1b93cd5d4a98a2ef6b86b8f616fca68c23172886a1a8028'], 'overlap_inspection_df': ['c96ac7d2613375b632712c3d2cd8f547aaf8706179280567a15573b6b7b25640'], 'aggregated_df': ['327c1b33412b4d2129426cab1d802798f8dd594d3912c8bc80982d30ff51eac3'], 'daily_stats_df': ['4bf7d9473d00bf517284b0574510ec20002fb7091e77f90c6b58b03f28d333c8', 'bea1d9ad6cd4f834214ad2a4dea7129e9bf85e6bdcc3b39d6fba2d0d15970b52'], 'grid_df': ['35c370e5efe131f9d2440bf0c628e084661da42c126c5b0c6c642c191e3685c5'], 'grid_summary_df': ['e0f01e714e7c565924522065d5392fbc20d51d89b1cf9576019ab013e24c2b55'], 'classified_df': ['1b8ac58918cc664f358134f9c9d38b73b7cc5e997717bd00dc0d151feb1b6551'], 'build_daily_summary_identity': ['8963bba75277dead361e4556f9360e5f0f9482da79b043dc027c8584dd84803e']}}
        directory=Path(__file__).resolve().parents[1]/"notebooks"
        for stage,number in (("silver","07"),("gold","08")):
            notebook=json.loads((directory/f"{number}_dynamic_{stage}_processing_candidate.ipynb").read_text())
            code="".join(next(c["source"] for c in notebook["cells"] if c["cell_type"]=="code"))
            run=next(x for x in ast.parse(code).body if isinstance(x,ast.FunctionDef) and x.name=="run")
            observed={}
            for node in run.body:
                name=node.name if isinstance(node,ast.FunctionDef) else node.targets[0].id if isinstance(node,ast.Assign) and isinstance(node.targets[0],ast.Name) else None
                if name not in expected[stage]:continue
                segment=ast.get_source_segment(code,node)
                tokens=[t.string for t in tokenize.generate_tokens(io.StringIO(segment).readline) if t.type in (tokenize.NAME,tokenize.NUMBER,tokenize.STRING,tokenize.OP)]
                digest=hashlib.sha256(json.dumps(tokens,ensure_ascii=False,separators=(",",":")).encode()).hexdigest()
                observed.setdefault(name,[]).append(digest)
            self.assertEqual(observed,expected[stage])

if __name__=="__main__":unittest.main()
