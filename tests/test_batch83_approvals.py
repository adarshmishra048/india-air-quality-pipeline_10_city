"""Targeted offline tests, real Ed25519 with ephemeral fixture keys only."""
import copy
import json
import os
import socket
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch, Mock
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from cryptography.hazmat.primitives.serialization import Encoding, PublicFormat

from databricks_integration import notebook_approvals as a
from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_daily_runtime as r
from databricks_integration import notebook_medallion_runtime as m
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_ledger_store as s
from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from databricks_integration import job_transport as t
from tests.test_daily_notebook_candidates import fixture, Backend

class ApprovalTests(unittest.TestCase):
    def setUp(self):
        self.params,_=fixture()
        self.v=n.validate_daily_notebook_request(self.params)
        self.plan=self.v["plan"]
        self.checksum=self.v["plan_sha256"]
        self.now=datetime.now(timezone.utc).replace(hour=10,minute=0,second=0,microsecond=0)
        self.key=Ed25519PrivateKey.generate()
        raw=self.key.public_key().public_bytes(Encoding.Raw,PublicFormat.Raw).hex()
        for obj,name,value in [(a,"TRUSTED_PUBLIC_KEY_HEX",raw),
                               (a,"LIVE_SIGNED_APPROVAL_VERIFICATION_READY",True)]:
            p=patch.object(obj,name,value);p.start();self.addCleanup(p.stop)
        p=patch.object(a,"_now",return_value=self.now);self.clock=p.start();self.addCleanup(p.stop)
        p=patch.object(socket.socket,"connect",side_effect=AssertionError("network forbidden"));p.start();self.addCleanup(p.stop)
        p=patch.object(socket,"getaddrinfo",side_effect=AssertionError("DNS forbidden"));p.start();self.addCleanup(p.stop)
        self.bundle=a._sign(self.key,self.plan,self.checksum,now=self.now,ttl=3600)
        self.signed={**self.params,a.PARAMETER:self.bundle}

    def altered(self,field,value,stage="ingestion"):
        d=json.loads(self.bundle);d[stage]["claims"][field]=value
        return a.canonical(d).decode()

    def verify(self,bundle=None):
        return a.verify(self.bundle if bundle is None else bundle,self.plan,self.checksum)

    def test_all_stages_and_legacy_contract(self):
        for stage in a.STAGES:
            self.assertTrue(a.verify(self.bundle,self.plan,self.checksum,stage=stage))
        self.assertNotIn(a.PARAMETER,self.v)
        v=n.validate_daily_notebook_request(self.signed)
        self.assertEqual(v[a.PARAMETER],self.bundle)
        self.assertEqual(v["budget"],self.v["budget"])
        self.assertEqual(v["plan_sha256"],self.checksum)

    def test_wrong_binding_and_tampering(self):
        for field,value in [("stage","gold"),("job_id",1),("schema_version",True),
                            ("plan_sha256","f"*64),("date_scope","pm25:2000-01-01"),
                            ("extraction_run_id","wrong"),("live_run_id","wrong"),
                            ("audience","wrong"),("approval_id","a"*32),("key_id","a"*64)]:
            with self.subTest(field=field),self.assertRaises(a.ApprovalError):
                self.verify(self.altered(field,value))

    def test_partial_duplicate_noncanonical_and_oversize(self):
        d=json.loads(self.bundle);del d["silver"]
        for bundle in (a.canonical(d).decode(), '{"gold":1,"gold":2}',self.bundle+" ",
                       "x"*4097,"",None):
            with self.subTest(bundle=type(bundle)),self.assertRaises(a.ApprovalError):
                a.verify(bundle,self.plan,self.checksum)
        d=json.loads(self.bundle);d["gold"]["claims"]["approval_id"]=d["bronze"]["claims"]["approval_id"]
        with self.assertRaises(a.ApprovalError):self.verify(a.canonical(d).decode())

    def test_wrong_key_and_signature(self):
        other=Ed25519PrivateKey.generate().public_key().public_bytes(Encoding.Raw,PublicFormat.Raw).hex()
        with patch.object(a,"TRUSTED_PUBLIC_KEY_HEX",other),self.assertRaises(a.ApprovalError):self.verify()
        d=json.loads(self.bundle);d["silver"]["signature"]="0"*128
        with self.assertRaises(a.ApprovalError):self.verify(a.canonical(d).decode())

    def test_future_expired_boundary_and_historical_parse(self):
        for now in (self.now-timedelta(seconds=1),self.now+timedelta(hours=1),
                    self.now+timedelta(days=1)):
            self.clock.return_value=now
            with self.assertRaises(a.ApprovalError):self.verify()
            # Historical ledger reads retain structural validation after expiry.
            self.assertEqual(len(a.parse_bundle(self.bundle,self.plan,self.checksum)),4)

    def test_ttl_and_midnight(self):
        for ttl in (True,0,7201,-1):
            with self.assertRaises(a.ApprovalError):a._sign(self.key,self.plan,self.checksum,now=self.now,ttl=ttl)
        with self.assertRaises(a.ApprovalError):
            a._sign(self.key,self.plan,self.checksum,now=self.now.replace(hour=23),ttl=3600)

    def test_unprovisioned_disabled_and_issuance_gate(self):
        with patch.object(a,"TRUSTED_PUBLIC_KEY_HEX",None),self.assertRaises(a.ApprovalError):self.verify()
        with patch.object(a,"LIVE_SIGNED_APPROVAL_VERIFICATION_READY",False),self.assertRaises(a.ApprovalError):self.verify()
        with patch.object(a,"_load_private_key",side_effect=AssertionError("no key access")),self.assertRaises(a.ApprovalError):
            a.issue_for_handoff(None,expected_plan_sha256=self.checksum,expected_report_sha256="a"*64,authorized=True)

    def test_signed_runtime_never_falls_back(self):
        v=n.validate_daily_notebook_request(self.signed)
        secrets=Mock();dbutils=SimpleNamespace(secrets=secrets)
        for stage in ("ingestion","bronze"):r._trusted_approval(dbutils,v,stage)
        with patch.object(m,"gate"):
            for stage in ("silver","gold"):m.authorize(v,stage,dbutils)
        self.clock.return_value=self.now+timedelta(hours=1)
        with self.assertRaises(r.DailyRuntimeError):r._trusted_approval(dbutils,v,"bronze")
        with patch.object(m,"gate"),self.assertRaises(r.DailyRuntimeError):m.authorize(v,"gold",dbutils)
        secrets.get.assert_not_called()

    def test_legacy_and_signed_only_downgrade(self):
        dbutils=SimpleNamespace(secrets=Mock())
        dbutils.secrets.get.return_value=r.approval_value(self.v,"ingestion")
        r._trusted_approval(dbutils,self.v,"ingestion")
        dbutils.secrets.get.assert_called_once()
        dbutils.secrets.reset_mock()
        with patch.object(a,"REQUIRE_SIGNED_APPROVALS",True),self.assertRaises(r.DailyRuntimeError):
            r._trusted_approval(dbutils,self.v,"ingestion")
        dbutils.secrets.get.assert_not_called()

    def test_job_request_checksum_and_ledger_validation(self):
        plain=h.build_job_request(self.plan,self.checksum)
        signed=h.build_job_request(self.plan,self.checksum,execution_approvals=self.bundle)
        self.assertEqual(plain["idempotency_token"],signed["idempotency_token"])
        self.assertEqual(plain["job_parameters"],{k:v for k,v in signed["job_parameters"].items() if k!=a.PARAMETER})
        self.assertNotEqual(h.planner.sha256(h.planner.canonical(plain)),h.planner.sha256(h.planner.canonical(signed)))
        self.assertEqual(j.validate_request(signed),signed)
        self.clock.return_value=self.now+timedelta(hours=1)
        self.assertEqual(j.validate_request(signed),signed)
        with self.assertRaises(a.ApprovalError):a.verify_parameters(signed["job_parameters"])

    def test_send_expired_stops_before_http(self):
        signed=h.build_job_request(self.plan,self.checksum,execution_approvals=self.bundle)
        command=t.build_command(signed)
        self.clock.return_value=self.now+timedelta(hours=1)
        with patch.object(t,"authorize"),patch.object(t,"require_pipeline_unpaused"),patch.object(t.http_transport,"request_once") as send:
            with self.assertRaises(a.ApprovalError):t.execute_cli(command,authorized=True)
            send.assert_not_called()

    def test_ingestion_replay_reservation_unchanged(self):
        store=s.NotebookLedgerStore(Backend())
        store.reserve(self.signed)
        with self.assertRaises(Exception):store.reserve(self.signed)
        # Fresh signature cannot bypass the existing date-scoped reservation.
        again=a._sign(self.key,self.plan,self.checksum,now=self.now,ttl=3600)
        with self.assertRaises(Exception):store.reserve({**self.params,a.PARAMETER:again})

    def test_bronze_and_downstream_exclusive_markers(self):
        v=n.validate_daily_notebook_request(self.signed)
        with tempfile.TemporaryDirectory() as tmp:
            root=Path(tmp)
            r.batch_directory(root,v).mkdir(parents=True)
            record={"status":"COMPLETED","execution_id":"a"*32,"date_scope":v["date_scope"],"plan_sha256":self.checksum}
            attempt=r.claim_bronze_attempt(root,v,record,before_version=1)
            with self.assertRaises(FileExistsError):r.claim_bronze_attempt(root,v,record,before_version=1)
            upstream={**attempt,"after_version":2}
            for stage in ("silver","gold"):
                m.claim(root,v,record,stage,1,upstream)
                with self.assertRaises(r.DailyRuntimeError):m.claim(root,v,record,stage,1,upstream)

    def test_widget_adapter(self):
        w=Mock();w.get.side_effect=lambda name:self.params.get(name,"")
        self.assertEqual(n.read_job_parameters(w),self.params)
        w.get.side_effect=lambda name:self.signed[name]
        self.assertEqual(n.read_job_parameters(w),self.signed)

if __name__=="__main__":unittest.main()
