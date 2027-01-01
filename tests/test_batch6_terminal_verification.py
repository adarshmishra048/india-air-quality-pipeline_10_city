"""Offline Batch 6: real SQLite replay, real Batch 5 HTTP path, mocked socket."""
from http import client as http_client
import json
import os
import socket
import sqlite3
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from email.message import Message
from pathlib import Path
from unittest.mock import Mock, patch

from databricks_integration import daily_handoff as h
from databricks_integration import job_ledger as j
from databricks_integration import job_http_transport as http
from databricks_integration import job_transport as t
from databricks_integration import job_terminal_verification as v
from notifications import pipeline_control as pc
from supabase_integration import daily_ingestion as p

RUN = 987654321


def synthetic_handoff():
    day = str(datetime.now(timezone.utc).date() - timedelta(days=4))
    while day in p.HISTORICAL_PILOT_DATES:
        day = str(datetime.fromisoformat(day).date() - timedelta(days=1))
    extraction = "20260101T000000000000Z_aaaaaaaaaaaa"
    live = "20260101T000000000000Z_bbbbbbbbbbbb"
    digest = "a" * 64
    objects = [
        dict(city_id=city, sensor_id=i, location_id=i, page_number=1,
             key=f"raw/openaq/measurements/parameter=pm25/date={day}/city={city}/sensor_id={i}/run_id={extraction}/page_0001.json.gz",
             measurement_count=5, original_size_bytes=100, compressed_size_bytes=50,
             original_sha256=digest, compressed_sha256=digest)
        for i, city in enumerate(sorted(p.CITIES), 1)
    ]
    plan = dict(
        schema_version=1, plan_type="daily_ingestion_candidate", provider="supabase",
        endpoint=p.ENDPOINT, region=p.REGION, bucket=p.BUCKET, extraction_run_id=extraction,
        live_run_id=live, measurement_date_utc=day, parameter=p.PARAMETER, unit=p.UNIT,
        date_scope=f"pm25:{day}", historical_pilot_date=False,
        live_manifest_sha256=digest, extraction_manifest_sha256=digest,
        processing_manifest_sha256=digest,
        registry_file_sha256={key:digest for key in ("cities.json","locations.json","sensors.json","manifest.json")},
        total_measurements=50, total_original_bytes=1000, total_compressed_bytes=500,
        max_upload_attempts=10, max_download_attempts=10, max_cloud_requests=20,
        max_upload_bytes=500, max_download_read_bytes=510,
        hard_ceilings=dict(objects=10, measurements_per_object=100,
                           raw_bytes_per_object=100000, compressed_bytes_per_object=10000,
                           raw_bytes_total=1000000, compressed_bytes_total=100000,
                           upload_attempts=10, download_attempts=10, cloud_requests=20,
                           download_read_bytes=100010),
        allow_overwrite=False, allow_delete=False, allow_automatic_retry=False,
        execution_authorized=False, production_enabled=False, objects=objects,
    )
    checksum = p.plan_sha256(plan)
    request = h.build_job_request(plan, checksum)
    payload = p.canonical(request)
    return dict(
        schema_version=1, status="validated", execution_mode="offline_databricks_handoff",
        auth_profile=h.AUTH_PROFILE, job_id=h.JOB_ID, cloud_requests_made=0,
        automatic_retry_enabled=False, job_submission_authorized=False, production_enabled=False,
        verified_object_count=10, request=request, request_sha256=p.sha256(payload),
        request_size_bytes=len(payload), plan_sha256=checksum, report_sha256="b"*64,
        report_path=str(h.REPORT_DIRECTORY / f"{day}.json"),
        **{key:plan[key] for key in ("date_scope","measurement_date_utc","extraction_run_id","live_run_id","total_measurements")},
    )


class TerminalVerificationTests(unittest.TestCase):
    def use(self, patcher):
        value = patcher.start()
        self.addCleanup(patcher.stop)
        return value

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        forbidden = Mock(side_effect=AssertionError("External operation prohibited"))
        for obj, name in ((socket.socket,"connect"), (socket.socket,"connect_ex"),
                          (socket,"create_connection"), (socket,"getaddrinfo"), (subprocess,"Popen")):
            self.use(patch.object(obj,name,forbidden))
        self.path = root / "usage.sqlite3"
        # Fixed distinct UTC budget dates, independent of machine month boundary.
        self.instant = datetime(2020, 1, 15, 12, tzinfo=timezone.utc)
        self.use(patch.object(j, "now", lambda:self.instant.isoformat(timespec="microseconds")))
        j.initialize_job_ledger(self.path, authorized=True)
        self.handoff = synthetic_handoff()
        self.scope = self.handoff["date_scope"]
        self.approvals = {f"expected_{key}":self.handoff[key] for key in
                          ("plan_sha256","request_sha256","report_sha256")}
        original = j.DatabricksJobLedger(self.path)
        original.register(self.handoff, authorized=True)
        original.reserve_submission(self.scope, expected_request_sha256=self.handoff["request_sha256"], authorized=True)
        original.mark_uncertain(authorized=True)
        self.instant += timedelta(days=1)
        self.previous = j.DatabricksJobLedger(self.path)
        self.previous.reserve_recovery(self.scope, **self.approvals, authorized=True)
        self.previous.confirm_submission(RUN, authorized=True)
        self.before = self.snapshot()
        self.events = self.rows()
        self.control = pc.PipelineControlStore(path=root / "control.sqlite3")
        self.control.initialize()
        self.control_before = self.control.snapshot()
        self.use(patch.object(pc,"PipelineControlStore", return_value=self.control))
        for mod, flag in ((v,"LIVE_TERMINAL_VERIFICATION_READY"), (t,"LIVE_TRANSPORT_READY"),
                          (http,"LIVE_HTTP_TRANSPORT_READY"), (http,"LIVE_OAUTH_SESSION_READY")):
            self.use(patch.object(mod,flag,True))
        self.use(patch.dict(os.environ, {v.AUTHORIZATION_ENV:"true",t.AUTHORIZATION_ENV:"true",h.AUTHORIZATION_ENV:"true"}))
        self.connection = Mock()
        self.factory = self.use(patch.object(http_client,"HTTPSConnection",return_value=self.connection))
        self.response("TERMINATED","SUCCESS")

    def snapshot(self):
        return j.DatabricksJobLedger(self.path).snapshot()

    def rows(self):
        with j.transaction(self.path) as db:
            return db.execute("SELECT * FROM events ORDER BY seq").fetchall()

    def response(self, lifecycle, result=None, *, job_id=h.JOB_ID, run_id=RUN):
        body = json.dumps(dict(job_id=job_id,run_id=run_id,
                               state=dict(life_cycle_state=lifecycle,result_state=result))).encode()
        resp = Mock(status=200, headers=Message())
        resp.headers.add_header("Content-Type","application/json")
        resp.headers.add_header("Content-Length",str(len(body)))
        resp.getheader.side_effect = resp.headers.get
        resp.read.return_value = body
        self.connection.getresponse.return_value = resp
        return body

    def verify(self, **overrides):
        args = dict(date_scope=self.scope, expected_run_id=RUN, **self.approvals,
                    authorized=True, terminal_authorized=True, owner_exited=True)
        args.update(overrides)
        with http.oauth_session(access_token="offline-fixture-token",
                                expires_at_utc=http._now()+timedelta(minutes=10),
                                workspace_host=http.WORKSPACE_HOST, authorized=True):
            return v.verify_terminal_once(j.DatabricksJobLedger(self.path), **args)

    def assert_blocked_without_request(self):
        self.factory.assert_not_called()
        self.assertEqual(self.snapshot(),self.before)
        self.assertEqual(self.rows(),self.events)

    def assert_consumed(self, status):
        after = self.snapshot()
        old, new = self.before["jobs"][self.scope], after["jobs"][self.scope]
        self.assertEqual(new["status"],status)
        for key in ("owner","created","submission_reserved_at","recovery_reserved_at",
                    "request_sha256","plan_sha256","report_sha256","run_id",
                    "submission_attempts","recovery_attempts","cancel_attempts"):
            self.assertEqual(new[key],old[key],key)
        self.assertEqual(new["monitor_attempts"],1)
        self.assertEqual(after["usage"]["2020-01-15"],[1,0,0])
        self.assertEqual(after["usage"]["2020-01-16"],[1,1,0])
        self.assertEqual(after["usage"]["2020-01"],[2,1,0])
        self.assertEqual(self.rows()[:len(self.events)],self.events)
        self.assertEqual(self.control.snapshot(),self.control_before)
        self.connection.request.assert_called_once()
        self.assertEqual(self.connection.request.call_args.args,
                         ("GET",f"/api/2.2/jobs/runs/get?run_id={RUN}"))
        self.assertIsNone(self.connection.request.call_args.kwargs["body"])
        with self.assertRaises(j.JobLedgerError):
            self.verify()
        self.connection.request.assert_called_once()

    def test_authenticated_success_and_immutable_history(self):
        body = self.response("TERMINATED","SUCCESS")
        result = self.verify()
        self.assertEqual(result.status,"COMPLETED")
        self.assertEqual(result.evidence_sha256,p.sha256(body))
        self.assertTrue(result.provider_authenticated)
        self.assert_consumed("COMPLETED")
        review = self.snapshot()["jobs"][self.scope]["terminal_verification"]
        self.assertEqual(review["evidence_sha256"],p.sha256(body))
        self.assertTrue(review["provider_authenticated"])
        self.assertFalse(self.snapshot()["jobs"][self.scope]["monitor_pending"])
        with self.assertRaises(sqlite3.DatabaseError):
            with j.transaction(self.path,write=True) as db:
                db.execute("DELETE FROM events")

    def test_authenticated_failure(self):
        self.response("TERMINATED","FAILED")
        self.assertEqual(self.verify().status,"FAILED")
        self.assert_consumed("FAILED")

    def test_nonterminal(self):
        self.response("RUNNING")
        with self.assertRaises(v.TerminalVerificationError):
            self.verify()
        self.assert_consumed("UNCERTAIN")

    def test_wrong_job_identity(self):
        self.response("TERMINATED","SUCCESS",job_id=h.JOB_ID+1)
        with self.assertRaises(v.TerminalVerificationError):
            self.verify()
        self.assert_consumed("UNCERTAIN")

    def test_wrong_run_identity(self):
        self.response("TERMINATED","SUCCESS",run_id=RUN+1)
        with self.assertRaises(v.TerminalVerificationError):
            self.verify()
        self.assert_consumed("UNCERTAIN")

    def test_transport_error(self):
        self.connection.getresponse.side_effect = OSError("private raw error")
        with self.assertRaisesRegex(v.TerminalVerificationError,"Do not retry"):
            self.verify()
        self.assert_consumed("UNCERTAIN")

    def test_authorization_and_checksum_rejections(self):
        for override in (dict(authorized=1),dict(terminal_authorized=False),dict(owner_exited=False),
                         dict(expected_run_id=RUN+1),dict(expected_plan_sha256="c"*64),
                         dict(expected_request_sha256="c"*64),dict(expected_report_sha256="c"*64)):
            with self.subTest(override=override):
                with self.assertRaises((v.TerminalVerificationError,j.JobLedgerError)):
                    self.verify(**override)
                self.assert_blocked_without_request()

    def test_disabled_gate(self):
        with patch.object(v,"LIVE_TERMINAL_VERIFICATION_READY",False):
            with self.assertRaises(v.TerminalVerificationError):
                self.verify()
        self.assert_blocked_without_request()

    def test_unpaused_blocked(self):
        with patch.object(self.control,"snapshot",return_value=Mock(paused=False)):
            with self.assertRaises(v.TerminalVerificationError):
                self.verify()
        self.assert_blocked_without_request()

    def test_daily_and_monthly_budget(self):
        for key in ("DAILY_LIMITS","MONTHLY_LIMITS"):
            with patch.object(j,key,(31,0,31)):
                with self.assertRaisesRegex(j.JobLedgerError,"budget exceeded"):
                    self.verify()
            self.assert_blocked_without_request()

    def test_crash_reservation_blocks_old_owner_and_reentry(self):
        ledger = j.DatabricksJobLedger(self.path)
        ledger.reserve_terminal_verification(self.scope,RUN,**self.approvals,
                                             authorized=True,owner_exited=True)
        self.assertEqual(self.snapshot()["jobs"][self.scope]["terminal_verification"]["status"],"RESERVED")
        for operation in (self.previous.reserve_monitor,self.previous.complete,self.previous.reserve_cancel):
            with self.assertRaises(j.JobLedgerError):
                operation(RUN,authorized=True)
        with self.assertRaises(j.JobLedgerError):
            self.verify()
        self.factory.assert_not_called()

    def test_original_deadline_not_elapsed(self):
        # Simulates a reservation shortly before midnight and recovery just
        # after midnight, without relaxing the production deadline constant.
        with patch.object(j,"MONITOR_TIMEOUT_SECONDS", 2 * 86400):
            with self.assertRaisesRegex(j.JobLedgerError,"deadline has not elapsed"):
                self.verify()
        self.assert_blocked_without_request()

    def test_interrupt_consumes_reservation(self):
        self.connection.getresponse.side_effect = KeyboardInterrupt()
        with self.assertRaises(KeyboardInterrupt):
            self.verify()
        self.assert_consumed("UNCERTAIN")

    def test_legacy_manual_reconciliation_still_nonmutating_status(self):
        from databricks_integration import job_reconciliation as r
        body = self.response("TERMINATED","SUCCESS")
        fresh = j.DatabricksJobLedger(self.path)
        outcome = r.record_reconciliation(
            fresh, date_scope=self.scope,
            expected_request_sha256=self.handoff["request_sha256"],
            expected_plan_sha256=self.handoff["plan_sha256"],
            response=body, expected_evidence_sha256=p.sha256(body),
            operator_attested=True, authorized=True,
        )
        current = self.snapshot()["jobs"][self.scope]
        self.assertFalse(outcome.provider_authenticated)
        self.assertEqual(current["status"],"SUBMITTED")
        self.assertFalse(current["manual_reconciliation"]["execution_block_released"])
        self.assertEqual(self.snapshot()["usage"],self.before["usage"])
        with self.assertRaises(j.JobLedgerError):
            self.verify()
        self.factory.assert_not_called()

    def test_missing_oauth_does_not_reserve(self):
        with self.assertRaises(t.JobTransportError):
            v.verify_terminal_once(j.DatabricksJobLedger(self.path),date_scope=self.scope,
                                   expected_run_id=RUN,**self.approvals,authorized=True,
                                   terminal_authorized=True,owner_exited=True)
        self.assert_blocked_without_request()


if __name__ == "__main__":
    unittest.main()
