"""Focused offline tests. HTTP, provider work and production stores are mocked."""

import os
import tempfile
import unittest
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, patch

from notifications import callback_receiver as cr
from notifications import controls as c
from notifications import scheduler as s
from notifications import scheduler_dispatcher as sd


class ControlReplyTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name) / "replay.sqlite3"
        self.ledger = cr.CallbackReplayLedger(self.path)
        self.ledger.initialize()
        self.update = {
            "update_id": 42,
            "message": {
                "message_id": 1,
                "date": 1700000000,
                "from": {"id": 123, "is_bot": False},
                "chat": {"id": 123, "type": "private"},
                "text": "/stop_notifications",
            },
        }
        self.control = c.ControlResult(
            status="APPLIED",
            message="Automatic notifications paused.",
            action=c.ControlAction.STOP_NOTIFICATIONS,
            state_changed=True,
        )

        def use(p):
            self.addCleanup(p.stop)
            return p.start()

        use(
            patch.dict(
                os.environ,
                {
                    c.ADMIN_USER_ENV: "123",
                    c.ADMIN_CHAT_ENV: "123",
                    cr.CONTROL_REPLY_AUTHORIZATION_ENV: "true",
                },
            )
        )
        use(
            patch.object(
                cr,
                "receiver_authorized",
                side_effect=lambda *, authorized=False, transport_authenticated=False: authorized
                is True
                and transport_authenticated is True,
            )
        )
        use(patch.object(cr, "LIVE_CONTROL_REPLIES_READY", True))
        use(patch.object(cr.transport, "transport_authorized", return_value=True))
        use(patch.object(cr.budget, "budget_authorized", return_value=True))
        self.execute_control = use(
            patch.object(c, "execute_notification_control", return_value=self.control)
        )
        self.build = use(
            patch.object(cr.transport, "build_message_payload", return_value={})
        )
        self.send = use(
            patch.object(
                cr.transport,
                "execute_request",
                return_value=SimpleNamespace(
                    status="SUCCESS", request_attempted=True, result={"message_id": 7}
                ),
            )
        )

    def receive(self, *, authorized=True, authenticated=True):
        return cr.receive_update(
            self.update,
            replay_ledger=cr.CallbackReplayLedger(self.path),
            preferences=SimpleNamespace(
                snapshot=lambda: SimpleNamespace(notifications_enabled=False)
            ),
            authorized=authorized,
            transport_authenticated=authenticated,
        )

    def test_direct_confirmation_while_notifications_paused_and_duplicate(self):
        # Reopen the durable replay ledger to exercise restart behavior.
        reply = self.receive()
        self.assertEqual((reply.status, reply.reply_status), ("APPLIED", "SENT"))
        self.assertTrue(reply.reply_request_attempted)
        self.assertEqual(self.receive().status, "DUPLICATE_BLOCKED")
        self.execute_control.assert_called_once()
        self.send.assert_called_once()

    def test_uncertain_confirmation_does_not_reexecute_command(self):
        self.send.side_effect = RuntimeError("synthetic transport fault")
        reply = self.receive()
        self.assertEqual(reply.status, "APPLIED")
        self.assertEqual(reply.reply_status, "UNCERTAIN")
        self.assertIsNone(reply.reply_request_attempted)
        self.assertEqual(self.receive().status, "DUPLICATE_BLOCKED")
        self.execute_control.assert_called_once()
        self.send.assert_called_once()

    def test_unauthenticated_or_wrong_admin_cannot_send_or_apply(self):
        self.assertEqual(self.receive(authenticated=False).status, "BLOCKED")
        self.assertEqual(self.receive(authorized=False).status, "BLOCKED")
        self.update["message"]["chat"]["id"] = 999
        self.update["message"]["from"]["id"] = 999
        self.assertEqual(self.receive().status, "UNAUTHORIZED")
        self.execute_control.assert_not_called()
        self.send.assert_not_called()

    def test_reply_gate_and_budget_do_not_disable_control(self):
        with patch.object(cr.budget, "budget_authorized", return_value=False):
            result = self.receive()
        self.assertEqual((result.status, result.reply_status), ("APPLIED", "BLOCKED"))
        self.send.assert_not_called()
        self.execute_control.assert_called_once()

    def test_manual_report_owns_its_own_delivery(self):
        self.update["message"]["text"] = "/daily_report"
        with patch.object(
            cr.mc,
            "execute_manual_command",
            return_value=c.ControlResult(
                status="APPLIED",
                message="Report delivered.",
                action=c.ControlAction.DAILY_REPORT,
            ),
        ) as manual:
            result = self.receive()
        self.assertEqual(
            (result.status, result.reply_status), ("APPLIED", "NOT_REQUESTED")
        )
        manual.assert_called_once()
        self.send.assert_not_called()
        self.execute_control.assert_not_called()


class DispatcherTests(unittest.TestCase):
    def setUp(self):
        # A deterministic current slot. All external work is patched.
        self.now = datetime(2026, 12, 31, 3, 0, 5, tzinfo=timezone.utc)
        self.schedule = s.build_schedule(now=self.now, pipeline_paused=True)
        self.task = next(
            t
            for t in self.schedule["due_tasks"]
            if t.operation is s.ScheduledOperation.RESOURCE_MONITORING
        )

    def test_monitoring_gate_independent_of_telegram(self):
        with patch.object(sd.rm, "LIVE_MONITORING_CYCLE_READY", True), patch.dict(
            os.environ, {sd.rm.AUTHORIZATION_ENV: "true"}
        ), patch.object(sd.rm, "cycle_authorized", return_value=False):
            self.assertTrue(
                sd.operation_ready(s.ScheduledOperation.RESOURCE_MONITORING)
            )
            self.assertFalse(sd.monitoring_authorized(authorized=False))

    def monitor(
        self,
        *,
        cycle_status="COMPLETED",
        alert_enabled=False,
        alerts_authorized=True,
        review=False
    ):
        response = {
            "status": cycle_status,
            "monitoring": {"status": "PARTIAL"},
            "delivery": {"status": "NOT_REQUESTED"},
            "manual_review_required": review,
        }
        with patch.object(sd, "dispatcher_authorized", return_value=True), patch.object(
            sd, "monitoring_authorized", return_value=True
        ), patch.object(sd.ledger, "validate_task"), patch.object(
            sd.refresh, "refresh_authorized", return_value=True
        ), patch.object(
            sd.rm, "cycle_authorized", return_value=alerts_authorized
        ), patch.object(
            sd.prefs,
            "NotificationPreferenceStore",
            return_value=SimpleNamespace(
                snapshot=lambda: SimpleNamespace(notifications_enabled=alert_enabled)
            ),
        ), patch.object(
            sd.rm, "run_monitoring_cycle", return_value=response
        ) as run, patch.object(
            sd, "_record_operation_heartbeat", return_value={"status": "RECORDED"}
        ) as heartbeat:
            result = sd.execute_operation(self.task, authorized=True)
        return result, run, heartbeat

    def test_paused_delivery_does_not_consume_transitions_or_skip_refresh(self):
        result, run, heartbeat = self.monitor(alert_enabled=False)
        run.assert_called_once_with(
            persist_transitions=False,
            deliver_alerts=False,
            refresh_providers=True,
            authorized=True,
        )
        heartbeat.assert_called_once_with("resource_monitor", authorized=True)
        self.assertEqual(result["alert_delivery_mode"], "SUPPRESSED")

    def test_unavailable_alert_authorization_does_not_skip_refresh(self):
        result, run, _ = self.monitor(alerts_authorized=False)
        run.assert_called_once_with(
            persist_transitions=False,
            deliver_alerts=False,
            refresh_providers=True,
            authorized=True,
        )
        self.assertEqual(result["alert_delivery_mode"], "NOT_AUTHORIZED")

    def test_provider_review_does_not_turn_whole_monitor_into_unknown_attempt(self):
        result, run, _ = self.monitor(
            cycle_status="PROVIDER_REFRESH_REVIEW_REQUIRED",
            alert_enabled=True,
            review=True,
        )
        run.assert_called_once_with(
            persist_transitions=True,
            deliver_alerts=True,
            refresh_providers=True,
            authorized=True,
        )
        self.assertEqual(result["status"], "FAILED")
        self.assertTrue(result["manual_review_required"])

    def test_completed_poll_with_ack_failure_does_not_reclassify_control(self):
        @dataclass
        class Poll:
            status: str = "COMPLETED"
            manual_review_required: bool = False
            acknowledgement_failures: int = 1

        task = next(
            t
            for t in self.schedule["due_tasks"]
            if t.operation is s.ScheduledOperation.TELEGRAM_POLLING
        )
        with patch.object(sd, "dispatcher_authorized", return_value=True), patch.object(
            sd, "operation_ready", return_value=True
        ), patch.object(sd.ledger, "validate_task"), patch.object(
            sd.tp, "poll_once", return_value=Poll()
        ), patch.object(
            sd.tp, "PollingStateStore"
        ), patch.object(
            sd.cr, "CallbackReplayLedger"
        ), patch.object(
            sd.prefs, "NotificationPreferenceStore"
        ), patch.object(
            sd, "_record_operation_heartbeat", return_value={"status": "RECORDED"}
        ):
            result = sd.execute_operation(task, authorized=True)
        self.assertEqual(result["status"], "COMPLETED")
        self.assertTrue(result["manual_review_required"])

    def test_shutdown_guard_does_not_reserve_or_invoke(self):
        with patch.object(sd, "dispatcher_authorized", return_value=True), patch.object(
            sd,
            "read_pipeline_state",
            return_value={"status": "AVAILABLE", "paused": True},
        ), patch.object(s, "utc_now", return_value=self.now), patch.object(
            sd, "dispatch_task"
        ) as dispatch:
            result = sd.run_scheduler_cycle(
                execute=True, authorized=True, stop_requested=lambda: True
            )
        self.assertEqual(result["status"], "SHUTDOWN_REQUESTED")
        self.assertEqual(result["reserved_operations"], 0)
        dispatch.assert_not_called()

    def test_clock_regression_stops_new_dispatch(self):
        with patch.object(sd, "dispatcher_authorized", return_value=True), patch.object(
            sd,
            "read_pipeline_state",
            return_value={"status": "AVAILABLE", "paused": True},
        ), patch.object(
            s,
            "utc_now",
            side_effect=[self.now, self.now - timedelta(seconds=1), self.now],
        ), patch.object(
            sd, "dispatch_task"
        ) as dispatch:
            result = sd.run_scheduler_cycle(execute=True, authorized=True)
        self.assertEqual(result["status"], "CLOCK_REGRESSION")
        self.assertTrue(result["manual_review_required"])
        dispatch.assert_not_called()


if __name__ == "__main__":
    unittest.main()
