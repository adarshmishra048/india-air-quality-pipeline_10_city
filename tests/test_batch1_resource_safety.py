"""Focused, offline regression tests for Batch 1. No network or real ledgers."""

import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from notifications import resource_monitor as rm
from notifications import resource_enforcement as e
from notifications import provider_usage_refresh as r


def budget(now, daily, monthly):
    def usage(used, limit):
        return {
            "status": "AVAILABLE",
            "used": used,
            "limit": limit,
            "unit": "requests",
            "observed_at_utc": now.isoformat(),
        }

    daily_entries = {key: usage(*val) for key, val in daily.items()}
    monthly_entries = {key: usage(*val) for key, val in monthly.items()}
    return {
        "source": "LOCAL_LEDGER",
        "utc_day": now.date().isoformat(),
        "utc_month": now.strftime("%Y-%m"),
        "collected_at_utc": now.isoformat(),
        "collection_status": {"supabase_management": "AVAILABLE"},
        "daily_budgets": daily_entries,
        "monthly_budgets": monthly_entries,
    }


class CapacityTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 12, 31, 6, 0, tzinfo=timezone.utc)

    def test_cache_hit_does_not_require_catalog_allowance(self):
        daily = {
            "supabase_management_requests": (232, 241),
            "supabase_usage_requests": (231, 240),
            "supabase_catalog_requests": (1, 1),
        }
        monthly = {
            "supabase_management_requests": (232, 7471),
            "supabase_usage_requests": (231, 7440),
            "supabase_catalog_requests": (1, 31),
        }
        budgets = budget(self.now, daily, monthly)
        self.assertTrue(
            e.check_monitoring_capacity("supabase", budgets=budgets, now=self.now)
        )
        with self.assertRaises(e.ResourceEnforcementError):
            e.check_monitoring_capacity(
                "supabase", catalog_required=True, budgets=budgets, now=self.now
            )

    def test_monthly_shortage_and_stale_evidence_block(self):
        daily = {
            "supabase_management_requests": (0, 241),
            "supabase_usage_requests": (0, 240),
        }
        monthly = {
            "supabase_management_requests": (7463, 7471),
            "supabase_usage_requests": (7432, 7440),
        }
        budgets = budget(self.now, daily, monthly)
        with self.assertRaises(e.ResourceEnforcementError):
            e.check_monitoring_capacity("supabase", budgets=budgets, now=self.now)
        monthly = {
            "supabase_management_requests": (1, 7471),
            "supabase_usage_requests": (1, 7440),
        }
        budgets = budget(self.now, daily, monthly)
        with self.assertRaises(e.ResourceEnforcementError):
            e.check_monitoring_capacity(
                "supabase", budgets=budgets, now=self.now + timedelta(seconds=61)
            )

    def test_missing_evidence_does_not_mean_zero(self):
        budgets = budget(self.now, {}, {})
        with self.assertRaises(e.ResourceEnforcementError):
            e.check_monitoring_capacity("supabase", budgets=budgets, now=self.now)

    def test_openaq_unverified_scope_blocks_before_reading_budgets(self):
        with patch.object(e, "LIVE_OPENAQ_QUOTA_SCOPE_VERIFIED", False), patch.object(
            e.rc,
            "collect_local_budget_resources",
            side_effect=AssertionError("unexpected read"),
        ):
            result = e.scheduled_extraction_decision()
        self.assertFalse(result["eligible_for_further_checks"])
        self.assertFalse(result["execution_authorized"])

    def test_github_unverified_api_amount_cannot_be_allowance(self):
        metric = rm.ResourceMetric(
            provider=rm.Provider.GITHUB_ACTIONS,
            metric="github_actions_compute",
            used=0,
            limit=1,
            unit="USD",
            source=rm.EvidenceSource.PROVIDER_API,
            observed_at_utc=self.now.isoformat(),
            billing_period_start=self.now.replace(day=1, hour=0).isoformat(),
            billing_period_end=datetime(2027, 1, 1, tzinfo=timezone.utc).isoformat(),
        )
        decision = rm.evaluate_metric(metric, now=self.now)
        self.assertFalse(decision.new_operations_allowed)


class RefreshJournalTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.store = r.ProviderRefreshStore(Path(self.temp.name) / "history.sqlite3")
        self.store.initialize()
        self.now = rm.utc_now()
        self.slot = r.hour_slot(self.now)

    def test_denied_refresh_is_read_only(self):
        before = self.store.snapshot()
        with patch.object(r, "refresh_authorized", return_value=False), patch.object(
            r, "_prepare", side_effect=AssertionError("unexpected provider")
        ):
            result = r.refresh_provider_usage(store=self.store, authorized=False)
        self.assertEqual(result["status"], "BLOCKED")
        self.assertEqual(result["cloud_requests"], 0)
        self.assertEqual(before, self.store.snapshot())

    def test_duplicate_and_pending_protection(self):
        with patch.object(r, "refresh_authorized", return_value=True):
            self.assertEqual(
                self.store.reserve("supabase", self.slot, authorized=True), "RESERVED"
            )
            self.assertEqual(
                self.store.reserve("supabase", self.slot, authorized=True),
                "UNRESOLVED_BLOCKED",
            )
            self.assertEqual(
                self.store.reserve("github_actions", self.slot, authorized=True),
                "RESERVED",
            )
            self.store.record_outcome(
                "github_actions", self.slot, "COMPLETED_UNVERIFIED"
            )
            self.assertEqual(
                self.store.reserve("github_actions", self.slot, authorized=True),
                "DUPLICATE_BLOCKED",
            )
        self.assertEqual(self.store.snapshot()["unresolved"], 1)

    def test_failure_blocks_next_hour_independently(self):
        next_hour = self.now + timedelta(hours=1)
        with patch.object(r, "refresh_authorized", return_value=True):
            self.store.reserve("supabase", self.slot, authorized=True)
            self.store.record_outcome("supabase", self.slot, "REVIEW_REQUIRED")
            with patch.object(r.rm, "utc_now", return_value=next_hour):
                self.assertEqual(
                    self.store.reserve(
                        "supabase", r.hour_slot(next_hour), authorized=True
                    ),
                    "UNRESOLVED_BLOCKED",
                )
                self.assertEqual(
                    self.store.reserve(
                        "github_actions", r.hour_slot(next_hour), authorized=True
                    ),
                    "RESERVED",
                )

    def test_simulated_collectors_invoked_once(self):
        def completed(provider):
            return {
                "provider": provider,
                "status": (
                    "COLLECTED_UNVERIFIED"
                    if provider == "supabase"
                    else "COLLECTED_AND_RECORDED_UNVERIFIED"
                ),
                "evidence_persisted": True,
                "execution_authorized": False,
                "new_operations_allowed": False,
                "provider_billing_verified": False,
                "manual_review_required": False,
            }

        transports = {name: Mock(return_value=completed(name)) for name in r.PROVIDERS}
        with patch.object(r, "refresh_authorized", return_value=True), patch.object(
            r, "_prepare", side_effect=lambda provider, now: transports[provider]
        ), patch.object(r.rm, "utc_now", return_value=self.now + timedelta(seconds=1)):
            first = r.refresh_provider_usage(store=self.store, authorized=True)
            second = r.refresh_provider_usage(store=self.store, authorized=True)
        self.assertEqual(first["status"], "COMPLETED")
        self.assertIsNone(first["cloud_requests"])  # Never invent request counts.
        self.assertEqual(set(second["providers"].values()), {"DUPLICATE_BLOCKED"})
        self.assertEqual(second["cloud_requests"], 0)
        for mocked in transports.values():
            mocked.assert_called_once_with()


if __name__ == "__main__":
    unittest.main()
