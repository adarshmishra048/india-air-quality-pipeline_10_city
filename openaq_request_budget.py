
"""Shared request-budget protection for OpenAQ development ingestion."""

from threading import Lock
from types import MappingProxyType

# ============================================================
# CONFIGURATION
# ============================================================

METADATA_REQUEST_LIMIT = 20
MEASUREMENT_REQUEST_LIMIT = 30
TOTAL_REQUEST_LIMIT = 50

METADATA_STAGE = "metadata"
MEASUREMENT_STAGE = "measurements"


# ============================================================
# CUSTOM EXCEPTIONS
# ============================================================


class RequestBudgetError(RuntimeError):
    """Base exception for request-budget violations."""


class RequestAuthorizationError(RequestBudgetError):
    """Raised when request reservations are not authorized."""


class RequestBudgetExceeded(RequestBudgetError):
    """Raised when a request budget has been exhausted."""


# ============================================================
# SHARED REQUEST BUDGET
# ============================================================


class OpenAQRequestBudget:
    """Thread-safe, per-run request budget.

    Every request attempt must be reserved before transmission.
    Failed requests and retries consume the budget.
    Reservations are never refunded.

    An optional persistent ledger enforces cumulative UTC
    daily and monthly request limits across cooperating processes.
    """

    def __init__(
        self,
        *,
        metadata_limit=METADATA_REQUEST_LIMIT,
        measurement_limit=MEASUREMENT_REQUEST_LIMIT,
        total_limit=TOTAL_REQUEST_LIMIT,
        authorized=False,
        request_ledger=None,
    ):
        self._validate_limit(
            "metadata_limit",
            metadata_limit,
            METADATA_REQUEST_LIMIT,
        )

        self._validate_limit(
            "measurement_limit",
            measurement_limit,
            MEASUREMENT_REQUEST_LIMIT,
        )

        self._validate_limit(
            "total_limit",
            total_limit,
            TOTAL_REQUEST_LIMIT,
        )

        if type(authorized) is not bool:
            raise ValueError("Authorization must be a boolean.")

        if metadata_limit > total_limit:
            raise ValueError("Metadata limit cannot exceed the total limit.")

        if measurement_limit > total_limit:
            raise ValueError("Measurement limit cannot exceed the total limit.")

        # Import lazily to avoid a circular module dependency.
        if request_ledger is not None:
            from openaq_request_ledger import OpenAQRequestLedger

            if not isinstance(
                request_ledger,
                OpenAQRequestLedger,
            ):
                raise TypeError("Invalid persistent OpenAQ request ledger.")

            ledger_snapshot = request_ledger.snapshot()

            if authorized and ledger_snapshot["authorized"] is not True:
                raise RequestAuthorizationError(
                    "Persistent request ledger is not authorized."
                )

        self._request_ledger = request_ledger

        self._limits = MappingProxyType(
            {
                METADATA_STAGE: metadata_limit,
                MEASUREMENT_STAGE: measurement_limit,
            }
        )

        self._total_limit = total_limit
        self._authorized = authorized

        self._reserved = {
            METADATA_STAGE: 0,
            MEASUREMENT_STAGE: 0,
        }

        self._lock = Lock()

    @staticmethod
    def _validate_limit(name, value, maximum):
        if type(value) is not int:
            raise ValueError(f"{name} must be an integer.")

        if not 1 <= value <= maximum:
            raise ValueError(f"{name} must be between 1 and {maximum}.")

    @staticmethod
    def _validate_stage(stage):
        if type(stage) is not str or stage not in (
            METADATA_STAGE,
            MEASUREMENT_STAGE,
        ):
            raise ValueError("Invalid OpenAQ request stage.")

    # --------------------------------------------------------
    # REQUEST RESERVATION
    # --------------------------------------------------------

    def reserve(self, stage):
        """Reserve exactly one request attempt."""

        self._validate_stage(stage)

        with self._lock:

            if not self._authorized:
                raise RequestAuthorizationError(
                    "OpenAQ request reservations are not authorized."
                )

            total_reserved = sum(self._reserved.values())

            if total_reserved >= self._total_limit:
                raise RequestBudgetExceeded(
                    "Total OpenAQ request budget exhausted."
                )

            if self._reserved[stage] >= self._limits[stage]:
                raise RequestBudgetExceeded(
                    f"OpenAQ {stage} request budget exhausted."
                )

            # Persist the cumulative reservation before updating
            # the in-memory counters or permitting transmission.
            #
            # Any ledger error blocks the HTTP request.
            # A committed reservation is never refunded.
            if self._request_ledger is not None:
                self._request_ledger.reserve(stage)

            self._reserved[stage] += 1

            return self._snapshot_unlocked()

    # --------------------------------------------------------
    # BUDGET INSPECTION
    # --------------------------------------------------------

    def _snapshot_unlocked(self):

        total_reserved = sum(self._reserved.values())

        total_remaining = self._total_limit - total_reserved

        return {
            "authorized": self._authorized,
            "metadata_limit": self._limits[METADATA_STAGE],
            "metadata_reserved": self._reserved[METADATA_STAGE],
            "metadata_remaining": min(
                self._limits[METADATA_STAGE]
                - self._reserved[METADATA_STAGE],
                total_remaining,
            ),
            "measurement_limit": self._limits[MEASUREMENT_STAGE],
            "measurement_reserved": self._reserved[MEASUREMENT_STAGE],
            "measurement_remaining": min(
                self._limits[MEASUREMENT_STAGE]
                - self._reserved[MEASUREMENT_STAGE],
                total_remaining,
            ),
            "total_limit": self._total_limit,
            "total_reserved": total_reserved,
            "total_remaining": total_remaining,
        }

    def snapshot(self):
        """Return an independent per-run budget snapshot."""

        with self._lock:
            return self._snapshot_unlocked()

    # --------------------------------------------------------
    # PERSISTENT BUDGET INSPECTION
    # --------------------------------------------------------

    @property
    def persistent_accounting_enabled(self):
        """Indicate whether a persistent ledger is attached."""

        return self._request_ledger is not None

    def cumulative_snapshot(self):
        """Return current cumulative usage, if configured."""

        with self._lock:

            if self._request_ledger is None:
                return None

            result = self._request_ledger.snapshot()

            result["authorized"] = (
                self._authorized
                and result["authorized"]
            )

            return result

    # --------------------------------------------------------
    # AUTHORIZATION REVOCATION
    # --------------------------------------------------------

    def revoke(self):
        """Permanently disable reservations for this instance."""

        with self._lock:
            self._authorized = False

            return self._snapshot_unlocked()
