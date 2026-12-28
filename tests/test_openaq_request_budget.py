"""Offline tests for shared OpenAQ request-budget protection."""

from concurrent.futures import ThreadPoolExecutor

import pytest

from openaq_request_budget import (
    OpenAQRequestBudget,
    RequestAuthorizationError,
    RequestBudgetExceeded,
    METADATA_STAGE,
    MEASUREMENT_STAGE,
)

# ============================================================
# INITIALIZATION AND CONFIGURATION
# ============================================================


def test_default_configuration():
    budget = OpenAQRequestBudget()
    state = budget.snapshot()

    assert state["authorized"] is False
    assert state["metadata_limit"] == 20
    assert state["measurement_limit"] == 30
    assert state["total_limit"] == 50
    assert state["total_reserved"] == 0
    assert state["total_remaining"] == 50


@pytest.mark.parametrize(
    "field,maximum",
    [
        ("metadata_limit", 20),
        ("measurement_limit", 30),
        ("total_limit", 50),
    ],
)
@pytest.mark.parametrize(
    "value",
    [0, -1, True, False, 1.5, "10", None],
)
def test_invalid_limits(field, maximum, value):
    with pytest.raises(ValueError):
        OpenAQRequestBudget(**{field: value})


@pytest.mark.parametrize(
    "field,value",
    [
        ("metadata_limit", 21),
        ("measurement_limit", 31),
        ("total_limit", 51),
    ],
)
def test_limits_above_approved_maximum(field, value):
    with pytest.raises(ValueError):
        OpenAQRequestBudget(**{field: value})


@pytest.mark.parametrize(
    "value",
    [0, 1, "true", None, [], {}],
)
def test_invalid_authorization(value):
    with pytest.raises(ValueError):
        OpenAQRequestBudget(authorized=value)


def test_metadata_limit_exceeds_total():
    with pytest.raises(ValueError):
        OpenAQRequestBudget(
            metadata_limit=20,
            measurement_limit=5,
            total_limit=10,
        )


def test_measurement_limit_exceeds_total():
    with pytest.raises(ValueError):
        OpenAQRequestBudget(
            metadata_limit=5,
            measurement_limit=30,
            total_limit=10,
        )


# ============================================================
# AUTHORIZATION PROTECTION
# ============================================================


@pytest.mark.parametrize(
    "stage",
    [METADATA_STAGE, MEASUREMENT_STAGE],
)
def test_unauthorized_reservation(stage):
    budget = OpenAQRequestBudget()
    before = budget.snapshot()

    with pytest.raises(RequestAuthorizationError):
        budget.reserve(stage)

    assert budget.snapshot() == before


@pytest.mark.parametrize(
    "stage",
    ["", "unknown", None, 1, True, [], {}],
)
def test_invalid_stage(stage):
    budget = OpenAQRequestBudget(authorized=True)
    before = budget.snapshot()

    with pytest.raises(ValueError):
        budget.reserve(stage)

    assert budget.snapshot() == before


# ============================================================
# REQUEST ACCOUNTING
# ============================================================


def test_metadata_reservation():
    budget = OpenAQRequestBudget(authorized=True)
    state = budget.reserve(METADATA_STAGE)

    assert state["metadata_reserved"] == 1
    assert state["metadata_remaining"] == 19
    assert state["measurement_reserved"] == 0
    assert state["total_reserved"] == 1
    assert state["total_remaining"] == 49


def test_measurement_reservation():
    budget = OpenAQRequestBudget(authorized=True)
    state = budget.reserve(MEASUREMENT_STAGE)

    assert state["measurement_reserved"] == 1
    assert state["measurement_remaining"] == 29
    assert state["metadata_reserved"] == 0
    assert state["total_reserved"] == 1
    assert state["total_remaining"] == 49


def test_mixed_reservations():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(10):
        budget.reserve(METADATA_STAGE)
        budget.reserve(MEASUREMENT_STAGE)

    state = budget.snapshot()

    assert state["metadata_reserved"] == 10
    assert state["measurement_reserved"] == 10
    assert state["total_reserved"] == 20
    assert state["total_remaining"] == 30


# ============================================================
# BUDGET EXHAUSTION
# ============================================================


@pytest.mark.parametrize(
    "stage,limit",
    [
        (METADATA_STAGE, 20),
        (MEASUREMENT_STAGE, 30),
    ],
)
def test_stage_budget_exhaustion(stage, limit):
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(limit):
        budget.reserve(stage)

    before = budget.snapshot()

    with pytest.raises(RequestBudgetExceeded):
        budget.reserve(stage)

    assert budget.snapshot() == before


def test_other_stage_remains_available():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(20):
        budget.reserve(METADATA_STAGE)

    state = budget.reserve(MEASUREMENT_STAGE)

    assert state["metadata_reserved"] == 20
    assert state["measurement_reserved"] == 1
    assert state["total_reserved"] == 21


def test_total_budget_exhaustion():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(20):
        budget.reserve(METADATA_STAGE)

    for _ in range(30):
        budget.reserve(MEASUREMENT_STAGE)

    before = budget.snapshot()

    assert before["total_reserved"] == 50
    assert before["total_remaining"] == 0
    assert before["metadata_remaining"] == 0
    assert before["measurement_remaining"] == 0

    for stage in (METADATA_STAGE, MEASUREMENT_STAGE):
        with pytest.raises(RequestBudgetExceeded):
            budget.reserve(stage)

    assert budget.snapshot() == before


def test_smaller_custom_total_budget():
    budget = OpenAQRequestBudget(
        metadata_limit=8,
        measurement_limit=8,
        total_limit=10,
        authorized=True,
    )

    for _ in range(6):
        budget.reserve(METADATA_STAGE)

    for _ in range(4):
        budget.reserve(MEASUREMENT_STAGE)

    state = budget.snapshot()

    assert state["total_reserved"] == 10
    assert state["total_remaining"] == 0
    assert state["metadata_remaining"] == 0
    assert state["measurement_remaining"] == 0

    with pytest.raises(RequestBudgetExceeded):
        budget.reserve(MEASUREMENT_STAGE)


# ============================================================
# FAILED REQUEST AND RETRY ACCOUNTING
# ============================================================


def test_failed_attempt_is_not_refunded():
    budget = OpenAQRequestBudget(authorized=True)

    budget.reserve(MEASUREMENT_STAGE)

    try:
        raise TimeoutError("Synthetic timeout")
    except TimeoutError:
        pass

    assert budget.snapshot()["total_reserved"] == 1

    budget.reserve(MEASUREMENT_STAGE)

    assert budget.snapshot()["total_reserved"] == 2


def test_retry_attempts_consume_budget():
    budget = OpenAQRequestBudget(authorized=True)

    for _ in range(3):
        budget.reserve(MEASUREMENT_STAGE)

    state = budget.snapshot()

    assert state["measurement_reserved"] == 3
    assert state["measurement_remaining"] == 27
    assert state["total_remaining"] == 47


# ============================================================
# SNAPSHOT AND REVOCATION
# ============================================================


def test_snapshot_is_independent():
    budget = OpenAQRequestBudget(authorized=True)

    state = budget.snapshot()

    state["total_remaining"] = 999
    state["metadata_reserved"] = 999
    state["authorized"] = False

    actual = budget.snapshot()

    assert actual["total_remaining"] == 50
    assert actual["metadata_reserved"] == 0
    assert actual["authorized"] is True


def test_reservation_snapshot_is_independent():
    budget = OpenAQRequestBudget(authorized=True)

    state = budget.reserve(METADATA_STAGE)
    state["total_reserved"] = 999

    assert budget.snapshot()["total_reserved"] == 1


def test_revocation_preserves_reservations():
    budget = OpenAQRequestBudget(authorized=True)

    budget.reserve(METADATA_STAGE)
    budget.reserve(MEASUREMENT_STAGE)

    state = budget.revoke()

    assert state["authorized"] is False
    assert state["total_reserved"] == 2
    assert state["total_remaining"] == 48


@pytest.mark.parametrize(
    "stage",
    [METADATA_STAGE, MEASUREMENT_STAGE],
)
def test_revoked_budget_blocks_requests(stage):
    budget = OpenAQRequestBudget(authorized=True)
    budget.revoke()

    before = budget.snapshot()

    with pytest.raises(RequestAuthorizationError):
        budget.reserve(stage)

    assert budget.snapshot() == before


def test_repeated_revocation_is_safe():
    budget = OpenAQRequestBudget(authorized=True)

    first = budget.revoke()
    second = budget.revoke()

    assert first == second


# ============================================================
# THREAD SAFETY
# ============================================================


@pytest.mark.parametrize(
    "stage,limit",
    [
        (METADATA_STAGE, 20),
        (MEASUREMENT_STAGE, 30),
    ],
)
def test_concurrent_stage_reservations(stage, limit):
    budget = OpenAQRequestBudget(authorized=True)

    def reserve_attempt(_):
        try:
            budget.reserve(stage)
            return True
        except RequestBudgetExceeded:
            return False

    with ThreadPoolExecutor(max_workers=16) as executor:
        results = list(executor.map(reserve_attempt, range(100)))

    assert sum(results) == limit
    assert results.count(False) == 100 - limit
    assert budget.snapshot()["total_reserved"] == limit


def test_concurrent_shared_budget():
    budget = OpenAQRequestBudget(authorized=True)

    stages = [METADATA_STAGE, MEASUREMENT_STAGE] * 100

    def reserve_attempt(stage):
        try:
            budget.reserve(stage)
            return True
        except RequestBudgetExceeded:
            return False

    with ThreadPoolExecutor(max_workers=16) as executor:
        results = list(executor.map(reserve_attempt, stages))

    state = budget.snapshot()

    assert sum(results) == 50
    assert results.count(False) == 150

    assert state["metadata_reserved"] == 20
    assert state["measurement_reserved"] == 30
    assert state["total_reserved"] == 50
    assert state["total_remaining"] == 0
