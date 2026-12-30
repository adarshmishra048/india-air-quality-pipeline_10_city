"""Offline dynamic HTTP request guard tests."""

from datetime import timedelta
from types import SimpleNamespace

import pytest

from databricks_integration import (
    notebook_request_guard as g,
)

from databricks_integration import job_transport

from tests.test_notebook_parameters import (
    plan,
    parameters,
    prohibit_cloud_execution,
)


@pytest.fixture
def guard(parameters):

    return g.DownloadRequestGuard(
        parameters,
        reservation_date=(g.utc_now().date().isoformat()),
    )


@pytest.fixture
def key(guard):

    return sorted(guard.allowed_keys)[0]


def request(guard, key, method="GET"):

    return SimpleNamespace(
        method=method,
        url=guard.expected_url(key),
    )


def test_initial_state(guard):

    state = guard.snapshot()

    assert state["allowed_objects"] == 10

    assert state["attempted_objects"] == 0

    assert state["observed_http_sends"] == 0

    assert state["confirmed_objects"] == 0

    assert state["remaining_attempts"] == 10

    assert state["execution_authorized"] is False


def test_valid_request(guard, key):

    guard.arm(key)

    guard.check(request(guard, key))

    guard.require_single_send()

    guard.confirm_verified_object(key)

    assert guard.attempted_keys == {key}

    assert guard.sent_keys == {key}

    assert guard.confirmed_keys == {key}

    assert guard.snapshot()["armed"] is False


def test_all_ten_requests(guard):

    for key in sorted(guard.allowed_keys):

        guard.arm(key)

        guard.check(request(guard, key))

        guard.confirm_verified_object(key)

    guard.require_complete()

    state = guard.snapshot()

    assert state["attempted_objects"] == 10

    assert state["observed_http_sends"] == 10

    assert state["confirmed_objects"] == 10

    assert state["remaining_attempts"] == 0


def test_unarmed_request(guard, key):

    with pytest.raises(g.NotebookRequestError):

        guard.check(request(guard, key))

    assert guard.snapshot()["blocked"] is True


@pytest.mark.parametrize(
    "method",
    [
        "PUT",
        "DELETE",
        "HEAD",
        "POST",
        "PATCH",
        "OPTIONS",
        "get",
        None,
    ],
)
def test_forbidden_methods(
    guard,
    key,
    method,
):

    guard.arm(key)

    with pytest.raises(g.NotebookRequestError):

        guard.check(request(guard, key, method))

    assert len(guard.sent_keys) == 0

    assert guard.snapshot()["blocked"] is True


@pytest.mark.parametrize(
    "suffix",
    [
        "?unexpected=true",
        "?versionId=123",
        "#fragment",
        "/",
        "%00",
        " ",
    ],
)
def test_modified_url(
    guard,
    key,
    suffix,
):

    guard.arm(key)

    modified = request(guard, key)

    modified.url += suffix

    with pytest.raises(g.NotebookRequestError):

        guard.check(modified)

    assert len(guard.sent_keys) == 0


@pytest.mark.parametrize(
    "url",
    [
        "https://example.com/object.json.gz",
        "http://example.com/object.json.gz",
        "https://localhost/object.json.gz",
        "https://127.0.0.1/object.json.gz",
        "",
        None,
    ],
)
def test_wrong_destination(
    guard,
    key,
    url,
):

    guard.arm(key)

    with pytest.raises(g.NotebookRequestError):

        guard.check(
            SimpleNamespace(
                method="GET",
                url=url,
            )
        )


@pytest.mark.parametrize(
    "invalid_key",
    [
        "unauthorized/object.json.gz",
        "../object.json.gz",
        "",
        None,
        123,
        [],
    ],
)
def test_unknown_key(
    guard,
    invalid_key,
):

    with pytest.raises(g.NotebookRequestError):

        guard.arm(invalid_key)

    assert len(guard.attempted_keys) == 0


def test_double_arming(guard, key):

    guard.arm(key)

    with pytest.raises(g.NotebookRequestError):

        guard.arm(key)

    assert guard.snapshot()["blocked"] is True


def test_duplicate_http_send(guard, key):

    guard.arm(key)

    guard.check(request(guard, key))

    with pytest.raises(g.NotebookRequestError):

        guard.check(request(guard, key))

    assert len(guard.sent_keys) == 1


def test_repeated_object(guard, key):

    guard.arm(key)

    guard.check(request(guard, key))

    guard.confirm_verified_object(key)

    with pytest.raises(g.NotebookRequestError):

        guard.arm(key)

    assert len(guard.attempted_keys) == 1


def test_missing_send(guard, key):

    guard.arm(key)

    with pytest.raises(g.NotebookRequestError):

        guard.require_single_send()


def test_confirmation_without_send(
    guard,
    key,
):

    guard.arm(key)

    with pytest.raises(g.NotebookRequestError):

        guard.confirm_verified_object(key)


def test_wrong_confirmation_key(
    guard,
    key,
):

    guard.arm(key)

    guard.check(request(guard, key))

    other = next(item for item in guard.allowed_keys if item != key)

    with pytest.raises(g.NotebookRequestError):

        guard.confirm_verified_object(other)


def test_incomplete_inventory(guard):

    with pytest.raises(g.NotebookRequestError):

        guard.require_complete()


def test_abort_blocks_all_requests(
    guard,
    key,
):

    guard.arm(key)

    guard.abort()

    with pytest.raises(g.NotebookRequestError):

        guard.check(request(guard, key))

    with pytest.raises(g.NotebookRequestError):

        guard.arm(key)

    assert guard.snapshot()["remaining_attempts"] == 0


def test_failed_guard_cannot_recover(
    guard,
    key,
):

    with pytest.raises(g.NotebookRequestError):

        guard.arm("invalid-key")

    with pytest.raises(g.NotebookRequestError):

        guard.arm(key)


def test_utc_boundary_before_arm(
    guard,
    key,
    monkeypatch,
):

    tomorrow = g.utc_now() + timedelta(days=1)

    monkeypatch.setattr(
        g,
        "utc_now",
        lambda: tomorrow,
    )

    with pytest.raises(g.NotebookRequestError):

        guard.arm(key)


def test_utc_boundary_before_send(
    guard,
    key,
    monkeypatch,
):

    guard.arm(key)

    tomorrow = g.utc_now() + timedelta(days=1)

    monkeypatch.setattr(
        g,
        "utc_now",
        lambda: tomorrow,
    )

    with pytest.raises(g.NotebookRequestError):

        guard.check(request(guard, key))

    assert len(guard.sent_keys) == 0


def test_wrong_reservation_date(parameters):

    yesterday = (g.utc_now().date() - timedelta(days=1)).isoformat()

    with pytest.raises(g.NotebookRequestError):

        g.DownloadRequestGuard(
            parameters,
            reservation_date=yesterday,
        )


def test_attempt_inventory_immutable(
    guard,
    key,
):

    guard.arm(key)

    attempted = guard.attempted_keys

    assert isinstance(attempted, frozenset)

    assert attempted == {key}


def test_snapshot_does_not_authorize(
    guard,
    key,
):

    guard.arm(key)

    guard.check(request(guard, key))

    guard.confirm_verified_object(key)

    state = guard.snapshot()

    assert state["execution_authorized"] is False

    assert state["automatic_retry_enabled"] is False

    assert state["automatic_resume_enabled"] is False

    assert state["production_enabled"] is False


def test_live_interlocks():

    assert g.LIVE_DOWNLOAD_READY is False

    assert job_transport.LIVE_TRANSPORT_READY is False
