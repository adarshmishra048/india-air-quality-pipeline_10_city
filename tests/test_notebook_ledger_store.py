"""Offline conditional persistence regression tests."""

from copy import deepcopy
from threading import Lock
from unittest.mock import Mock

import pytest

from databricks_integration import (
    notebook_ledger_store as s,
)

from databricks_integration import (
    notebook_download_ledger as l,
)

from databricks_integration import job_transport

from tests.test_notebook_parameters import (
    plan,
    parameters,
    prohibit_cloud_execution,
)


class MemoryBackend:
    """Atomic in-memory backend for offline tests."""

    def __init__(self):

        self.lock = Lock()

        self.rows = [
            s.build_control_row(
                l.empty_control_document(),
                write_id="a" * 32,
            )
        ]

        self.write_count = 0

    def read_rows(self):

        with self.lock:

            return deepcopy(self.rows)

    def conditional_update(
        self,
        *,
        expected,
        replacement,
    ):

        with self.lock:

            self.write_count += 1

            if self.rows == [expected]:

                self.rows = [deepcopy(replacement)]


@pytest.fixture
def backend():

    return MemoryBackend()


@pytest.fixture
def store(backend):

    return s.NotebookLedgerStore(backend)


def test_initial_control(store):

    row, document = store.read()

    assert row["revision"] == 0

    assert document == l.empty_control_document()


def test_reservation_persistence(
    store,
    backend,
    parameters,
):

    result = store.reserve(parameters)

    assert result["persistence_confirmed"] is True

    assert result["execution_authorized"] is False

    assert result["revision"] == 1

    assert backend.write_count == 1

    _, document = store.read()

    assert len(document["records"]) == 1

    assert document["records"][0]["status"] == "RESERVED"


def test_reopened_store(
    store,
    backend,
    parameters,
):

    result = store.reserve(parameters)

    reopened = s.NotebookLedgerStore(backend)

    _, document = reopened.read()

    assert document == result["document"]

    with pytest.raises(l.NotebookLedgerError):

        reopened.reserve(parameters)

    assert backend.write_count == 1


def test_persistent_lifecycle(
    store,
    backend,
    parameters,
):

    reservation = store.reserve(parameters)

    execution = reservation["execution_id"]

    active = store.transition(
        execution_id=execution,
        target_status="DOWNLOADING",
    )

    assert active["revision"] == 2

    partial = store.transition(
        execution_id=execution,
        target_status="DOWNLOADING",
        verified_objects=4,
        verified_measurements=384,
    )

    assert partial["revision"] == 3

    completed = store.transition(
        execution_id=execution,
        target_status="COMPLETED",
        verified_objects=10,
        verified_measurements=960,
    )

    assert completed["revision"] == 4

    assert backend.write_count == 4

    assert completed["document"]["records"][0]["status"] == "COMPLETED"


@pytest.mark.parametrize(
    "status",
    ["FAILED", "UNCERTAIN"],
)
def test_failure_retains_budget(
    store,
    parameters,
    status,
):

    reservation = store.reserve(parameters)

    result = store.transition(
        execution_id=reservation["execution_id"],
        target_status=status,
        failure_code="EXECUTION_INTERRUPTED",
    )

    before = reservation["document"]["records"][0]

    after = result["document"]["records"][0]

    assert before["resources"] == after["resources"]

    assert after["status"] == status

    with pytest.raises(l.NotebookLedgerError):

        store.reserve(parameters)


def test_stale_revision(
    store,
    backend,
    parameters,
):

    row, document = store.read()

    prepared = l.prepare_control_reservation(
        document,
        parameters,
    )

    store.reserve(parameters)

    with pytest.raises(s.NotebookStoreConflict):

        store._commit_prepared(
            row,
            prepared,
        )

    assert backend.write_count == 1


def test_competing_conditional_updates(
    backend,
    parameters,
):

    original = backend.read_rows()[0]

    document = s.decode_control_row(original)

    first = l.prepare_control_reservation(
        document,
        parameters,
    )

    second = l.prepare_control_reservation(
        document,
        parameters,
    )

    first_row = s.build_control_row(
        first["document"],
        write_id="b" * 32,
    )

    second_row = s.build_control_row(
        second["document"],
        write_id="c" * 32,
    )

    backend.conditional_update(
        expected=original,
        replacement=first_row,
    )

    backend.conditional_update(
        expected=original,
        replacement=second_row,
    )

    assert backend.read_rows() == [first_row]


def test_update_not_applied(
    store,
    backend,
    parameters,
    monkeypatch,
):

    update = Mock(return_value=None)

    monkeypatch.setattr(
        backend,
        "conditional_update",
        update,
    )

    with pytest.raises(s.NotebookStoreUncertain):

        store.reserve(parameters)

    update.assert_called_once()

    assert backend.read_rows()[0]["revision"] == 0


def test_update_failure_no_retry(
    store,
    backend,
    parameters,
    monkeypatch,
):

    update = Mock(side_effect=RuntimeError("Simulated persistence failure"))

    monkeypatch.setattr(
        backend,
        "conditional_update",
        update,
    )

    with pytest.raises(s.NotebookStoreUncertain):

        store.reserve(parameters)

    update.assert_called_once()


def test_commit_then_connection_failure(
    store,
    backend,
    parameters,
    monkeypatch,
):

    original_update = backend.conditional_update

    def uncertain_update(**kwargs):

        original_update(**kwargs)

        raise RuntimeError("Response lost after commit")

    update = Mock(side_effect=uncertain_update)

    monkeypatch.setattr(
        backend,
        "conditional_update",
        update,
    )

    with pytest.raises(s.NotebookStoreUncertain):

        store.reserve(parameters)

    update.assert_called_once()

    assert backend.read_rows()[0]["revision"] == 1

    with pytest.raises(l.NotebookLedgerError):

        store.reserve(parameters)

    update.assert_called_once()


def test_missing_control_row(store, backend):

    backend.rows = []

    with pytest.raises(s.NotebookStoreError):

        store.read()


def test_duplicate_control_rows(store, backend):

    backend.rows.append(deepcopy(backend.rows[0]))

    with pytest.raises(s.NotebookStoreError):

        store.read()


@pytest.mark.parametrize(
    "field",
    sorted(s.EXPECTED_ROW_FIELDS),
)
def test_missing_control_field(
    store,
    backend,
    field,
):

    backend.rows[0].pop(field)

    with pytest.raises(s.NotebookStoreError):

        store.read()


def test_document_checksum_mismatch(
    store,
    backend,
):

    backend.rows[0]["document_sha256"] = "f" * 64

    with pytest.raises(s.NotebookStoreError):

        store.read()


def test_document_revision_mismatch(
    store,
    backend,
):

    backend.rows[0]["revision"] = 1

    with pytest.raises(s.NotebookStoreError):

        store.read()


def test_live_delta_read_blocked():

    spark = Mock()

    backend = s.DeltaControlBackend(spark)

    with pytest.raises(s.NotebookStoreError):

        backend.read_rows()

    spark.sql.assert_not_called()


def test_live_delta_update_blocked():

    spark = Mock()

    backend = s.DeltaControlBackend(spark)

    with pytest.raises(s.NotebookStoreError):

        backend.conditional_update(
            expected={},
            replacement={},
        )

    spark.sql.assert_not_called()


def test_development_interlocks():

    assert s.LIVE_STORE_READY is False

    assert l.LIVE_LEDGER_READY is False

    assert job_transport.LIVE_TRANSPORT_READY is False
