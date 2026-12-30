"""Offline tests for notebook download ledger control policy."""

from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

from databricks_integration import (
    notebook_download_ledger as l,
)

from databricks_integration import (
    notebook_parameters as n,
)

from databricks_integration import job_transport

from tests.test_notebook_parameters import (
    plan,
    parameters,
    prohibit_cloud_execution,
)


@pytest.fixture
def reservation(parameters):

    return l.build_reservation(parameters)


@pytest.fixture
def document(reservation):

    return {
        "schema_version": 1,
        "revision": 1,
        "records": [reservation],
    }


def test_empty_control():

    document = l.empty_control_document()

    assert l.validate_control_document(document) == document

    assert document["revision"] == 0
    assert document["records"] == []


def test_reservation_contract(reservation):

    assert reservation["status"] == "RESERVED"

    assert reservation["resources"] == {
        "batches": 1,
        "download_attempts": 10,
        "read_bytes": 20010,
        "decompressed_bytes": 500000,
    }

    assert reservation["expected_objects"] == 10

    assert reservation["expected_measurements"] == 960

    assert l.validate_persistent_record(reservation) == reservation


def test_prepare_control_reservation(parameters):

    original = l.empty_control_document()

    result = l.prepare_control_reservation(
        original,
        parameters,
    )

    assert result["expected_revision"] == 0
    assert result["next_revision"] == 1

    assert len(result["document"]["records"]) == 1

    assert result["reservation_persisted"] is False
    assert result["execution_authorized"] is False

    assert result["cloud_requests_made"] == 0

    assert original == l.empty_control_document()


def test_control_checksums(parameters):

    original = l.empty_control_document()

    result = l.prepare_control_reservation(
        original,
        parameters,
    )

    assert result["previous_document_sha256"] == n.sha256(n.canonical(original))

    assert result["next_document_sha256"] == n.sha256(n.canonical(result["document"]))


def test_duplicate_reservation(
    document,
    parameters,
):

    with pytest.raises(l.NotebookLedgerError):

        l.prepare_control_reservation(
            document,
            parameters,
        )


def test_complete_lifecycle(
    document,
    reservation,
):

    execution = reservation["execution_id"]

    active = l.prepare_control_transition(
        document,
        execution_id=execution,
        target_status="DOWNLOADING",
    )

    assert active["next_revision"] == 2

    partial = l.prepare_control_transition(
        active["document"],
        execution_id=execution,
        target_status="DOWNLOADING",
        verified_objects=4,
        verified_measurements=384,
    )

    assert partial["next_revision"] == 3

    completed = l.prepare_control_transition(
        partial["document"],
        execution_id=execution,
        target_status="COMPLETED",
        verified_objects=10,
        verified_measurements=960,
    )

    assert completed["next_revision"] == 4

    record = completed["document"]["records"][0]

    assert record["status"] == "COMPLETED"

    assert record["resources"] == (reservation["resources"])

    assert completed["transition_persisted"] is False


@pytest.mark.parametrize(
    "status",
    ["FAILED", "UNCERTAIN"],
)
def test_failure_retains_resources(
    document,
    reservation,
    status,
):

    result = l.prepare_control_transition(
        document,
        execution_id=reservation["execution_id"],
        target_status=status,
        failure_code="EXECUTION_INTERRUPTED",
    )

    record = result["document"]["records"][0]

    assert record["status"] == status

    assert record["resources"] == (reservation["resources"])


@pytest.mark.parametrize(
    "field",
    sorted(l.EXPECTED_RECORD_FIELDS),
)
def test_missing_record_field(
    reservation,
    field,
):

    reservation.pop(field)

    with pytest.raises(l.NotebookLedgerError):

        l.validate_persistent_record(reservation)


def test_extra_record_field(reservation):

    reservation["unexpected"] = True

    with pytest.raises(l.NotebookLedgerError):

        l.validate_persistent_record(reservation)


@pytest.mark.parametrize(
    "field,value",
    [
        ("schema_version", True),
        ("schema_version", 2),
        ("revision", True),
        ("revision", -1),
        ("revision", 0),
        ("revision", 2**63),
        ("records", None),
        ("records", {}),
    ],
)
def test_invalid_control_fields(
    document,
    field,
    value,
):

    document[field] = value

    with pytest.raises(l.NotebookLedgerError):

        l.validate_control_document(document)


@pytest.mark.parametrize(
    "field",
    sorted(l.CONTROL_FIELDS),
)
def test_missing_control_field(document, field):

    document.pop(field)

    with pytest.raises(l.NotebookLedgerError):

        l.validate_control_document(document)


def test_extra_control_field(document):

    document["unexpected"] = True

    with pytest.raises(l.NotebookLedgerError):

        l.validate_control_document(document)


@pytest.mark.parametrize(
    "field",
    sorted(l.RESOURCE_FIELDS),
)
@pytest.mark.parametrize(
    "value",
    [True, 0, -1, None, "10", 1.0],
)
def test_invalid_resource(
    reservation,
    field,
    value,
):

    reservation["resources"][field] = value

    with pytest.raises(l.NotebookLedgerError):

        l.validate_persistent_record(reservation)


def test_future_reservation(document):

    now = datetime.fromisoformat(document["records"][0]["reserved_at_utc"]) - timedelta(
        seconds=1
    )

    with pytest.raises(l.NotebookLedgerError):

        l.validate_control_document(
            document,
            now=now,
        )


def test_impossible_remaining_inventory(
    reservation,
):

    reservation.update(
        {
            "status": "DOWNLOADING",
            "verified_objects": 9,
            "verified_measurements": 500,
        }
    )

    with pytest.raises(l.NotebookLedgerError):

        l.validate_persistent_record(reservation)


def test_unknown_execution(document):

    with pytest.raises(l.NotebookLedgerError):

        l.prepare_control_transition(
            document,
            execution_id="f" * 32,
            target_status="DOWNLOADING",
        )


def test_duplicate_persistent_record(document):

    document["records"].append(deepcopy(document["records"][0]))

    document["revision"] += 1

    with pytest.raises(l.NotebookLedgerError):

        l.validate_control_document(document)


def test_historical_daily_budget(
    reservation,
):

    first = deepcopy(reservation)

    first.update(
        {
            "status": "COMPLETED",
            "verified_objects": 10,
            "verified_measurements": 960,
        }
    )

    second = deepcopy(first)

    day = datetime.fromisoformat(first["measurement_date_utc"]).date() - timedelta(
        days=1
    )

    while day.isoformat() in n.HISTORICAL_PILOT_DATES:

        day -= timedelta(days=1)

    second.update(
        {
            "execution_id": "f" * 32,
            "measurement_date_utc": day.isoformat(),
            "date_scope": f"pm25:{day.isoformat()}",
            "extraction_run_id": ("20261231T010203123456Z_abcdef123458"),
            "live_run_id": ("20261231T010204123456Z_abcdef123459"),
        }
    )

    document = {
        "schema_version": 1,
        "revision": 6,
        "records": [first, second],
    }

    now = datetime.fromisoformat(first["reserved_at_utc"]) + timedelta(days=2)

    with pytest.raises(
        l.NotebookLedgerError,
        match="Historical daily budget exceeded",
    ):

        l.validate_control_document(
            document,
            now=now,
        )


def test_development_interlocks():

    assert l.LIVE_LEDGER_READY is False

    assert job_transport.LIVE_TRANSPORT_READY is False
