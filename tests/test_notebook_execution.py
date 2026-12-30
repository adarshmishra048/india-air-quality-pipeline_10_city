"""Offline end-to-end notebook ingestion integration tests."""

import gzip
import io
import json

from types import SimpleNamespace

import pytest

from databricks_integration import notebook_execution as e
from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_payload as p
from databricks_integration import notebook_ledger_store as s
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_request_guard as g

from databricks_integration import job_transport

from tests.test_notebook_parameters import (
    plan,
    parameters,
    make_parameters,
    prohibit_cloud_execution,
)

from tests.test_notebook_ledger_store import (
    MemoryBackend,
)


@pytest.fixture
def batch(plan):

    payloads = {}

    for index, obj in enumerate(plan["objects"]):

        count = index + 80

        original = json.dumps(
            {
                "meta": {
                    "page": 1,
                    "found": count,
                },
                "results": [{"value": float(i + 20)} for i in range(count)],
            }
        ).encode("utf-8")

        compressed = gzip.compress(
            original,
            mtime=0,
        )

        obj.update(
            {
                "measurement_count": count,
                "original_size_bytes": len(original),
                "compressed_size_bytes": len(compressed),
                "original_sha256": n.sha256(original),
                "compressed_sha256": n.sha256(compressed),
            }
        )

        payloads[obj["key"]] = (
            original,
            compressed,
            dict(obj),
        )

    plan["total_measurements"] = sum(
        obj["measurement_count"] for obj in plan["objects"]
    )

    plan["total_original_bytes"] = sum(
        obj["original_size_bytes"] for obj in plan["objects"]
    )

    plan["total_compressed_bytes"] = sum(
        obj["compressed_size_bytes"] for obj in plan["objects"]
    )

    plan["max_upload_bytes"] = plan["total_compressed_bytes"]

    plan["max_download_read_bytes"] = plan["total_compressed_bytes"] + 10

    return {
        "parameters": make_parameters(plan),
        "payloads": payloads,
        "plan": plan,
    }


class OfflineAdapters:

    def __init__(self, batch):

        self.payloads = batch["payloads"]

        self.downloaded = []

        self.persisted = {}

        self.failure_at = None

        self.failure_mode = None

    def download(self, *, key, guard):

        self.downloaded.append(key)

        guard.check(
            SimpleNamespace(
                method="GET",
                url=guard.expected_url(key),
            )
        )

        if len(self.downloaded) == self.failure_at:

            if self.failure_mode == "download":

                raise RuntimeError("Simulated download failure")

            if self.failure_mode == "interrupt":

                raise KeyboardInterrupt()

            if self.failure_mode == "duplicate":

                guard.check(
                    SimpleNamespace(
                        method="GET",
                        url=guard.expected_url(key),
                    )
                )

        _, compressed, obj = self.payloads[key]

        if len(self.downloaded) == self.failure_at and self.failure_mode == "corrupt":

            compressed = bytes([compressed[0] ^ 1]) + compressed[1:]

        return {
            "ResponseMetadata": {
                "HTTPStatusCode": 200,
            },
            "ContentLength": len(compressed),
            "ContentType": "application/gzip",
            "Metadata": p.expected_object_metadata(obj),
            "Body": io.BytesIO(compressed),
        }

    def persist(
        self,
        *,
        obj,
        original,
        execution_id,
    ):

        if len(self.downloaded) == self.failure_at and self.failure_mode == "persist":

            return False

        key = obj["key"]

        assert key not in self.persisted

        assert original == self.payloads[key][0]

        self.persisted[key] = original

        return True


@pytest.fixture
def environment(batch):

    backend = MemoryBackend()

    store = s.NotebookLedgerStore(backend)

    adapters = OfflineAdapters(batch)

    return store, backend, adapters


def execute(batch, environment):

    store, _, adapters = environment

    return e.execute_offline_batch(
        batch["parameters"],
        store=store,
        download=adapters.download,
        persist=adapters.persist,
    )


def test_complete_batch(batch, environment):

    store, backend, adapters = environment

    result = execute(batch, environment)

    assert result["status"] == "COMPLETED"

    assert result["execution_mode"] == ("offline_simulation")

    assert result["verified_objects"] == 10

    assert result["verified_measurements"] == 845

    assert len(adapters.downloaded) == 10

    assert len(adapters.persisted) == 10

    assert result["verified_original_bytes"] == (batch["plan"]["total_original_bytes"])

    assert result["verified_compressed_bytes"] == (
        batch["plan"]["total_compressed_bytes"]
    )

    assert result["request_guard"]["observed_http_sends"] == 10

    assert result["ledger_revision"] == 13

    assert backend.write_count == 13

    _, document = store.read()

    assert document["records"][0]["status"] == ("COMPLETED")

    assert result["execution_authorized"] is False


@pytest.mark.parametrize(
    "failure_mode,error",
    [
        ("download", RuntimeError),
        ("interrupt", KeyboardInterrupt),
        ("duplicate", g.NotebookRequestError),
        ("corrupt", p.NotebookPayloadError),
        ("persist", e.NotebookExecutionError),
    ],
)
@pytest.mark.parametrize(
    "failure_at",
    [1, 5, 10],
)
def test_failure_stops_execution(
    batch,
    environment,
    failure_mode,
    error,
    failure_at,
):

    store, _, adapters = environment

    adapters.failure_mode = failure_mode

    adapters.failure_at = failure_at

    with pytest.raises(error):

        execute(batch, environment)

    assert len(adapters.downloaded) == failure_at

    assert len(adapters.persisted) == failure_at - 1

    _, document = store.read()

    record = document["records"][0]

    assert record["status"] == "UNCERTAIN"

    assert record["verified_objects"] == (failure_at - 1)

    assert record["resources"]["batches"] == 1

    assert record["resources"]["download_attempts"] == 10

    assert record["automatic_retry_enabled"] is False


def test_duplicate_batch_blocked(
    batch,
    environment,
):

    _, _, adapters = environment

    execute(batch, environment)

    with pytest.raises(l.NotebookLedgerError):

        execute(batch, environment)

    assert len(adapters.downloaded) == 10


def test_uncertain_batch_blocks_retry(
    batch,
    environment,
):

    _, _, adapters = environment

    adapters.failure_mode = "download"

    adapters.failure_at = 3

    with pytest.raises(RuntimeError):

        execute(batch, environment)

    with pytest.raises(l.NotebookLedgerError):

        execute(batch, environment)

    assert len(adapters.downloaded) == 3


def test_invalid_parameters_no_reservation(
    batch,
    environment,
):

    _, backend, adapters = environment

    batch["parameters"]["plan_sha256"] = "f" * 64

    with pytest.raises(n.NotebookParameterError):

        execute(batch, environment)

    assert backend.write_count == 0

    assert adapters.downloaded == []


def test_unconfirmed_reservation_no_download(
    batch,
    environment,
    monkeypatch,
):

    _, backend, adapters = environment

    monkeypatch.setattr(
        backend,
        "conditional_update",
        lambda **kwargs: None,
    )

    with pytest.raises(s.NotebookStoreUncertain):

        execute(batch, environment)

    assert adapters.downloaded == []


def test_all_live_interlocks():

    assert e.LIVE_EXECUTION_READY is False

    assert g.LIVE_DOWNLOAD_READY is False

    assert s.LIVE_STORE_READY is False

    assert l.LIVE_LEDGER_READY is False

    assert job_transport.LIVE_TRANSPORT_READY is False
