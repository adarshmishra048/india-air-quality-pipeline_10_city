"""Offline integration tests for daily Supabase transport."""

import gzip
import hashlib
import io
import json

from datetime import datetime, timezone
from unittest.mock import Mock

import pytest

from supabase_integration import daily_transport as t
from supabase_integration import daily_ingestion as p
from supabase_integration import daily_ingestion_ledger as l
from supabase_integration.s3_config import SupabaseS3Config

from tests.test_daily_ingestion_ledger import candidate


def sha256(body):
    return hashlib.sha256(body).hexdigest()


@pytest.fixture
def environment(monkeypatch, tmp_path):
    """Use real payloads and SQLite with simulated S3 operations."""

    monkeypatch.setenv(t.AUTHORIZATION_ENV, "true")

    # Prevent accidental real client creation.
    monkeypatch.setattr(
        t.boto3,
        "client",
        Mock(side_effect=AssertionError("Network prohibited")),
    )

    plan = candidate()
    prepared = []

    for obj in plan["objects"]:
        raw = json.dumps({"results": [{"value": 42.0}]}).encode("utf-8")

        body = gzip.compress(raw, mtime=0)

        obj.update(
            original_size_bytes=len(raw),
            compressed_size_bytes=len(body),
            original_sha256=sha256(raw),
            compressed_sha256=sha256(body),
        )

        prepared.append(
            p.PreparedObject(
                key=obj["key"],
                body=body,
                original_size_bytes=len(raw),
                original_sha256_hex=sha256(raw),
            )
        )

    plan["total_original_bytes"] = sum(
        o["original_size_bytes"] for o in plan["objects"]
    )

    plan["total_compressed_bytes"] = sum(
        o["compressed_size_bytes"] for o in plan["objects"]
    )

    plan["max_upload_bytes"] = plan["total_compressed_bytes"]

    plan["max_download_read_bytes"] = plan["total_compressed_bytes"] + 10

    config = SupabaseS3Config(
        endpoint=p.ENDPOINT,
        region=p.REGION,
        bucket=p.BUCKET,
        access_key_id="offline-test-only",
        secret_access_key="offline-test-only",
    )

    path = tmp_path / "usage.sqlite3"

    l.initialize_daily_ledger(path, authorized=True)

    def ledger_factory():
        return l.DailyIngestionLedger(path)

    monkeypatch.setattr(
        t,
        "DailyIngestionLedger",
        ledger_factory,
    )

    monkeypatch.setattr(
        t.planner,
        "prepare_daily_batch",
        lambda manifest: (plan, tuple(prepared)),
    )

    monkeypatch.setattr(
        t,
        "load_supabase_config",
        lambda: config,
    )

    monkeypatch.setattr(
        t,
        "REPORT_DIR",
        tmp_path / "reports",
    )

    client = Mock()
    guard = Mock()
    stored = {}
    streams = []

    def put_object(**request):
        key = request["Key"]

        # Verify reservation exists before the request.
        snapshot = ledger_factory().snapshot()
        batch = snapshot["batches"][plan["date_scope"]]

        assert batch["object_states"][key] == "PUT_RESERVED"
        assert request["IfNoneMatch"] == "*"
        assert request["Bucket"] == p.BUCKET
        assert key not in stored

        stored[key] = request

        return {"ResponseMetadata": {"HTTPStatusCode": 200}}

    def get_object(**request):
        key = request["Key"]

        snapshot = ledger_factory().snapshot()
        batch = snapshot["batches"][plan["date_scope"]]

        assert batch["object_states"][key] == "GET_RESERVED"

        original = stored[key]
        body = original["Body"]

        stream = io.BytesIO(body)
        streams.append(stream)

        return {
            "ResponseMetadata": {"HTTPStatusCode": 200},
            "ContentLength": len(body),
            "ContentType": original["ContentType"],
            "Metadata": original["Metadata"],
            "ChecksumSHA256": original["ChecksumSHA256"],
            "Body": stream,
        }

    client.put_object.side_effect = put_object
    client.get_object.side_effect = get_object

    monkeypatch.setattr(
        t,
        "build_client",
        lambda config, authorized=False: (client, guard),
    )

    return {
        "plan": plan,
        "prepared": prepared,
        "config": config,
        "ledger": ledger_factory,
        "client": client,
        "guard": guard,
        "stored": stored,
        "streams": streams,
    }


def execute(env):
    return t.execute_daily(
        "offline-manifest.json",
        expected_plan_sha256=p.plan_sha256(env["plan"]),
        authorized=True,
    )


def snapshot(env):
    return env["ledger"]().snapshot()


def batch_status(env):
    return snapshot(env)["batches"][env["plan"]["date_scope"]]["status"]


def usage(env):
    day = datetime.now(timezone.utc).date().isoformat()
    return snapshot(env)["usage"][day]


def test_successful_daily_execution(environment):
    env = environment

    result = execute(env)

    assert result["status"] == "success"
    assert result["databricks_ingestion_eligible"] is True
    assert result["production_enabled"] is False
    assert batch_status(env) == "COMPLETED"

    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10

    assert usage(env) == [
        10,
        10,
        20,
        env["plan"]["total_compressed_bytes"],
        env["plan"]["max_download_read_bytes"],
    ]

    assert len(env["stored"]) == 10
    assert all(stream.closed for stream in env["streams"])

    env["client"].close.assert_called_once()


def test_duplicate_execution_blocked(environment):
    env = environment

    execute(env)

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10
    assert batch_status(env) == "COMPLETED"


def test_upload_failure_stops_execution(environment):
    env = environment

    env["client"].put_object.side_effect = OSError("Simulated network failure")

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert batch_status(env) == "FAILED"
    assert env["client"].put_object.call_count == 1
    assert env["client"].get_object.call_count == 0
    assert usage(env)[:3] == [1, 0, 1]

    env["client"].close.assert_called_once()


def test_download_failure_stops_execution(environment):
    env = environment

    env["client"].get_object.side_effect = OSError("Simulated download failure")

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert batch_status(env) == "FAILED"
    assert env["client"].put_object.call_count == 1
    assert env["client"].get_object.call_count == 1
    assert usage(env)[:3] == [1, 1, 2]


def test_authorization_revocation(
    environment,
    monkeypatch,
):
    env = environment

    original_put = env["client"].put_object.side_effect

    def revoke_after_upload(**request):
        result = original_put(**request)

        monkeypatch.delenv(t.AUTHORIZATION_ENV)

        return result

    env["client"].put_object.side_effect = revoke_after_upload

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert batch_status(env) == "FAILED"
    assert env["client"].put_object.call_count == 1
    assert env["client"].get_object.call_count == 0
    assert usage(env)[:3] == [1, 0, 1]


def test_interrupted_upload(environment):
    env = environment

    env["client"].put_object.side_effect = KeyboardInterrupt

    with pytest.raises(KeyboardInterrupt):
        execute(env)

    assert batch_status(env) == "FAILED"
    assert usage(env)[:3] == [1, 0, 1]

    env["client"].get_object.assert_not_called()
    env["client"].close.assert_called_once()


def test_corrupted_payload_rejected(environment):
    env = environment

    original = env["prepared"][0]

    env["prepared"][0] = p.PreparedObject(
        key=original.key,
        body=b"invalid gzip payload",
        original_size_bytes=original.original_size_bytes,
        original_sha256_hex=original.original_sha256_hex,
    )

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert snapshot(env)["batches"] == {}
    assert snapshot(env)["usage"] == {}

    env["client"].put_object.assert_not_called()
    env["client"].get_object.assert_not_called()


def test_report_persistence_failure(
    environment,
    monkeypatch,
):
    env = environment

    monkeypatch.setattr(
        t,
        "persist_report",
        Mock(side_effect=OSError("Simulated disk failure")),
    )

    with pytest.raises(
        t.DailyTransportError,
        match="Report persistence failed",
    ):
        execute(env)

    assert batch_status(env) == "COMPLETED"
    assert usage(env)[:3] == [10, 10, 20]

    # A failed report must not permit another upload.
    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert env["client"].put_object.call_count == 10
    assert env["client"].get_object.call_count == 10


def test_corrupted_download(environment):
    env = environment

    original_get = env["client"].get_object.side_effect

    def corrupt(**request):
        response = original_get(**request)
        stream = response["Body"]

        body = stream.getvalue()

        stream.seek(0)
        stream.write(bytes([body[0] ^ 1]) + body[1:])
        stream.seek(0)

        return response

    env["client"].get_object.side_effect = corrupt

    with pytest.raises(t.DailyTransportError):
        execute(env)

    assert batch_status(env) == "FAILED"
    assert usage(env)[:3] == [1, 1, 2]

    assert all(stream.closed for stream in env["streams"])
