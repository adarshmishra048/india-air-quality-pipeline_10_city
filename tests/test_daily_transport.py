"""Offline safety tests for recurring Supabase transport."""

from unittest.mock import Mock

import pytest

from supabase_integration import daily_transport as t


@pytest.fixture(autouse=True)
def disable_network(monkeypatch):
    """Prevent real S3 client creation during tests."""

    client_factory = Mock(
        side_effect=AssertionError("Real S3 client creation is prohibited.")
    )

    monkeypatch.setattr(t.boto3, "client", client_factory)
    monkeypatch.delenv(t.AUTHORIZATION_ENV, raising=False)

    return client_factory


@pytest.mark.parametrize(
    "authorized, environment_value",
    [
        (False, None),
        (False, "true"),
        (True, None),
        (True, "false"),
        (True, "TRUE"),
        (True, "1"),
        (True, " true"),
        (True, "true "),
        (1, "true"),
        ("true", "true"),
    ],
)
def test_invalid_authorization(
    monkeypatch,
    authorized,
    environment_value,
):
    if environment_value is not None:
        monkeypatch.setenv(
            t.AUTHORIZATION_ENV,
            environment_value,
        )

    with pytest.raises(t.DailyTransportError):
        t.authorize(authorized)


def test_valid_authorization(monkeypatch):
    monkeypatch.setenv(t.AUTHORIZATION_ENV, "true")

    t.authorize(True)


def test_unauthorized_execution_stops_before_planning(
    monkeypatch,
    disable_network,
):
    prepare = Mock()

    monkeypatch.setattr(
        t.planner,
        "prepare_daily_batch",
        prepare,
    )

    with pytest.raises(t.DailyTransportError):
        t.execute_daily(
            "unused.json",
            expected_plan_sha256="a" * 64,
            authorized=False,
        )

    prepare.assert_not_called()
    disable_network.assert_not_called()


def test_unauthorized_client_creation(disable_network):
    with pytest.raises(t.DailyTransportError):
        t.build_client(Mock(), authorized=False)

    disable_network.assert_not_called()


def test_plan_checksum_mismatch(
    monkeypatch,
    disable_network,
):
    monkeypatch.setenv(t.AUTHORIZATION_ENV, "true")

    plan = {"date_scope": "pm25:2026-12-27"}

    monkeypatch.setattr(
        t.planner,
        "prepare_daily_batch",
        Mock(return_value=(plan, ())),
    )

    monkeypatch.setattr(
        t,
        "validate_plan",
        Mock(return_value=plan),
    )

    monkeypatch.setattr(
        t.planner,
        "plan_sha256",
        Mock(return_value="a" * 64),
    )

    load_config = Mock()
    ledger_factory = Mock()

    monkeypatch.setattr(t, "load_supabase_config", load_config)
    monkeypatch.setattr(t, "DailyIngestionLedger", ledger_factory)

    with pytest.raises(t.DailyTransportError):
        t.execute_daily(
            "unused.json",
            expected_plan_sha256="b" * 64,
            authorized=True,
        )

    load_config.assert_not_called()
    ledger_factory.assert_not_called()
    disable_network.assert_not_called()


def test_report_creation(tmp_path):
    path = tmp_path / "report.json"

    report = {
        "status": "success",
        "production_enabled": False,
    }

    t.persist_report(path, report)

    assert path.is_file()
    assert t.json.loads(path.read_text()) == report
    assert path.stat().st_mode & 0o777 == 0o600


def test_report_overwrite_blocked(tmp_path):
    path = tmp_path / "report.json"

    t.persist_report(path, {"status": "original"})

    original = path.read_bytes()

    with pytest.raises(FileExistsError):
        t.persist_report(path, {"status": "replacement"})

    assert path.read_bytes() == original


def test_report_symlink_blocked(tmp_path):
    target = tmp_path / "target.json"
    target.write_text("original")

    path = tmp_path / "report.json"
    path.symlink_to(target)

    with pytest.raises(OSError):
        t.persist_report(path, {"status": "replacement"})

    assert target.read_text() == "original"


def test_existing_report_path_blocked(monkeypatch, tmp_path):
    monkeypatch.setattr(t, "REPORT_DIR", tmp_path)

    plan = {
        "measurement_date_utc": "2026-12-27",
    }

    path = t.report_path_for(plan)
    path.write_text("existing report")

    with pytest.raises(t.DailyTransportError):
        t.report_path_for(plan)


def test_report_directory_symlink_blocked(
    monkeypatch,
    tmp_path,
):
    target = tmp_path / "actual"
    target.mkdir()

    link = tmp_path / "linked"
    link.symlink_to(target, target_is_directory=True)

    monkeypatch.setattr(t, "REPORT_DIR", link)

    with pytest.raises(t.DailyTransportError):
        t.report_path_for({"measurement_date_utc": "2026-12-27"})

    assert list(target.iterdir()) == []
