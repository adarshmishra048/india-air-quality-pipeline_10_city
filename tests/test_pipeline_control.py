"""Essential safety tests for persistent pipeline controls."""

import sqlite3

import pytest

from notifications import pipeline_control as pc


@pytest.fixture
def authorized_controls(monkeypatch):
    monkeypatch.setattr(
        pc,
        "LIVE_PIPELINE_CONTROLS_READY",
        True,
    )
    monkeypatch.setenv(pc.AUTHORIZATION_ENV, "true")


def test_initial_state_is_paused(tmp_path):
    store = pc.PipelineControlStore(path=tmp_path / "fresh" / "state.sqlite3")

    state = store.initialize()

    assert state.paused is True
    assert state.revision == 0
    assert (
        state.automatic_resume_enabled is False
        if hasattr(state, "automatic_resume_enabled")
        else state.paused
    )


def test_initialization_is_idempotent(tmp_path):
    store = pc.PipelineControlStore(path=tmp_path / "fresh" / "state.sqlite3")

    first = store.initialize()
    second = store.initialize()

    assert first == second


def test_pause_and_resume(
    isolated_pipeline_control,
    authorized_controls,
):
    store = isolated_pipeline_control
    before = store.snapshot()

    paused = store.set_paused(
        True,
        authorized=True,
    )

    assert paused.state_changed is True
    assert paused.after.paused is True
    assert paused.after.revision == before.revision + 1

    with pytest.raises(pc.PipelineControlError):
        pc.require_pipeline_unpaused()

    resumed = store.set_paused(
        False,
        authorized=True,
    )

    assert resumed.state_changed is True
    assert resumed.after.paused is False
    assert resumed.after.revision == before.revision + 2

    assert pc.require_pipeline_unpaused().paused is False


def test_pause_persists_across_store_instances(
    isolated_pipeline_control,
    authorized_controls,
):
    isolated_pipeline_control.set_paused(
        True,
        authorized=True,
    )

    reopened = pc.PipelineControlStore()

    assert reopened.snapshot().paused is True


def test_repeated_pause_is_idempotent(
    isolated_pipeline_control,
    authorized_controls,
):
    store = isolated_pipeline_control

    first = store.set_paused(
        True,
        authorized=True,
    )

    second = store.set_paused(
        True,
        authorized=True,
    )

    assert first.state_changed is True
    assert second.state_changed is False
    assert second.after.revision == first.after.revision


@pytest.mark.parametrize(
    "authorized",
    [False, None, 1, "true"],
)
def test_explicit_authorization_required(
    isolated_pipeline_control,
    authorized_controls,
    authorized,
):
    before = isolated_pipeline_control.snapshot()

    with pytest.raises(pc.PipelineControlError):
        isolated_pipeline_control.set_paused(
            True,
            authorized=authorized,
        )

    assert isolated_pipeline_control.snapshot() == before


def test_disabled_control_gate_blocks_changes(
    isolated_pipeline_control,
    monkeypatch,
):
    monkeypatch.setattr(
        pc,
        "LIVE_PIPELINE_CONTROLS_READY",
        False,
    )
    monkeypatch.setenv(pc.AUTHORIZATION_ENV, "true")

    before = isolated_pipeline_control.snapshot()

    with pytest.raises(pc.PipelineControlError):
        isolated_pipeline_control.set_paused(
            True,
            authorized=True,
        )

    assert isolated_pipeline_control.snapshot() == before


def test_revoked_authorization_blocks_changes(
    isolated_pipeline_control,
    authorized_controls,
):
    before = isolated_pipeline_control.snapshot()

    with pytest.raises(pc.PipelineControlError):
        isolated_pipeline_control.set_paused(
            True,
            authorized=True,
            authorization_guard=lambda: False,
        )

    assert isolated_pipeline_control.snapshot() == before


def test_missing_database_blocks_execution(tmp_path):
    path = tmp_path / "missing.sqlite3"

    store = pc.PipelineControlStore(path=path)

    with pytest.raises(pc.PipelineControlError):
        pc.require_pipeline_unpaused(store=store)

    assert not path.exists()


def test_corrupted_database_blocks_execution(tmp_path):
    path = tmp_path / "corrupted.sqlite3"

    path.write_bytes(b"invalid SQLite database")
    path.chmod(0o600)

    store = pc.PipelineControlStore(path=path)

    with pytest.raises(pc.PipelineControlError):
        pc.require_pipeline_unpaused(store=store)


def test_unpaused_state_allows_guard(
    isolated_pipeline_control,
):
    state = pc.require_pipeline_unpaused()

    assert state.paused is False


def test_history_cannot_be_deleted(
    isolated_pipeline_control,
):
    with sqlite3.connect(pc.DEFAULT_PATH) as connection:
        tables = connection.execute("""
            SELECT name
            FROM sqlite_master
            WHERE type = 'table'
            """).fetchall()

        history_tables = [name for (name,) in tables if "history" in name]

        assert len(history_tables) == 1

        table = history_tables[0]

        assert table.isidentifier()

        with pytest.raises(sqlite3.DatabaseError):
            connection.execute(f'DELETE FROM "{table}"')


def test_standalone_extraction_blocked(
    isolated_pipeline_control,
    authorized_controls,
    monkeypatch,
):
    import run_extraction

    isolated_pipeline_control.set_paused(
        True,
        authorized=True,
    )

    def forbidden_request(*args, **kwargs):
        pytest.fail("Cloud request must not be attempted.")

    monkeypatch.setattr(
        run_extraction,
        "fetch_sensor_measurements",
        forbidden_request,
    )

    with pytest.raises(pc.PipelineControlError):
        run_extraction.execute_extraction(
            [],
            {},
            "2026-12-29T00:00:00Z",
            "2026-12-30T00:00:00Z",
        )


def test_daily_pipeline_blocked_before_registry_access(
    isolated_pipeline_control,
    authorized_controls,
    tmp_path,
):
    import daily_pipeline_orchestrator as daily

    isolated_pipeline_control.set_paused(
        True,
        authorized=True,
    )

    with pytest.raises(pc.PipelineControlError):
        daily._run_daily_pipeline(
            registry_dir=tmp_path / "nonexistent",
            extraction_date="2026-12-29",
            execute=True,
            authorize_openaq=True,
        )
