"""Shared isolated pipeline control fixtures for offline tests."""

import pytest

from notifications import pipeline_control as pc


@pytest.fixture(autouse=True)
def isolated_pipeline_control(tmp_path_factory):
    """Use an isolated control database for every test."""

    database_path = tmp_path_factory.mktemp("pipeline_control") / "state.sqlite3"

    store = pc.PipelineControlStore(path=database_path)

    initial = store.initialize()

    assert initial.paused is True

    # Temporarily authorize test state initialization.
    with pytest.MonkeyPatch.context() as setup:
        setup.setattr(
            pc,
            "LIVE_PIPELINE_CONTROLS_READY",
            True,
        )
        setup.setenv(pc.AUTHORIZATION_ENV, "true")

        store.set_paused(
            False,
            authorized=True,
        )

    assert store.snapshot().paused is False

    original_init = pc.PipelineControlStore.__init__

    def isolated_init(self, path=database_path):
        original_init(self, path=path)

    # Maintain independent patch isolation.
    with pytest.MonkeyPatch.context() as isolation:
        isolation.setattr(
            pc.PipelineControlStore,
            "__init__",
            isolated_init,
        )

        isolation.setattr(
            pc,
            "DEFAULT_PATH",
            database_path,
        )

        yield store
