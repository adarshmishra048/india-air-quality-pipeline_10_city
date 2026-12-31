"""Persistent, non-destructive pipeline execution controls."""

from __future__ import annotations

import os
import sqlite3

from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path

from notifications.ledger_security import (
    prepare_file,
    validate_path,
)

# ==================================================
# CONFIGURATION
# ==================================================


PROJECT_ROOT = Path(__file__).resolve().parents[1]

DEFAULT_PATH = PROJECT_ROOT / "data" / "metadata" / "pipeline_control" / "state.sqlite3"

SCHEMA_VERSION = 1

LIVE_PIPELINE_CONTROLS_READY = False

AUTHORIZATION_ENV = "PIPELINE_EXECUTION_CONTROLS_ENABLED"

MAX_REVISION = 2**63 - 1


class PipelineControlError(RuntimeError):
    """Raised when pipeline control state cannot be verified."""


@dataclass(frozen=True, slots=True)
class PipelineControlState:

    paused: bool

    revision: int

    updated_at_utc: str

    @property
    def automatic_resume_enabled(self):

        return False

    @property
    def automatic_cancellation_enabled(self):

        return False

    @property
    def budget_protection_enabled(self):

        return True

    @property
    def resource_monitoring_enabled(self):

        return True


@dataclass(frozen=True, slots=True)
class PipelineControlChange:

    before: PipelineControlState

    after: PipelineControlState

    state_changed: bool


# ==================================================
# DATABASE SCHEMA
# ==================================================


STATE_SQL = """
CREATE TABLE pipeline_control_state (
    singleton INTEGER PRIMARY KEY
        CHECK (singleton = 1),

    paused INTEGER NOT NULL
        CHECK (paused IN (0, 1)),

    revision INTEGER NOT NULL
        CHECK (revision >= 0),

    updated_at_utc TEXT NOT NULL
) STRICT
"""


HISTORY_SQL = """
CREATE TABLE pipeline_control_history (
    revision INTEGER PRIMARY KEY
        CHECK (revision >= 0),

    paused INTEGER NOT NULL
        CHECK (paused IN (0, 1)),

    updated_at_utc TEXT NOT NULL
) STRICT
"""


UPDATE_TRIGGER_SQL = """
CREATE TRIGGER pipeline_control_history_no_update
BEFORE UPDATE ON pipeline_control_history
BEGIN
    SELECT RAISE(ABORT, 'Immutable pipeline control history');
END
"""


DELETE_TRIGGER_SQL = """
CREATE TRIGGER pipeline_control_history_no_delete
BEFORE DELETE ON pipeline_control_history
BEGIN
    SELECT RAISE(ABORT, 'Immutable pipeline control history');
END
"""


EXPECTED_SCHEMA = {
    (
        "table",
        "pipeline_control_state",
    ): STATE_SQL,
    (
        "table",
        "pipeline_control_history",
    ): HISTORY_SQL,
    (
        "trigger",
        "pipeline_control_history_no_update",
    ): UPDATE_TRIGGER_SQL,
    (
        "trigger",
        "pipeline_control_history_no_delete",
    ): DELETE_TRIGGER_SQL,
}


# ==================================================
# VALIDATION AND AUTHORIZATION
# ==================================================


def require(condition, message):

    if not condition:

        raise PipelineControlError(message)


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def validate_timestamp(value):

    require(
        type(value) is str,
        "Invalid pipeline control timestamp.",
    )

    try:

        parsed = datetime.fromisoformat(value)

    except ValueError:

        raise PipelineControlError("Invalid pipeline control timestamp.") from None

    require(
        parsed.tzinfo is not None
        and parsed.utcoffset() == timezone.utc.utcoffset(None)
        and parsed.isoformat() == value
        and parsed <= datetime.now(timezone.utc),
        "Invalid UTC pipeline control timestamp.",
    )

    return parsed


def controls_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_PIPELINE_CONTROLS_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
    )


def normalize_sql(value):

    require(
        type(value) is str,
        "Invalid pipeline control schema.",
    )

    return " ".join(value.strip().rstrip(";").split())


def validate_schema(connection):

    version = connection.execute("PRAGMA user_version").fetchone()[0]

    require(
        version == SCHEMA_VERSION,
        "Unsupported pipeline control schema version.",
    )

    rows = connection.execute("""
        SELECT type, name, sql
        FROM sqlite_schema
        WHERE name NOT LIKE 'sqlite_%'
        """).fetchall()

    actual = {(kind, name): normalize_sql(sql) for kind, name, sql in rows}

    expected = {key: normalize_sql(sql) for key, sql in EXPECTED_SCHEMA.items()}

    require(
        actual == expected,
        "Unexpected pipeline control schema.",
    )

    require(
        connection.execute("PRAGMA quick_check").fetchall() == [("ok",)],
        "Pipeline control integrity check failed.",
    )


# ==================================================
# PERSISTENT PIPELINE CONTROL STORE
# ==================================================


class PipelineControlStore:

    def __init__(self, path=DEFAULT_PATH):

        self.path = Path(path).absolute()

    @contextmanager
    def _transaction(
        self,
        *,
        write=False,
        initialize=False,
    ):

        require(
            not initialize or write,
            "Initialization requires write access.",
        )

        if initialize:

            prepare_file(self.path)

        validate_path(self.path)

        mode = "rw" if write else "ro"

        connection = sqlite3.connect(
            self.path.as_uri() + "?mode=" + mode,
            uri=True,
            timeout=5,
            isolation_level=None,
        )

        try:

            connection.execute("PRAGMA recursive_triggers=ON")

            if write:

                connection.execute("PRAGMA synchronous=FULL")

                connection.execute("BEGIN IMMEDIATE")

            else:

                connection.execute("PRAGMA query_only=ON")

                connection.execute("BEGIN")

            version = connection.execute("PRAGMA user_version").fetchone()[0]

            if initialize and version == 0:

                objects = connection.execute("""
                    SELECT name
                    FROM sqlite_schema
                    WHERE name NOT LIKE 'sqlite_%'
                    """).fetchall()

                require(
                    not objects,
                    "Unexpected uninitialized control database.",
                )

                for statement in EXPECTED_SCHEMA.values():

                    connection.execute(statement)

                timestamp = utc_now()

                # Fail-closed initial state:
                # new executions remain paused.

                connection.execute(
                    """
                    INSERT INTO pipeline_control_state (
                        singleton,
                        paused,
                        revision,
                        updated_at_utc
                    )
                    VALUES (1, 1, 0, ?)
                    """,
                    (timestamp,),
                )

                connection.execute(
                    """
                    INSERT INTO pipeline_control_history (
                        revision,
                        paused,
                        updated_at_utc
                    )
                    VALUES (0, 1, ?)
                    """,
                    (timestamp,),
                )

                connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")

            validate_schema(connection)

            self._read_state(connection)

            yield connection

            connection.commit()

        except BaseException:

            connection.rollback()

            raise

        finally:

            connection.close()

    def initialize(self):

        with self._transaction(
            write=True,
            initialize=True,
        ) as connection:

            return self._read_state(connection)

    def _read_state(self, connection):

        rows = connection.execute("""
            SELECT
                paused,
                revision,
                updated_at_utc
            FROM pipeline_control_state
            """).fetchall()

        require(
            len(rows) == 1,
            "Invalid pipeline control singleton.",
        )

        paused, revision, timestamp = rows[0]

        require(
            type(paused) is int and paused in (0, 1),
            "Invalid pipeline pause state.",
        )

        require(
            type(revision) is int and 0 <= revision <= MAX_REVISION,
            "Invalid pipeline control revision.",
        )

        validate_timestamp(timestamp)

        history = connection.execute("""
            SELECT
                revision,
                paused,
                updated_at_utc
            FROM pipeline_control_history
            ORDER BY revision
            """)

        expected_revision = 0

        previous_paused = None

        previous_timestamp = None

        latest = None

        for item in history:

            item_revision, item_paused, item_timestamp = item

            require(
                item_revision == expected_revision,
                "Pipeline control history revision gap.",
            )

            require(
                type(item_paused) is int and item_paused in (0, 1),
                "Invalid historical pipeline pause state.",
            )

            parsed_timestamp = validate_timestamp(item_timestamp)

            if expected_revision == 0:

                require(
                    item_paused == 1,
                    "Invalid initial pipeline control state.",
                )

            else:

                require(
                    item_paused != previous_paused,
                    "Invalid repeated control transition.",
                )

                require(
                    parsed_timestamp >= previous_timestamp,
                    "Pipeline control history timestamp rollback.",
                )

            previous_paused = item_paused

            previous_timestamp = parsed_timestamp

            latest = item

            expected_revision += 1

        require(
            latest
            == (
                revision,
                paused,
                timestamp,
            ),
            "Pipeline control state does not match history.",
        )

        return PipelineControlState(
            paused=bool(paused),
            revision=revision,
            updated_at_utc=timestamp,
        )

    def snapshot(self):

        with self._transaction() as connection:

            return self._read_state(connection)

    def set_paused(
        self,
        paused,
        *,
        authorized=False,
        authorization_guard=None,
    ):

        require(
            type(paused) is bool,
            "Pipeline pause state must be a boolean.",
        )

        require(
            controls_authorized(authorized=authorized),
            "Pipeline control authorization is disabled.",
        )

        require(
            authorization_guard is None or callable(authorization_guard),
            "Invalid pipeline authorization guard.",
        )

        with self._transaction(write=True) as connection:

            before = self._read_state(connection)

            require(
                controls_authorized(authorized=authorized),
                "Pipeline control authorization was revoked.",
            )

            if authorization_guard is not None:

                require(
                    authorization_guard() is True,
                    "Pipeline control identity authorization failed.",
                )

            if before.paused is paused:

                return PipelineControlChange(
                    before=before,
                    after=before,
                    state_changed=False,
                )

            require(
                before.revision < MAX_REVISION,
                "Pipeline control revision exhausted.",
            )

            revision = before.revision + 1

            timestamp = utc_now()

            require(
                validate_timestamp(timestamp)
                >= validate_timestamp(before.updated_at_utc),
                "Pipeline control clock rollback.",
            )

            connection.execute(
                """
                INSERT INTO pipeline_control_history (
                    revision,
                    paused,
                    updated_at_utc
                )
                VALUES (?, ?, ?)
                """,
                (
                    revision,
                    int(paused),
                    timestamp,
                ),
            )

            cursor = connection.execute(
                """
                UPDATE pipeline_control_state
                SET
                    paused = ?,
                    revision = ?,
                    updated_at_utc = ?
                WHERE singleton = 1
                  AND revision = ?
                """,
                (
                    int(paused),
                    revision,
                    timestamp,
                    before.revision,
                ),
            )

            require(
                cursor.rowcount == 1,
                "Pipeline control state transition failed.",
            )

            after = self._read_state(connection)

            require(
                after.paused is paused and after.revision == revision,
                "Pipeline control transition could not be verified.",
            )

            return PipelineControlChange(
                before=before,
                after=after,
                state_changed=True,
            )


# ==================================================
# EXECUTION GUARD
# ==================================================


def require_pipeline_unpaused(
    *,
    store=None,
):

    if store is None:

        store = PipelineControlStore()

    require(
        type(store) is PipelineControlStore,
        "Invalid pipeline control store.",
    )

    try:

        state = store.snapshot()

    except Exception:

        raise PipelineControlError(
            "Pipeline control state unavailable. " "New execution blocked."
        ) from None

    require(
        state.paused is False,
        "Pipeline is paused. New execution blocked.",
    )

    return state
