"""Conditional persistence adapter for notebook ledger control."""

import json
import uuid
from pathlib import Path

from databricks_integration import (
    notebook_download_ledger as l,
)

from databricks_integration import (
    notebook_parameters as n,
)

CONTROL_ID = "daily_notebook_download_control"

CONTROL_TABLE = l.LEDGER_TABLE

LIVE_STORE_READY = False

EXPECTED_ROW_FIELDS = frozenset(
    {
        "control_id",
        "revision",
        "document_json",
        "document_sha256",
        "write_id",
    }
)


class NotebookStoreError(RuntimeError):
    """Unsafe or unsuccessful persistence operation."""


class NotebookStoreConflict(NotebookStoreError):
    """Control document changed before persistence."""


class NotebookStoreUncertain(NotebookStoreError):
    """Persistence outcome could not be confirmed."""


def require(condition, message):

    if not condition:
        raise NotebookStoreError(message)


def encode_document(document):

    validated = l.validate_control_document(document)

    raw = n.canonical(validated)

    require(
        len(raw) <= l.MAX_CONTROL_BYTES,
        "Control document exceeds byte limit.",
    )

    return raw.decode("utf-8"), n.sha256(raw)


def build_control_row(document, *, write_id):

    l.validate_execution_id(write_id)

    raw, checksum = encode_document(document)

    return {
        "control_id": CONTROL_ID,
        "revision": document["revision"],
        "document_json": raw,
        "document_sha256": checksum,
        "write_id": write_id,
    }


def decode_control_row(row):

    require(
        type(row) is dict and set(row) == EXPECTED_ROW_FIELDS,
        "Invalid persistent control row.",
    )

    require(
        row["control_id"] == CONTROL_ID,
        "Unexpected control identifier.",
    )

    require(
        type(row["revision"]) is int,
        "Invalid persistent revision.",
    )

    l.validate_execution_id(row["write_id"])

    n.validate_checksum(row["document_sha256"])

    raw = row["document_json"]

    require(
        type(raw) is str,
        "Invalid control document type.",
    )

    encoded = raw.encode("utf-8")

    require(
        0 < len(encoded) <= l.MAX_CONTROL_BYTES,
        "Invalid control document size.",
    )

    require(
        n.sha256(encoded) == row["document_sha256"],
        "Persistent document checksum mismatch.",
    )

    try:

        document = json.loads(
            raw,
            object_pairs_hook=n.reject_duplicate_keys,
            parse_constant=n.reject_json_constant,
        )

        canonical = n.canonical(document)

    except (
        ValueError,
        TypeError,
        RecursionError,
        n.NotebookParameterError,
    ) as exc:

        raise NotebookStoreError("Malformed persistent document.") from exc

    require(
        canonical == encoded,
        "Noncanonical persistent document.",
    )

    document = l.validate_control_document(document)

    require(
        document["revision"] == row["revision"],
        "Persistent revision mismatch.",
    )

    return document


# ============================================================
# DELTA TABLE STATEMENTS
# ============================================================


CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {CONTROL_TABLE} (
    control_id STRING NOT NULL,
    revision BIGINT NOT NULL,
    document_json STRING NOT NULL,
    document_sha256 STRING NOT NULL,
    write_id STRING NOT NULL
)
USING DELTA
TBLPROPERTIES (
    'delta.isolationLevel' = 'Serializable'
)
"""


READ_CONTROL_SQL = f"""
SELECT
    control_id,
    revision,
    document_json,
    document_sha256,
    write_id
FROM {CONTROL_TABLE}
LIMIT 2
"""


UPDATE_CONTROL_SQL = f"""
UPDATE {CONTROL_TABLE}
SET
    revision = :next_revision,
    document_json = :next_document_json,
    document_sha256 = :next_document_sha256,
    write_id = :next_write_id
WHERE
    control_id = :control_id
    AND revision = :expected_revision
    AND document_sha256 = :expected_document_sha256
    AND write_id = :expected_write_id
"""


# ============================================================
# CONDITIONAL UPDATE COORDINATOR
# ============================================================


class NotebookLedgerStore:
    """
    Persistence coordinator using an injected backend.

    This class does not authorize downloads.
    """

    def __init__(self, backend):

        self.backend = backend

    def read(self):

        rows = self.backend.read_rows()

        require(
            type(rows) is list and len(rows) == 1,
            "Expected exactly one control row.",
        )

        row = rows[0]

        document = decode_control_row(row)

        return row, document

    def _commit_prepared(
        self,
        current_row,
        prepared,
    ):

        require(
            prepared["expected_revision"] == current_row["revision"],
            "Prepared revision mismatch.",
        )

        require(
            prepared["previous_document_sha256"] == current_row["document_sha256"],
            "Prepared checksum mismatch.",
        )

        require(
            prepared["next_revision"] == current_row["revision"] + 1,
            "Invalid next revision.",
        )

        next_row = build_control_row(
            prepared["document"],
            write_id=uuid.uuid4().hex,
        )

        require(
            next_row["revision"] == prepared["next_revision"],
            "Next document revision mismatch.",
        )

        require(
            next_row["document_sha256"] == prepared["next_document_sha256"],
            "Next document checksum mismatch.",
        )

        observed_row, _ = self.read()

        if observed_row != current_row:

            raise NotebookStoreConflict(
                "Control record changed. " "Do not retry automatically."
            )

        try:

            self.backend.conditional_update(
                expected=current_row,
                replacement=next_row,
            )

            committed_row, document = self.read()

        except Exception as exc:

            raise NotebookStoreUncertain(
                "Persistence outcome is uncertain. " "Manual review required."
            ) from exc

        if committed_row != next_row:

            raise NotebookStoreUncertain(
                "Committed write could not be confirmed. " "Do not retry automatically."
            )

        return {
            "status": "PERSISTENCE_CONFIRMED",
            "revision": document["revision"],
            "document": document,
            "document_sha256": (committed_row["document_sha256"]),
            "write_id": committed_row["write_id"],
            "execution_id": prepared["execution_id"],
            "persistence_confirmed": True,
            "execution_authorized": False,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
            "production_enabled": False,
        }

    def reserve(self, parameters, *, history_root=None):
        """Reserve against one exact CAS snapshot, after historical evidence checks.

        A history root is mandatory for the live Delta backend and must be the
        fixed daily Volume. The optional offline-only path preserves the pure
        ledger policy/coordinator interface for injected simulation backends.
        The daily runtime always supplies a history root, including in tests.
        """
        if isinstance(self.backend, DeltaControlBackend):
            from databricks_integration import notebook_daily_runtime as r

            require(
                history_root is not None and Path(history_root) == r.VOLUME_ROOT,
                "Live reservation requires the fixed historical evidence root.",
            )

        current_row, document = self.read()

        if history_root is not None:
            # Lazy import avoids the runtime/store dependency cycle. This is a
            # fixed verifier, not a caller-supplied approval callback.
            from databricks_integration import notebook_medallion_runtime as m

            m.verify_completed_batches(history_root, document)

        # Never read a fresh document here. Both the prepared transition and
        # the CAS predicate must bind to the exact snapshot checked above.
        prepared = l.prepare_control_reservation(
            document,
            parameters,
        )

        return self._commit_prepared(
            current_row,
            prepared,
        )

    def transition(
        self,
        *,
        execution_id,
        target_status,
        verified_objects=None,
        verified_measurements=None,
        failure_code=None,
    ):

        current_row, document = self.read()

        prepared = l.prepare_control_transition(
            document,
            execution_id=execution_id,
            target_status=target_status,
            verified_objects=verified_objects,
            verified_measurements=verified_measurements,
            failure_code=failure_code,
        )

        return self._commit_prepared(
            current_row,
            prepared,
        )


# ============================================================
# DATABRICKS DELTA BACKEND
# ============================================================


class DeltaControlBackend:
    """Guarded Spark SQL persistence backend."""

    def __init__(self, spark):

        self.spark = spark

    def read_rows(self):

        require(
            LIVE_STORE_READY is True,
            "Live Delta persistence is disabled.",
        )

        rows = self.spark.sql(READ_CONTROL_SQL).collect()

        return [row.asDict(recursive=True) for row in rows]

    def conditional_update(
        self,
        *,
        expected,
        replacement,
    ):

        require(
            LIVE_STORE_READY is True,
            "Live Delta persistence is disabled.",
        )

        arguments = {
            "control_id": CONTROL_ID,
            "expected_revision": (expected["revision"]),
            "expected_document_sha256": (expected["document_sha256"]),
            "expected_write_id": (expected["write_id"]),
            "next_revision": (replacement["revision"]),
            "next_document_json": (replacement["document_json"]),
            "next_document_sha256": (replacement["document_sha256"]),
            "next_write_id": (replacement["write_id"]),
        }

        self.spark.sql(
            UPDATE_CONTROL_SQL,
            args=arguments,
        ).collect()
