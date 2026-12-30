"""Offline integration coordinator for dynamic notebook ingestion."""

from databricks_integration import notebook_parameters as n
from databricks_integration import notebook_download_ledger as l
from databricks_integration import notebook_ledger_store as s
from databricks_integration import notebook_request_guard as g
from databricks_integration import notebook_payload as p

LIVE_EXECUTION_READY = False


class NotebookExecutionError(RuntimeError):
    """Unsafe or incomplete notebook execution."""


def require(condition, message):

    if not condition:
        raise NotebookExecutionError(message)


def verify_execution_record(
    store,
    *,
    execution_id,
    plan_sha256,
    expected_status,
    verified_objects,
    verified_measurements,
):

    _, document = store.read()

    matches = [
        record
        for record in document["records"]
        if record["execution_id"] == execution_id
    ]

    require(
        len(matches) == 1,
        "Execution record not uniquely identified.",
    )

    record = matches[0]

    require(
        record["plan_sha256"] == plan_sha256,
        "Persistent plan checksum mismatch.",
    )

    require(
        record["status"] == expected_status,
        "Unexpected persistent execution state.",
    )

    require(
        record["verified_objects"] == verified_objects,
        "Persistent object count mismatch.",
    )

    require(
        record["verified_measurements"] == verified_measurements,
        "Persistent measurement count mismatch.",
    )

    require(
        record["reservation_date_utc"] == g.utc_now().date().isoformat(),
        "UTC reservation date changed.",
    )

    return record


def preserve_uncertain(
    store,
    *,
    execution_id,
    plan_sha256,
):
    """Best-effort uncertainty preservation."""

    try:

        _, document = store.read()

        matches = [
            record
            for record in document["records"]
            if record["execution_id"] == execution_id
        ]

        if len(matches) != 1:
            return False

        record = matches[0]

        if record["plan_sha256"] != plan_sha256:
            return False

        if record["status"] not in {
            "RESERVED",
            "DOWNLOADING",
        }:
            return False

        result = store.transition(
            execution_id=execution_id,
            target_status="UNCERTAIN",
            failure_code="EXECUTION_UNCERTAIN",
        )

        return result["persistence_confirmed"] is True

    except BaseException:

        return False


def execute_offline_batch(
    parameters,
    *,
    store,
    download,
    persist,
):
    """
    Exercise the complete lifecycle using test adapters.

    Never use real network or cloud storage callbacks
    with this offline coordinator.
    """

    require(
        LIVE_EXECUTION_READY is False,
        "Unexpected execution interlock.",
    )

    require(
        type(store) is s.NotebookLedgerStore,
        "Invalid ledger store.",
    )

    require(
        not isinstance(
            store.backend,
            s.DeltaControlBackend,
        ),
        "Live Delta backend prohibited.",
    )

    require(
        callable(download),
        "Invalid download adapter.",
    )

    require(
        callable(persist),
        "Invalid persistence adapter.",
    )

    validated = n.validate_daily_notebook_request(parameters)

    plan = validated["plan"]

    checksum = validated["plan_sha256"]

    guard = g.DownloadRequestGuard(
        parameters,
        reservation_date=(g.utc_now().date().isoformat()),
    )

    execution_id = None

    verified_objects = 0
    verified_measurements = 0

    verified_original_bytes = 0
    verified_compressed_bytes = 0

    try:

        reservation = store.reserve(parameters)

        require(
            reservation["persistence_confirmed"] is True,
            "Reservation not confirmed.",
        )

        execution_id = reservation["execution_id"]

        verify_execution_record(
            store,
            execution_id=execution_id,
            plan_sha256=checksum,
            expected_status="RESERVED",
            verified_objects=0,
            verified_measurements=0,
        )

        active = store.transition(
            execution_id=execution_id,
            target_status="DOWNLOADING",
        )

        require(
            active["persistence_confirmed"] is True,
            "Downloading state not confirmed.",
        )

        for obj in plan["objects"]:

            verify_execution_record(
                store,
                execution_id=execution_id,
                plan_sha256=checksum,
                expected_status="DOWNLOADING",
                verified_objects=verified_objects,
                verified_measurements=(verified_measurements),
            )

            key = obj["key"]

            guard.arm(key)

            response = download(
                key=key,
                guard=guard,
            )

            original = p.verify_download_response(
                response,
                obj,
            )

            guard.require_single_send()

            require(
                len(original) == obj["original_size_bytes"],
                "Verified original size mismatch.",
            )

            require(
                n.sha256(original) == obj["original_sha256"],
                "Verified original checksum mismatch.",
            )

            verify_execution_record(
                store,
                execution_id=execution_id,
                plan_sha256=checksum,
                expected_status="DOWNLOADING",
                verified_objects=verified_objects,
                verified_measurements=(verified_measurements),
            )

            persisted = persist(
                obj=dict(obj),
                original=original,
                execution_id=execution_id,
            )

            require(
                persisted is True,
                "Raw persistence not confirmed.",
            )

            guard.confirm_verified_object(key)

            verified_objects += 1

            verified_measurements += obj["measurement_count"]

            verified_original_bytes += len(original)

            verified_compressed_bytes += obj["compressed_size_bytes"]

            progress = store.transition(
                execution_id=execution_id,
                target_status="DOWNLOADING",
                verified_objects=verified_objects,
                verified_measurements=(verified_measurements),
            )

            require(
                progress["persistence_confirmed"] is True,
                "Progress persistence not confirmed.",
            )

        guard.require_complete()

        require(
            verified_objects == 10,
            "Incomplete object inventory.",
        )

        require(
            verified_measurements == plan["total_measurements"],
            "Measurement total mismatch.",
        )

        require(
            verified_original_bytes == plan["total_original_bytes"],
            "Original byte total mismatch.",
        )

        require(
            verified_compressed_bytes == plan["total_compressed_bytes"],
            "Compressed byte total mismatch.",
        )

        verify_execution_record(
            store,
            execution_id=execution_id,
            plan_sha256=checksum,
            expected_status="DOWNLOADING",
            verified_objects=verified_objects,
            verified_measurements=verified_measurements,
        )

        completed = store.transition(
            execution_id=execution_id,
            target_status="COMPLETED",
            verified_objects=verified_objects,
            verified_measurements=verified_measurements,
        )

        require(
            completed["persistence_confirmed"] is True,
            "Completion persistence not confirmed.",
        )

        return {
            "schema_version": 1,
            "status": "COMPLETED",
            "execution_mode": "offline_simulation",
            "execution_id": execution_id,
            "date_scope": validated["date_scope"],
            "measurement_date_utc": (validated["measurement_date_utc"]),
            "plan_sha256": checksum,
            "verified_objects": verified_objects,
            "verified_measurements": (verified_measurements),
            "verified_original_bytes": (verified_original_bytes),
            "verified_compressed_bytes": (verified_compressed_bytes),
            "request_guard": guard.snapshot(),
            "ledger_revision": completed["revision"],
            "ledger_status": "COMPLETED",
            "execution_authorized": False,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
            "production_enabled": False,
        }

    except BaseException as exc:

        guard.abort()

        if execution_id is not None:

            preserved = preserve_uncertain(
                store,
                execution_id=execution_id,
                plan_sha256=checksum,
            )

            if preserved:

                exc.add_note(
                    "Uncertain execution preserved. " "Manual review required."
                )

            else:

                exc.add_note(
                    "Terminal ledger state could not "
                    "be confirmed. Manual review required."
                )

        else:

            exc.add_note(
                "Reservation was not confirmed. "
                "Inspect persistent state before retrying."
            )

        raise
