"""Offline policy for persistent notebook download reservations."""

from datetime import date, datetime, timezone
from copy import deepcopy
import re
import uuid

from databricks_integration import notebook_parameters as n

LEDGER_SCHEMA_VERSION = 1

LEDGER_TABLE = "air_quality.metadata.daily_notebook_download_ledger"

HISTORICAL_LEDGER_TABLE = "air_quality.metadata.supabase_batch_download_ledger"

LIVE_LEDGER_READY = False

DAILY_LIMITS = {
    "batches": 1,
    "download_attempts": 10,
    "read_bytes": 100010,
    "decompressed_bytes": 1000000,
}

MONTHLY_LIMITS = {field: limit * 31 for field, limit in DAILY_LIMITS.items()}

BLOCKING_STATES = frozenset(
    {
        "RESERVED",
        "DOWNLOADING",
        "FAILED",
        "UNCERTAIN",
    }
)

TERMINAL_STATES = frozenset(
    {
        "COMPLETED",
        "FAILED",
        "UNCERTAIN",
    }
)

ALLOWED_STATES = BLOCKING_STATES | TERMINAL_STATES

RESOURCE_FIELDS = frozenset(DAILY_LIMITS)


class NotebookLedgerError(RuntimeError):
    """Invalid or unsafe notebook ledger operation."""


def require(condition, message):

    if not condition:
        raise NotebookLedgerError(message)


def utc_now():

    return datetime.now(timezone.utc)


def validate_execution_id(value):

    require(
        type(value) is str and re.fullmatch(r"[0-9a-f]{32}", value),
        "Invalid execution identifier.",
    )

    return value


def validate_resources(resources):

    require(
        type(resources) is dict and set(resources) == RESOURCE_FIELDS,
        "Invalid resource inventory.",
    )

    for field, value in resources.items():

        require(
            type(value) is int and 1 <= value <= DAILY_LIMITS[field],
            f"Invalid resource allowance: {field}.",
        )

    require(
        resources["batches"] == 1,
        "Exactly one batch required.",
    )

    require(
        resources["download_attempts"] == 10,
        "Exactly ten downloads required.",
    )

    require(
        resources["read_bytes"] >= 20,
        "Invalid minimum read allowance.",
    )

    require(
        resources["decompressed_bytes"] >= 10,
        "Invalid minimum decompression allowance.",
    )

    return dict(resources)


def build_reservation(parameters, *, now=None):
    """Prepare an offline reservation candidate."""

    validated = n.validate_daily_notebook_request(parameters)

    if now is None:
        now = utc_now()

    require(
        isinstance(now, datetime)
        and now.tzinfo is not None
        and now.utcoffset() is not None,
        "Timezone-aware timestamp required.",
    )

    now = now.astimezone(timezone.utc)

    measurement_date = date.fromisoformat(validated["measurement_date_utc"])

    require(
        measurement_date < now.date(),
        "Measurement date is not complete.",
    )

    budget = validated["budget"]["notebook_download_budget"]

    resources = validate_resources(
        {
            "batches": 1,
            "download_attempts": (budget["max_download_attempts"]),
            "read_bytes": (budget["max_download_read_bytes"]),
            "decompressed_bytes": (budget["max_decompressed_bytes"]),
        }
    )

    return {
        "schema_version": LEDGER_SCHEMA_VERSION,
        "execution_id": uuid.uuid4().hex,
        "date_scope": validated["date_scope"],
        "measurement_date_utc": (validated["measurement_date_utc"]),
        "plan_sha256": validated["plan_sha256"],
        "extraction_run_id": validated["lineage"]["extraction_run_id"],
        "live_run_id": validated["lineage"]["live_run_id"],
        "reservation_date_utc": (now.date().isoformat()),
        "reservation_month_utc": (now.strftime("%Y-%m")),
        "reserved_at_utc": now.isoformat(),
        "resources": resources,
        "expected_objects": 10,
        "expected_measurements": validated["inventory"]["total_measurements"],
        "verified_objects": 0,
        "verified_measurements": 0,
        "status": "RESERVED",
        "failure_code": None,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


def validate_record(record):

    require(
        type(record) is dict,
        "Invalid ledger record.",
    )

    require(
        type(record.get("schema_version")) is int and record["schema_version"] == 1,
        "Invalid ledger schema version.",
    )

    validate_execution_id(record.get("execution_id"))

    n.validate_checksum(record.get("plan_sha256"))

    n.validate_run_id(record.get("extraction_run_id"))

    n.validate_run_id(record.get("live_run_id"))

    resources = validate_resources(record.get("resources"))

    try:

        measurement_day = date.fromisoformat(record["measurement_date_utc"])

        reserved_day = date.fromisoformat(record["reservation_date_utc"])

        reserved_at = datetime.fromisoformat(record["reserved_at_utc"])

    except (KeyError, ValueError, TypeError) as exc:

        raise NotebookLedgerError("Invalid reservation chronology.") from exc

    require(
        reserved_at.tzinfo is not None and reserved_at.utcoffset() is not None,
        "Reservation timestamp lacks timezone.",
    )

    require(
        reserved_at.astimezone(timezone.utc).date() == reserved_day,
        "Reservation timestamp mismatch.",
    )

    require(
        record["measurement_date_utc"] == measurement_day.isoformat()
        and record["reservation_date_utc"] == reserved_day.isoformat(),
        "Noncanonical ledger date.",
    )

    require(
        measurement_day < reserved_day,
        "Invalid measurement chronology.",
    )

    require(
        measurement_day.isoformat() not in n.HISTORICAL_PILOT_DATES,
        "Historical measurement date blocked.",
    )

    require(
        record.get("reservation_month_utc") == reserved_day.strftime("%Y-%m"),
        "Reservation month mismatch.",
    )

    require(
        record.get("date_scope") == f"pm25:{measurement_day.isoformat()}",
        "Invalid ledger date scope.",
    )

    status = record.get("status")

    require(
        type(status) is str and status in ALLOWED_STATES,
        "Invalid ledger state.",
    )

    for field in (
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "production_enabled",
    ):

        require(
            record.get(field) is False,
            f"Unsafe ledger flag: {field}.",
        )

    expected_objects = record.get("expected_objects")

    expected_measurements = record.get("expected_measurements")

    verified_objects = record.get("verified_objects")

    verified_measurements = record.get("verified_measurements")

    require(
        type(expected_objects) is int and expected_objects == 10,
        "Invalid expected object count.",
    )

    require(
        type(expected_measurements) is int and 10 <= expected_measurements <= 1000,
        "Invalid expected measurement count.",
    )

    require(
        type(verified_objects) is int and 0 <= verified_objects <= 10,
        "Invalid verified object count.",
    )

    require(
        type(verified_measurements) is int
        and 0 <= verified_measurements <= expected_measurements,
        "Invalid verified measurement count.",
    )

    require(
        verified_objects <= verified_measurements <= verified_objects * 100,
        "Verified inventory count mismatch.",
    )

    if status == "RESERVED":

        require(
            verified_objects == 0 and verified_measurements == 0,
            "Reserved batch already processed.",
        )

    if status == "COMPLETED":

        require(
            verified_objects == expected_objects
            and verified_measurements == expected_measurements,
            "Incomplete successful batch.",
        )

    if status in {"FAILED", "UNCERTAIN"}:

        require(
            type(record.get("failure_code")) is str
            and re.fullmatch(
                r"[A-Z][A-Z0-9_]{0,63}",
                record["failure_code"],
            ),
            "Invalid failure code.",
        )

    else:

        require(
            record.get("failure_code") is None,
            "Unexpected failure code.",
        )

    return deepcopy(record)


def calculate_usage(records, *, reservation_date):

    require(
        type(reservation_date) is date,
        "Reservation date required.",
    )

    require(
        type(records) is list,
        "Invalid ledger record collection.",
    )

    daily = {field: 0 for field in RESOURCE_FIELDS}

    monthly = dict(daily)

    seen_scopes = set()
    seen_executions = set()
    seen_extractions = set()

    for item in records:

        record = validate_record(item)

        scope = record["date_scope"]
        execution = record["execution_id"]
        extraction = record["extraction_run_id"]

        require(
            scope not in seen_scopes,
            "Duplicate ledger date scope.",
        )

        require(
            execution not in seen_executions,
            "Duplicate ledger execution.",
        )

        require(
            extraction not in seen_extractions,
            "Duplicate extraction execution.",
        )

        seen_scopes.add(scope)
        seen_executions.add(execution)
        seen_extractions.add(extraction)

        record_day = date.fromisoformat(record["reservation_date_utc"])

        require(
            record_day <= reservation_date,
            "Future reservation detected.",
        )

        for field, value in record["resources"].items():

            if record_day == reservation_date:

                daily[field] += value

            if (
                record_day.year == reservation_date.year
                and record_day.month == reservation_date.month
            ):

                monthly[field] += value

    for field in RESOURCE_FIELDS:

        require(
            daily[field] <= DAILY_LIMITS[field],
            f"Existing daily budget exceeded: {field}.",
        )

        require(
            monthly[field] <= MONTHLY_LIMITS[field],
            f"Existing monthly budget exceeded: {field}.",
        )

    return {
        "daily": daily,
        "monthly": monthly,
    }


def evaluate_reservation(records, candidate):
    """Evaluate policy without persisting or authorizing."""

    candidate = validate_record(candidate)

    require(
        candidate["status"] == "RESERVED",
        "Candidate must be a new reservation.",
    )

    reservation_date = date.fromisoformat(candidate["reservation_date_utc"])

    usage = calculate_usage(
        records,
        reservation_date=reservation_date,
    )

    for item in records:

        record = validate_record(item)

        require(
            record["date_scope"] != candidate["date_scope"],
            "Batch already registered.",
        )

        require(
            record["execution_id"] != candidate["execution_id"],
            "Execution already registered.",
        )

        require(
            record["extraction_run_id"] != candidate["extraction_run_id"],
            "Extraction already registered.",
        )

        require(
            record["status"] not in BLOCKING_STATES,
            "Unresolved batch requires manual review.",
        )

    for field, amount in candidate["resources"].items():

        require(
            usage["daily"][field] + amount <= DAILY_LIMITS[field],
            f"Daily resource budget exceeded: {field}.",
        )

        require(
            usage["monthly"][field] + amount <= MONTHLY_LIMITS[field],
            f"Monthly resource budget exceeded: {field}.",
        )

    projected = calculate_usage(
        records + [candidate],
        reservation_date=reservation_date,
    )

    return {
        "status": "RESERVATION_POLICY_VALIDATED",
        "candidate": deepcopy(candidate),
        "usage_before": usage,
        "projected_usage": projected,
        "reservation_persisted": False,
        "execution_authorized": False,
        "cloud_requests_made": 0,
        "automatic_retry_enabled": False,
        "automatic_resume_enabled": False,
        "production_enabled": False,
    }


def transition_record(
    record,
    *,
    execution_id,
    target_status,
    verified_objects=None,
    verified_measurements=None,
    failure_code=None,
):
    """Evaluate a state transition without persistence."""

    record = validate_record(record)

    validate_execution_id(execution_id)

    require(
        record["execution_id"] == execution_id,
        "Execution ownership mismatch.",
    )

    transitions = {
        "RESERVED": {
            "DOWNLOADING",
            "FAILED",
            "UNCERTAIN",
        },
        "DOWNLOADING": {
            "DOWNLOADING",
            "COMPLETED",
            "FAILED",
            "UNCERTAIN",
        },
    }

    require(
        type(target_status) is str
        and target_status in transitions.get(record["status"], set()),
        "Forbidden ledger state transition.",
    )

    updated = deepcopy(record)

    updated["status"] = target_status

    updated["failure_code"] = failure_code

    if verified_objects is not None:

        require(
            type(verified_objects) is int
            and verified_objects >= record["verified_objects"],
            "Verified object count cannot decrease.",
        )

        updated["verified_objects"] = verified_objects

    if verified_measurements is not None:

        require(
            type(verified_measurements) is int
            and verified_measurements >= record["verified_measurements"],
            "Verified measurement count cannot decrease.",
        )

        updated["verified_measurements"] = verified_measurements

    return validate_record(updated)


# ============================================================
# STRICT PERSISTENT RECORD VALIDATION
# ============================================================

EXPECTED_RECORD_FIELDS = frozenset(
    {
        "schema_version",
        "execution_id",
        "date_scope",
        "measurement_date_utc",
        "plan_sha256",
        "extraction_run_id",
        "live_run_id",
        "reservation_date_utc",
        "reservation_month_utc",
        "reserved_at_utc",
        "resources",
        "expected_objects",
        "expected_measurements",
        "verified_objects",
        "verified_measurements",
        "status",
        "failure_code",
        "automatic_retry_enabled",
        "automatic_resume_enabled",
        "production_enabled",
    }
)


def validate_persistent_record(record):

    require(
        type(record) is dict and set(record) == EXPECTED_RECORD_FIELDS,
        "Unexpected persistent record schema.",
    )

    try:

        validated = validate_record(record)

    except n.NotebookParameterError as exc:

        raise NotebookLedgerError("Invalid persistent record metadata.") from exc

    reserved_at = datetime.fromisoformat(validated["reserved_at_utc"])

    require(
        reserved_at.utcoffset() == timezone.utc.utcoffset(None),
        "Persistent timestamp must use UTC.",
    )

    remaining_objects = validated["expected_objects"] - validated["verified_objects"]

    remaining_measurements = (
        validated["expected_measurements"] - validated["verified_measurements"]
    )

    require(
        remaining_objects <= remaining_measurements <= remaining_objects * 100,
        "Remaining inventory cannot be reconciled.",
    )

    return validated


# ============================================================
# VERSIONED CONTROL DOCUMENT
# ============================================================

MAX_CONTROL_RECORDS = 10000
MAX_CONTROL_BYTES = 16000000

CONTROL_FIELDS = frozenset(
    {
        "schema_version",
        "revision",
        "records",
    }
)


def empty_control_document():

    return {
        "schema_version": 1,
        "revision": 0,
        "records": [],
    }


def validate_control_document(document, *, now=None):

    if now is None:
        now = utc_now()

    require(
        isinstance(now, datetime)
        and now.tzinfo is not None
        and now.utcoffset() is not None,
        "Timezone-aware timestamp required.",
    )

    now = now.astimezone(timezone.utc)

    require(
        type(document) is dict and set(document) == CONTROL_FIELDS,
        "Invalid control document schema.",
    )

    require(
        type(document["schema_version"]) is int and document["schema_version"] == 1,
        "Invalid control schema version.",
    )

    require(
        type(document["revision"]) is int and 0 <= document["revision"] < 2**63 - 1,
        "Invalid control revision.",
    )

    records = document["records"]

    require(
        type(records) is list and len(records) <= MAX_CONTROL_RECORDS,
        "Invalid control record inventory.",
    )

    require(
        document["revision"] >= len(records),
        "Control revision is inconsistent.",
    )

    validated = [validate_persistent_record(record) for record in records]

    daily_usage = {}
    monthly_usage = {}
    seen_live_runs = set()
    unresolved_count = 0

    for record in validated:

        reserved_at = datetime.fromisoformat(record["reserved_at_utc"])

        require(
            reserved_at <= now,
            "Future reservation timestamp.",
        )

        live_id = record["live_run_id"]

        require(
            live_id not in seen_live_runs,
            "Duplicate live run identifier.",
        )

        seen_live_runs.add(live_id)

        if record["status"] in BLOCKING_STATES:

            unresolved_count += 1

        day = record["reservation_date_utc"]
        month = record["reservation_month_utc"]

        daily = daily_usage.setdefault(
            day,
            dict.fromkeys(RESOURCE_FIELDS, 0),
        )

        monthly = monthly_usage.setdefault(
            month,
            dict.fromkeys(RESOURCE_FIELDS, 0),
        )

        for field, amount in record["resources"].items():

            daily[field] += amount
            monthly[field] += amount

            require(
                daily[field] <= DAILY_LIMITS[field],
                "Historical daily budget exceeded.",
            )

            require(
                monthly[field] <= MONTHLY_LIMITS[field],
                "Historical monthly budget exceeded.",
            )

    require(
        unresolved_count <= 1,
        "Multiple unresolved batches detected.",
    )

    calculate_usage(
        validated,
        reservation_date=now.date(),
    )

    require(
        len(n.canonical(document)) <= MAX_CONTROL_BYTES,
        "Control document byte limit exceeded.",
    )

    return deepcopy(document)


def prepare_control_reservation(
    document,
    parameters,
    *,
    now=None,
):

    if now is None:
        now = utc_now()

    current = validate_control_document(
        document,
        now=now,
    )

    candidate = build_reservation(
        parameters,
        now=now,
    )

    evaluation = evaluate_reservation(
        current["records"],
        candidate,
    )

    updated = deepcopy(current)

    updated["revision"] += 1

    updated["records"].append(candidate)

    updated = validate_control_document(
        updated,
        now=now,
    )

    return {
        "status": "CONTROL_RESERVATION_PREPARED",
        "expected_revision": current["revision"],
        "next_revision": updated["revision"],
        "previous_document_sha256": n.sha256(n.canonical(current)),
        "next_document_sha256": n.sha256(n.canonical(updated)),
        "document": updated,
        "execution_id": candidate["execution_id"],
        "projected_usage": evaluation["projected_usage"],
        "reservation_persisted": False,
        "execution_authorized": False,
        "cloud_requests_made": 0,
    }


def prepare_control_transition(
    document,
    *,
    execution_id,
    target_status,
    verified_objects=None,
    verified_measurements=None,
    failure_code=None,
    now=None,
):

    if now is None:
        now = utc_now()

    current = validate_control_document(
        document,
        now=now,
    )

    validate_execution_id(execution_id)

    matches = [
        index
        for index, record in enumerate(current["records"])
        if record["execution_id"] == execution_id
    ]

    require(
        len(matches) == 1,
        "Execution record not uniquely identified.",
    )

    index = matches[0]

    record = current["records"][index]

    updated_record = transition_record(
        record,
        execution_id=execution_id,
        target_status=target_status,
        verified_objects=verified_objects,
        verified_measurements=verified_measurements,
        failure_code=failure_code,
    )

    updated = deepcopy(current)

    updated["revision"] += 1

    updated["records"][index] = updated_record

    updated = validate_control_document(
        updated,
        now=now,
    )

    return {
        "status": "CONTROL_TRANSITION_PREPARED",
        "expected_revision": current["revision"],
        "next_revision": updated["revision"],
        "previous_document_sha256": n.sha256(n.canonical(current)),
        "next_document_sha256": n.sha256(n.canonical(updated)),
        "document": updated,
        "execution_id": execution_id,
        "transition_persisted": False,
        "execution_authorized": False,
        "cloud_requests_made": 0,
    }
