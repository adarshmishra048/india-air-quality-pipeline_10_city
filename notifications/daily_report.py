"""Offline formatting of comprehensive daily Telegram reports."""

import math
import re
from decimal import Decimal

from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo

MAX_MESSAGE_UNITS = 4096

IST = ZoneInfo("Asia/Kolkata")


CITIES = (
    "Delhi",
    "Mumbai",
    "Kolkata",
    "Chennai",
    "Bengaluru",
    "Hyderabad",
    "Lucknow",
    "Jaipur",
    "Pune",
    "Ahmedabad",
)


PIPELINE_STAGES = (
    ("extraction", "OpenAQ extraction"),
    ("supabase_ingestion", "Supabase ingestion"),
    ("databricks_handoff", "Databricks handoff"),
    ("databricks_submission", "Databricks submission"),
    ("databricks_monitoring", "Databricks monitoring"),
    ("bronze_processing", "Bronze processing"),
    ("silver_processing", "Silver processing"),
    ("gold_processing", "Gold processing"),
)


SUPABASE_METRICS = (
    ("database_size", "Database size"),
    ("storage_size", "Storage size"),
    ("egress", "Egress"),
    ("cached_egress", "Cached egress"),
    ("log_ingestion", "Log ingestion"),
    ("log_query", "Log query"),
    ("monthly_active_users", "Monthly active users"),
    ("third_party_mau", "Third-party active users"),
    ("realtime_connections", "Realtime peak connections"),
    ("realtime_messages", "Realtime messages"),
    ("edge_function_invocations", "Edge Function invocations"),
)


OTHER_METRICS = (
    ("openaq_quota", "OpenAQ provider quota"),
    ("databricks_compute", "Databricks compute"),
    ("databricks_storage", "Databricks storage"),
    ("databricks_jobs", "Databricks jobs"),
    ("github_actions_compute", "GitHub Actions compute"),
    ("github_actions_storage", "GitHub Actions storage"),
    ("telegram_usage", "Telegram API usage"),
)


LOCAL_BUDGETS = (
    ("openaq_requests", "OpenAQ requests"),
    ("supabase_requests", "Supabase ingestion requests"),
    ("supabase_uploads", "Supabase uploads"),
    ("supabase_downloads", "Supabase downloads"),
    ("supabase_upload_bytes", "Supabase reserved upload bytes"),
    ("supabase_download_allowance", "Supabase reserved download allowance"),
    ("supabase_management_requests", "Supabase Management API requests (total)"),
    ("supabase_catalog_requests", "Supabase catalog requests (subset)"),
    ("supabase_usage_requests", "Supabase usage monitoring requests (subset)"),
    ("databricks_submissions", "Databricks submissions"),
    ("databricks_monitoring", "Databricks monitoring"),
    ("databricks_cancellations", "Databricks cancellations"),
    ("telegram_requests", "Telegram requests"),
    ("github_actions_requests", "GitHub billing API requests"),
)


STATUS_LABELS = {
    "COMPLETED": "🟢 Completed",
    "PREPARED": "🟢 Prepared",
    "SUBMITTED": "🔵 Submitted",
    "RUNNING": "🔵 Running",
    "REUSED": "🔵 Reused",
    "FAILED": "🔴 Failed",
    "UNCERTAIN": "⚠️ Uncertain",
    "BLOCKED": "🔴 Blocked",
    "PAUSED": "⏸ Paused",
    "INTERRUPTED": "⚠️ Interrupted",
    "PENDING": "⚪ Pending",
    "DRY_RUN": "⚪ Dry run",
    "UNKNOWN": "⚪ Unknown",
    "UNAVAILABLE": "⚪ Unavailable",
}


ALLOWED_UNITS = frozenset(
    {
        "GB",
        "MB",
        "bytes",
        "minutes",
        "hours",
        "requests",
        "messages",
        "users",
        "connections",
        "invocations",
        "DBU",
        "USD",
        "runs",
    }
)


class DailyReportError(ValueError):
    """Raised when daily report evidence is invalid."""


# ==================================================
# VALIDATION
# ==================================================


def require_dict(value, label):

    if type(value) is not dict:
        raise DailyReportError(f"Invalid {label}.")

    return value


def validate_date(value):

    if type(value) is not str:
        raise DailyReportError("Invalid measurement date.")

    try:

        parsed = date.fromisoformat(value)

    except ValueError:

        raise DailyReportError("Invalid measurement date.") from None

    if parsed.isoformat() != value:
        raise DailyReportError("Noncanonical measurement date.")

    if parsed > datetime.now(timezone.utc).date():
        raise DailyReportError("Future measurement date.")

    return value


def validate_timestamp(value):

    if type(value) is not str:
        raise DailyReportError("Invalid evidence timestamp.")

    try:

        parsed = datetime.fromisoformat(value)

        if (
            parsed.tzinfo is None
            or parsed.utcoffset() != timezone.utc.utcoffset(None)
            or parsed.isoformat() != value
            or parsed > datetime.now(timezone.utc)
        ):

            raise ValueError

    except (ValueError, TypeError):

        raise DailyReportError("Invalid evidence timestamp.") from None

    return parsed


def validate_number(value, label):

    if type(value) not in (int, float):
        raise DailyReportError(f"Invalid {label}.")

    if value < 0 or value > 2**63 - 1 or not math.isfinite(value):

        raise DailyReportError(f"Invalid {label}.")

    return value


def validate_count(value, label):

    if type(value) is not int or value < 0 or value > 2**63 - 1:

        raise DailyReportError(f"Invalid {label}.")

    return value


def format_count(value):

    if value is None:
        return "Unknown"

    return f"{validate_count(value, 'count'):,}"


def format_status(value):

    if type(value) is not str:
        raise DailyReportError("Invalid execution status.")

    if value not in STATUS_LABELS:
        raise DailyReportError("Unsupported execution status.")

    return STATUS_LABELS[value]


def message_units(message):

    if type(message) is not str:
        raise DailyReportError("Invalid message.")

    return len(message.encode("utf-16-le")) // 2


# ==================================================
# RESOURCE USAGE FORMATTING
# ==================================================


def usage_indicator(percentage):

    if percentage >= 100:
        return "🔴 EXHAUSTED"

    if percentage >= 90:
        return "🔴 CRITICAL"

    if percentage >= 80:
        return "🔴 BLOCK THRESHOLD"

    if percentage >= 75:
        return "🟠 HIGH"

    if percentage >= 50:
        return "🟡 WARNING"

    if percentage >= 25:
        return "🔵 INFO"

    return "🟢 LOW"


def progress_bar(percentage):

    filled = min(
        10,
        max(0, int(percentage / 10)),
    )

    return "█" * filled + "░" * (10 - filled)


def format_usage_number(value):

    value = validate_number(
        value,
        "usage display value",
    )

    if type(value) is int:
        return f"{value:,}"

    if value.is_integer():
        return f"{int(value):,}"

    if 0 < value < 0.000001:
        return f"{value:.6g}"

    return f"{value:,.6f}".rstrip("0").rstrip(".")


def format_usage(label, evidence):

    if evidence is None:
        return f"{label}: Unknown"

    require_dict(
        evidence,
        "resource usage evidence",
    )

    status = evidence.get(
        "status",
        "UNKNOWN",
    )

    if status == "UNAVAILABLE":
        return f"{label}: Unavailable"

    if status == "UNKNOWN":
        return f"{label}: Unknown"

    if status != "AVAILABLE":
        raise DailyReportError("Invalid resource availability status.")

    used = validate_number(
        evidence.get("used"),
        "resource usage",
    )

    limit = evidence.get("limit")

    unit = evidence.get("unit")

    if type(unit) is not str or unit not in ALLOWED_UNITS:

        raise DailyReportError("Invalid resource unit.")

    observed = validate_timestamp(evidence.get("observed_at_utc"))

    observed_text = observed.strftime("%Y-%m-%d %H:%M UTC")

    if limit is None:

        return (
            f"{label}: {format_usage_number(used)} {unit}\n"
            f"Limit: Unknown\n"
            f"Observed: {observed_text}"
        )

    limit = validate_number(
        limit,
        "resource limit",
    )

    if limit <= 0:
        raise DailyReportError("Resource limit must be positive.")

    percentage = used / limit * 100

    if not math.isfinite(percentage):
        raise DailyReportError("Invalid usage percentage.")

    return (
        f"{label}: "
        f"{format_usage_number(used)}/{format_usage_number(limit)} {unit}\n"
        f"{progress_bar(percentage)} "
        f"{percentage:.2f}% "
        f"{usage_indicator(percentage)}\n"
        f"Observed: {observed_text}"
    )


# ==================================================
# PIPELINE EXECUTION
# ==================================================


def build_pipeline_section(evidence):

    require_dict(
        evidence,
        "pipeline evidence",
    )

    stages = require_dict(
        evidence.get("stages", {}),
        "pipeline stages",
    )

    lines = [
        "⚙️ PIPELINE EXECUTION",
        "",
        "Overall: " + format_status(evidence.get("status", "UNKNOWN")),
    ]

    for key, label in PIPELINE_STAGES:

        status = stages.get(
            key,
            "UNKNOWN",
        )

        lines.append(f"{label}: {format_status(status)}")

    return "\n".join(lines)


# ==================================================
# DATA QUALITY
# ==================================================


def build_quality_section(evidence):

    require_dict(
        evidence,
        "data quality evidence",
    )

    fields = (
        ("cities_covered", "Cities covered"),
        ("measurements", "Measurements"),
        ("accepted_measurements", "Accepted"),
        ("verified_objects", "Verified raw objects"),
        ("sufficient_coverage", "Sufficient coverage"),
        ("duplicates", "Duplicates"),
        ("invalid_measurements", "Invalid measurements"),
        ("quarantined", "Quarantined measurements"),
    )

    lines = [
        "📊 DATA QUALITY SUMMARY",
        "",
    ]

    for key, label in fields:

        value = evidence.get(key)

        if (
            key
            in {
                "cities_covered",
                "sufficient_coverage",
            }
            and value is not None
            and validate_count(value, key) > len(CITIES)
        ):

            raise DailyReportError("Invalid city or coverage count.")

        lines.append(f"{label}: {format_count(value)}")

    return "\n".join(lines)


# ==================================================
# CITY SENSOR SUMMARIES
# ==================================================


def build_city_section(evidence):

    require_dict(
        evidence,
        "city sensor evidence",
    )

    if set(evidence) - set(CITIES):
        raise DailyReportError("Unexpected city in report.")

    lines = [
        "🌫 PM2.5 DAILY SENSOR AVERAGES",
        "",
        "Unit: µg/m³",
        "Selected sensors, not city-wide averages or AQI.",
        "",
    ]

    for city in CITIES:

        record = evidence.get(city)

        if record is None:

            lines.append(f"{city}: Unknown")

            continue

        require_dict(
            record,
            "city sensor summary",
        )

        average = validate_number(
            record.get("average"),
            "PM2.5 average",
        )

        coverage = validate_number(
            record.get("coverage"),
            "measurement coverage",
        )

        if coverage > 100:
            raise DailyReportError("Coverage exceeds 100 percent.")

        count = validate_count(
            record.get("measurement_count"),
            "measurement count",
        )

        sufficient = record.get("coverage_sufficient")

        if type(sufficient) is not bool:
            raise DailyReportError("Invalid coverage status.")

        if count == 0:
            raise DailyReportError("Average supplied without measurements.")

        indicator = "✓" if sufficient else "⚠️"

        lines.append(f"{city}: {average:.2f} µg/m³")

        lines.append(
            f"  {count} measurements | " f"{coverage:.2f}% coverage {indicator}"
        )

    return "\n".join(lines)


# ==================================================
# LOCAL BUDGETS
# ==================================================


def build_budget_section(evidence, period):

    require_dict(
        evidence,
        "local budget evidence",
    )

    if period not in ("daily", "monthly"):
        raise DailyReportError("Invalid budget period.")

    lines = [
        f"🛡 LOCAL {period.upper()} BUDGETS",
        "",
        "Reserved usage, not provider billing.",
        "Budget periods use UTC.",
        "Management API total includes catalog and usage requests; do not add them again.",
        "Catalog exhaustion alone does not prevent use of a valid cached catalog.",
        "",
    ]

    for key, label in LOCAL_BUDGETS:

        lines.append(
            format_usage(
                label,
                evidence.get(key),
            )
        )

    return "\n".join(lines)


# ==================================================
# PROVIDER RESOURCES
# ==================================================


def format_provider_usage(label, usage, details):
    """Display provenance without treating stored evidence as authenticated."""
    if details is None:
        return format_usage(label, usage)
    require_dict(details, "provider resource details")
    status = details.get("status", "UNKNOWN")
    allowed = {
        "NORMAL",
        "INFORMATION",
        "WARNING",
        "HIGH",
        "BLOCKED",
        "CRITICAL",
        "EXHAUSTED",
        "UNKNOWN",
        "UNAVAILABLE",
        "STALE",
    }
    if status not in allowed:
        raise DailyReportError("Invalid provider resource status.")
    if status in {"UNKNOWN", "UNAVAILABLE", "STALE"}:
        lines = [f"{label}: {status.title()}"]
    else:
        lines = [format_usage(label, usage)]
    sources = {
        None: "Unknown",
        "PROVIDER_API": "Provider API (unverified)",
        "PROVIDER_DASHBOARD": "Manual dashboard evidence",
        "LOCAL_LEDGER": "Local ledger (not provider usage)",
    }
    source = details.get("source")
    if source not in sources:
        raise DailyReportError("Invalid provider evidence source.")
    lines.append("Source: " + sources[source])
    observed = details.get("observed_at_utc")
    if observed is not None and (
        usage is None or status in {"UNKNOWN", "UNAVAILABLE", "STALE"}
    ):
        lines.append(
            "Observed: " + validate_timestamp(observed).strftime("%Y-%m-%d %H:%M UTC")
        )
    start = details.get("billing_period_start")
    end = details.get("billing_period_end")
    if start is not None or end is not None:
        try:
            dates = [datetime.fromisoformat(v) for v in (start, end)]
            if (
                any(v.utcoffset() != timezone.utc.utcoffset(None) for v in dates)
                or dates[0] >= dates[1]
            ):
                raise ValueError
        except (ValueError, TypeError):
            raise DailyReportError("Invalid billing period.") from None
        lines.append(
            "Period: "
            + " to ".join(v.strftime("%Y-%m-%d %H:%M UTC") for v in dates)
            + " (end exclusive)"
        )
    else:
        lines.append("Billing period: Unknown")
    return "\n".join(lines)


def build_resource_section(
    evidence,
    *,
    supabase=False,
    details=None,
):

    require_dict(
        evidence,
        "provider resource evidence",
    )

    if supabase:

        heading = "☁️ SUPABASE RESOURCE USAGE"

        metrics = SUPABASE_METRICS

    else:

        heading = "☁️ OTHER PROVIDER RESOURCES"

        metrics = OTHER_METRICS

    lines = [
        heading,
        "",
        "Stored provider evidence; billing unverified.",
        "Unknown does not mean zero.",
        "",
    ]

    if details is not None:
        require_dict(details, "provider resource details")
    for key, label in metrics:
        lines.append(
            format_provider_usage(
                label,
                evidence.get(key),
                None if details is None else details.get(key),
            )
        )

    return "\n".join(lines)


# ==================================================
# SAFETY STATUS
# ==================================================


def format_boolean(value):

    if value is None:
        return "Unknown"

    if type(value) is not bool:
        raise DailyReportError("Invalid safety status.")

    return "Enabled" if value else "Disabled"


def build_safety_section(evidence):

    require_dict(
        evidence,
        "safety evidence",
    )

    heartbeat = evidence.get(
        "heartbeat",
        "UNKNOWN",
    )

    heartbeat_labels = {
        "UNKNOWN": "Unknown",
        "RECENT": "Recent heartbeat received",
        "MISSING": "Heartbeat missing",
        "UNAVAILABLE": "Unavailable",
    }

    if type(heartbeat) is not str or heartbeat not in heartbeat_labels:

        raise DailyReportError("Invalid heartbeat status.")

    lines = [
        "🔒 SAFETY STATUS",
        "",
        "Target operating cost: ₹0",
        "Actual billing: Unverified",
        (
            "Unresolved executions: "
            + format_count(evidence.get("unresolved_executions"))
        ),
        ("Automatic retry: " + format_boolean(evidence.get("automatic_retry_enabled"))),
        (
            "Automatic resume: "
            + format_boolean(evidence.get("automatic_resume_enabled"))
        ),
        (
            "Automatic resend: "
            + format_boolean(evidence.get("automatic_resend_enabled"))
        ),
        ("Notifications: " + format_boolean(evidence.get("notifications_enabled"))),
        (
            "Budget protection: "
            + format_boolean(evidence.get("budget_protection_enabled"))
        ),
        (
            "Resource monitoring: "
            + format_boolean(evidence.get("resource_monitoring_enabled"))
        ),
        ("Laptop heartbeat: " + heartbeat_labels[heartbeat]),
        "",
        "Missing heartbeat does not prove " "the laptop is switched off.",
    ]

    paused = evidence.get("pipeline_paused")
    if paused is not None and type(paused) is not bool:
        raise DailyReportError("Invalid pipeline pause state.")
    lines.append(
        "Pipeline control: "
        + ("Unknown" if paused is None else "Paused" if paused else "Unpaused")
    )
    lines.append("Control state does not confirm active job status.")
    return "\n".join(lines)


# ==================================================
# TELEGRAM MESSAGE SPLITTING
# ==================================================


def split_sections(sections):

    if type(sections) not in (list, tuple):
        raise DailyReportError("Invalid report sections.")

    if not sections:
        raise DailyReportError("Empty report.")

    if len(sections) > 100:
        raise DailyReportError("Too many report sections.")

    body_limit = MAX_MESSAGE_UNITS - 80

    chunks = []
    current = ""

    for section in sections:

        if type(section) is not str or not section.strip():
            raise DailyReportError("Invalid report section.")

        section = section.strip()

        for line in section.splitlines():

            if message_units(line) > body_limit:
                raise DailyReportError("Report line exceeds message limit.")

        # Keep complete sections together whenever possible.

        if message_units(section) <= body_limit:

            candidate = f"{current}\n\n{section}" if current else section

            if message_units(candidate) <= body_limit:

                current = candidate

            else:

                if current.strip():
                    chunks.append(current.strip())

                current = section

            continue

        # Oversized sections may be split at line boundaries.

        if current.strip():

            chunks.append(current.strip())
            current = ""

        for line in section.splitlines():

            candidate = f"{current}\n{line}" if current else line

            if message_units(candidate) > body_limit:

                if current.strip():
                    chunks.append(current.strip())

                current = line

            else:

                current = candidate

    if current.strip():
        chunks.append(current.strip())

    if not chunks or len(chunks) > 20:
        raise DailyReportError("Invalid report message count.")

    messages = []

    total = len(chunks)

    for index, chunk in enumerate(chunks, start=1):

        header = (
            "🇮🇳 INDIA AIR QUALITY MONITOR\n" f"Daily report · Part {index}/{total}\n\n"
        )

        message = header + chunk.strip()

        if message_units(message) > MAX_MESSAGE_UNITS:

            raise DailyReportError("Telegram message limit exceeded.")

        messages.append(message)

    return tuple(messages)


def build_github_billing_section(evidence):
    """Display stored billing totals, never inferred allowance usage."""
    lines = ["💳 GITHUB ACTIONS BILLING", "", "Stored billing evidence; unverified."]
    unknown = "\n".join(lines + ["Billing totals: Unknown"])
    if evidence is None:
        return unknown
    try:
        require_dict(evidence, "GitHub billing evidence")
        status = evidence.get("status")
        if status not in (
            "AVAILABLE_UNVERIFIED",
            "STALE_UNVERIFIED",
            "HISTORICAL_UNVERIFIED",
        ):
            return unknown
        if (
            evidence.get("provider") != "github_actions"
            or evidence.get("provider_billing_verified") is not False
        ):
            return unknown
        year = evidence.get("billing_year")
        month = evidence.get("billing_month")
        if type(year) is not int or type(month) is not int:
            return unknown
        period = date(year, month, 1)
        if period > datetime.now(timezone.utc).date():
            return unknown
        values = []
        for key, label, unit in (
            ("execution_minutes", "Execution minutes", "minutes"),
            ("gross_usage_usd", "Gross usage", "USD"),
            ("discounts_usd", "Discounts", "USD"),
            ("net_usage_usd", "Net usage", "USD"),
        ):
            value = evidence.get(key)
            if type(value) is not str or not re.fullmatch(
                r"[0-9]{1,32}(?:\.[0-9]{1,18})?", value
            ):
                return unknown
            number = Decimal(value)
            values.append((number, f"{label}: {value} {unit}"))
        if values[2][0] > values[1][0] or abs(
            values[1][0] - values[2][0] - values[3][0]
        ) > Decimal("0.000001"):
            return unknown
        lines.append(f"Billing month: {year:04d}-{month:02d} UTC")
        lines.append("Evidence status: " + status.replace("_", " ").title())
        lines.extend(text for _, text in values)
        lines.append("Billing totals are not included-allowance consumption.")
        lines.append("Compute and storage allowances: see provider resources.")
        return "\n".join(lines)
    except (ValueError, TypeError, ArithmeticError):
        return unknown


def build_daily_report(evidence):
    """Return formatted messages without sending them."""

    require_dict(
        evidence,
        "daily report evidence",
    )

    measurement_date = validate_date(evidence.get("measurement_date"))

    generated = validate_timestamp(evidence.get("generated_at_utc"))

    generated_ist = generated.astimezone(IST)

    header = "\n".join(
        [
            "📅 DAILY AIR QUALITY REPORT",
            "",
            f"Measurement date: {measurement_date} UTC",
            ("Generated: " + generated_ist.strftime("%d %b %Y, %I:%M %p IST")),
        ]
    )

    sections = (
        header,
        build_pipeline_section(evidence.get("pipeline", {})),
        build_quality_section(evidence.get("quality", {})),
        build_city_section(evidence.get("cities", {})),
        build_budget_section(
            evidence.get("daily_budgets", {}),
            "daily",
        ),
        build_budget_section(
            evidence.get("monthly_budgets", {}),
            "monthly",
        ),
        build_resource_section(
            evidence.get("supabase_resources", {}),
            supabase=True,
            details=evidence.get("provider_resource_details"),
        ),
        build_resource_section(
            evidence.get("other_resources", {}),
            details=evidence.get("provider_resource_details"),
        ),
        build_github_billing_section(evidence.get("github_billing")),
        build_safety_section(evidence.get("safety", {})),
    )

    return split_sections(sections)
