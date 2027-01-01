"""Offline regression tests for comprehensive daily reports."""

import math
import socket
import subprocess

from datetime import datetime, timedelta, timezone

import pytest
import requests

from notifications import daily_report as r

# ==================================================
# OFFLINE SAFETY
# ==================================================


@pytest.fixture(autouse=True)
def prohibit_external_requests(monkeypatch):

    def forbidden(*args, **kwargs):

        pytest.fail("External requests are prohibited.")

    monkeypatch.setattr(
        socket.socket,
        "connect",
        forbidden,
    )

    monkeypatch.setattr(
        socket.socket,
        "connect_ex",
        forbidden,
    )

    monkeypatch.setattr(
        socket,
        "create_connection",
        forbidden,
    )

    monkeypatch.setattr(
        subprocess,
        "Popen",
        forbidden,
    )

    monkeypatch.setattr(
        requests.Session,
        "request",
        forbidden,
    )


# ==================================================
# TEST FIXTURES
# ==================================================


@pytest.fixture
def timestamp():

    return datetime.now(timezone.utc).isoformat()


@pytest.fixture
def evidence(timestamp):

    return {
        "measurement_date": "2026-12-29",
        "generated_at_utc": timestamp,
        "pipeline": {
            "status": "UNCERTAIN",
            "stages": {
                "extraction": "COMPLETED",
                "supabase_ingestion": "COMPLETED",
                "databricks_submission": "UNCERTAIN",
            },
        },
        "quality": {
            "cities_covered": 10,
            "measurements": 709,
            "accepted_measurements": 709,
            "verified_objects": 10,
            "sufficient_coverage": 9,
            "duplicates": 0,
            "invalid_measurements": 0,
            "quarantined": 0,
        },
        "cities": {
            city: {
                "average": 50.0,
                "coverage": 95.0,
                "measurement_count": 90,
                "coverage_sufficient": True,
            }
            for city in r.CITIES
        },
        "daily_budgets": {},
        "monthly_budgets": {},
        "supabase_resources": {},
        "other_resources": {},
        "safety": {
            "unresolved_executions": 1,
            "automatic_retry_enabled": False,
            "automatic_resume_enabled": False,
            "automatic_resend_enabled": False,
            "notifications_enabled": True,
            "budget_protection_enabled": True,
            "resource_monitoring_enabled": None,
            "heartbeat": "UNKNOWN",
        },
    }


@pytest.fixture
def resource(timestamp):

    return {
        "status": "AVAILABLE",
        "used": 20,
        "limit": 50,
        "unit": "requests",
        "observed_at_utc": timestamp,
    }


# ==================================================
# COMPLETE REPORT
# ==================================================


def test_complete_report(evidence):

    messages = r.build_daily_report(evidence)

    assert type(messages) is tuple
    assert messages

    combined = "\n".join(messages)

    assert "DAILY AIR QUALITY REPORT" in combined
    assert "PIPELINE EXECUTION" in combined
    assert "DATA QUALITY SUMMARY" in combined
    assert "PM2.5 DAILY SENSOR AVERAGES" in combined
    assert "LOCAL DAILY BUDGETS" in combined
    assert "LOCAL MONTHLY BUDGETS" in combined
    assert "SUPABASE RESOURCE USAGE" in combined
    assert "OTHER PROVIDER RESOURCES" in combined
    assert "SAFETY STATUS" in combined

    assert all(r.message_units(message) <= r.MAX_MESSAGE_UNITS for message in messages)


@pytest.mark.parametrize(
    "city",
    r.CITIES,
)
def test_all_cities(evidence, city):

    combined = "\n".join(r.build_daily_report(evidence))

    assert f"{city}: 50.00 µg/m³" in combined


@pytest.mark.parametrize(
    "key,label",
    r.SUPABASE_METRICS,
)
def test_all_supabase_metrics(
    evidence,
    key,
    label,
):

    combined = "\n".join(r.build_daily_report(evidence))

    assert f"{label}: Unknown" in combined


@pytest.mark.parametrize(
    "key,label",
    r.OTHER_METRICS,
)
def test_other_provider_metrics(
    evidence,
    key,
    label,
):

    combined = "\n".join(r.build_daily_report(evidence))

    assert f"{label}: Unknown" in combined


@pytest.mark.parametrize(
    "key,label",
    r.LOCAL_BUDGETS,
)
def test_local_budget_metrics(
    evidence,
    key,
    label,
):

    combined = "\n".join(r.build_daily_report(evidence))

    assert combined.count(f"{label}: Unknown") == 2


def test_sensor_average_disclaimer(evidence):

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Selected sensors, not city-wide averages or AQI." in combined


def test_ist_timestamp(evidence):

    evidence["generated_at_utc"] = "2026-12-29T03:30:00+00:00"

    combined = "\n".join(r.build_daily_report(evidence))

    assert "29 Dec 2026, 09:00 AM IST" in combined


# ==================================================
# MISSING AND UNKNOWN EVIDENCE
# ==================================================


def test_minimal_report(timestamp):

    messages = r.build_daily_report(
        {
            "measurement_date": "2026-12-29",
            "generated_at_utc": timestamp,
        }
    )

    combined = "\n".join(messages)

    assert "Measurements: Unknown" in combined
    assert "Delhi: Unknown" in combined
    assert "Actual billing: Unverified" in combined


def test_missing_city(evidence):

    del evidence["cities"]["Delhi"]

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Delhi: Unknown" in combined


def test_insufficient_coverage(evidence):

    evidence["cities"]["Ahmedabad"] = {
        "average": 55.22,
        "coverage": 65.62,
        "measurement_count": 63,
        "coverage_sufficient": False,
    }

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Ahmedabad: 55.22 µg/m³" in combined
    assert "65.62% coverage ⚠️" in combined


@pytest.mark.parametrize(
    "value,expected",
    [
        (None, "Unknown"),
        ({"status": "UNKNOWN"}, "Unknown"),
        ({"status": "UNAVAILABLE"}, "Unavailable"),
    ],
)
def test_resource_availability(
    value,
    expected,
):

    assert (
        r.format_usage(
            "Storage",
            value,
        )
        == f"Storage: {expected}"
    )


def test_unknown_resource_limit(resource):

    resource["limit"] = None

    result = r.format_usage(
        "Requests",
        resource,
    )

    assert "Limit: Unknown" in result
    assert "20 requests" in result
    assert "%" not in result


def test_zero_usage_is_not_unknown(resource):

    resource["used"] = 0

    result = r.format_usage(
        "Requests",
        resource,
    )

    assert "0/50 requests" in result
    assert "0.00%" in result


# ==================================================
# RESOURCE THRESHOLDS
# ==================================================


@pytest.mark.parametrize(
    "percentage,expected",
    [
        (0, "LOW"),
        (24.99, "LOW"),
        (25, "INFO"),
        (49.99, "INFO"),
        (50, "WARNING"),
        (74.99, "WARNING"),
        (75, "HIGH"),
        (79.99, "HIGH"),
        (80, "BLOCK THRESHOLD"),
        (89.99, "BLOCK THRESHOLD"),
        (90, "CRITICAL"),
        (99.99, "CRITICAL"),
        (100, "EXHAUSTED"),
        (150, "EXHAUSTED"),
    ],
)
def test_resource_thresholds(
    percentage,
    expected,
):

    assert r.usage_indicator(percentage).endswith(expected)


@pytest.mark.parametrize(
    "percentage,filled",
    [
        (0, 0),
        (9.99, 0),
        (10, 1),
        (25, 2),
        (50, 5),
        (75, 7),
        (80, 8),
        (90, 9),
        (100, 10),
        (150, 10),
    ],
)
def test_progress_bar(
    percentage,
    filled,
):

    result = r.progress_bar(percentage)

    assert len(result) == 10
    assert result.count("█") == filled
    assert result.count("░") == 10 - filled


def test_resource_above_limit(resource):

    resource["used"] = 75

    result = r.format_usage(
        "Requests",
        resource,
    )

    assert "150.00%" in result
    assert "EXHAUSTED" in result


# ==================================================
# INVALID EVIDENCE
# ==================================================


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        [],
        "",
        "2026-02-30",
        "20261229",
        "2026-12-29T00:00:00",
        "9999-12-31",
    ],
)
def test_invalid_measurement_date(
    evidence,
    value,
):

    evidence["measurement_date"] = value

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        123,
        [],
        "",
        "invalid",
        "2026-12-29T00:00:00",
        "2026-12-29T00:00:00+05:30",
        "2026-12-29T00:00:00Z",
        "2026-12-29X00:00:00+00:00",
    ],
)
def test_invalid_timestamp(value):

    with pytest.raises(r.DailyReportError):

        r.validate_timestamp(value)


def test_future_timestamp():

    future = (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()

    with pytest.raises(r.DailyReportError):

        r.validate_timestamp(future)


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        -1,
        "50",
        [],
        {},
        math.nan,
        math.inf,
        -math.inf,
        2**63,
    ],
)
def test_invalid_numbers(value):

    with pytest.raises(r.DailyReportError):

        r.validate_number(value, "test number")


@pytest.mark.parametrize(
    "value",
    [
        None,
        True,
        False,
        -1,
        1.5,
        "10",
        [],
        {},
        2**63,
    ],
)
def test_invalid_counts(value):

    with pytest.raises(r.DailyReportError):

        r.validate_count(value, "test count")


@pytest.mark.parametrize(
    "field,value",
    [
        ("used", -1),
        ("used", True),
        ("used", math.nan),
        ("used", math.inf),
        ("limit", 0),
        ("limit", -1),
        ("limit", False),
        ("limit", math.inf),
        ("unit", "invalid"),
        ("unit", None),
        ("status", "INVALID"),
        ("observed_at_utc", "invalid"),
    ],
)
def test_invalid_resource_evidence(
    resource,
    field,
    value,
):

    resource[field] = value

    with pytest.raises(r.DailyReportError):

        r.format_usage(
            "Requests",
            resource,
        )


@pytest.mark.parametrize(
    "field,value",
    [
        ("average", -1),
        ("average", math.nan),
        ("average", math.inf),
        ("coverage", -1),
        ("coverage", 101),
        ("coverage", math.nan),
        ("measurement_count", 0),
        ("measurement_count", -1),
        ("measurement_count", True),
        ("coverage_sufficient", 1),
        ("coverage_sufficient", None),
    ],
)
def test_invalid_city_evidence(
    evidence,
    field,
    value,
):

    evidence["cities"]["Delhi"][field] = value

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


def test_unexpected_city(evidence):

    evidence["cities"]["Unexpected"] = {}

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


@pytest.mark.parametrize(
    "field",
    [
        "cities_covered",
        "sufficient_coverage",
    ],
)
def test_excessive_city_count(
    evidence,
    field,
):

    evidence["quality"][field] = 11

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


@pytest.mark.parametrize(
    "status",
    [
        None,
        True,
        123,
        [],
        "",
        "INVALID",
    ],
)
def test_invalid_pipeline_status(
    evidence,
    status,
):

    evidence["pipeline"]["status"] = status

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


# ==================================================
# SAFETY STATUS
# ==================================================


def test_safety_flags(evidence):

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Automatic retry: Disabled" in combined
    assert "Automatic resume: Disabled" in combined
    assert "Automatic resend: Disabled" in combined
    assert "Budget protection: Enabled" in combined
    assert "Resource monitoring: Unknown" in combined
    assert "Unresolved executions: 1" in combined


def test_missing_heartbeat(evidence):

    evidence["safety"]["heartbeat"] = "MISSING"

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Laptop heartbeat: Heartbeat missing" in combined

    assert "Missing heartbeat does not prove " "the laptop is switched off." in combined


def test_notifications_disabled(evidence):

    evidence["safety"]["notifications_enabled"] = False

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Notifications: Disabled" in combined
    assert "Budget protection: Enabled" in combined


def test_invalid_safety_flag(evidence):

    evidence["safety"]["notifications_enabled"] = 1

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


def test_invalid_heartbeat(evidence):

    evidence["safety"]["heartbeat"] = "INVALID"

    with pytest.raises(r.DailyReportError):

        r.build_daily_report(evidence)


def test_cost_is_not_guaranteed(evidence):

    combined = "\n".join(r.build_daily_report(evidence))

    assert "Target operating cost: ₹0" in combined
    assert "Actual billing: Unverified" in combined


# ==================================================
# TELEGRAM MESSAGE LIMITS
# ==================================================


@pytest.mark.parametrize(
    "message,expected",
    [
        ("", 0),
        ("Hello", 5),
        ("₹", 1),
        ("🚀", 2),
        ("🇮🇳", 4),
        ("A🚀B", 4),
        ("🚀" * 2048, 4096),
    ],
)
def test_utf16_message_units(
    message,
    expected,
):

    assert r.message_units(message) == expected


def test_single_message():

    messages = r.split_sections(
        [
            "First section",
            "Second section",
        ]
    )

    assert len(messages) == 1
    assert "Part 1/1" in messages[0]
    assert "First section" in messages[0]
    assert "Second section" in messages[0]


def test_multipart_message():

    sections = [f"Section {index}\n" + "A" * 1000 for index in range(12)]

    messages = r.split_sections(sections)

    assert len(messages) > 1

    for index, message in enumerate(
        messages,
        start=1,
    ):

        assert f"Part {index}/{len(messages)}" in message

        assert r.message_units(message) <= r.MAX_MESSAGE_UNITS

    combined = "\n".join(messages)

    for index in range(12):

        assert f"Section {index}\n" in combined

    assert combined.count("A" * 1000) == 12


def test_unicode_multipart_message():

    sections = [f"Unicode section {index}\n" + "🚀" * 1500 for index in range(5)]

    messages = r.split_sections(sections)

    assert len(messages) > 1

    assert all(r.message_units(message) <= r.MAX_MESSAGE_UNITS for message in messages)

    assert sum(message.count("🚀") for message in messages) == 7500


def test_oversized_line():

    with pytest.raises(r.DailyReportError):

        r.split_sections(["A" * 4097])


def test_oversized_unicode_line():

    with pytest.raises(r.DailyReportError):

        r.split_sections(["🚀" * 2049])


@pytest.mark.parametrize(
    "sections",
    [
        None,
        "",
        [],
        (),
        [""],
        ["   "],
        [123],
        [None],
        ["valid"] * 101,
    ],
)
def test_invalid_report_sections(sections):

    with pytest.raises(r.DailyReportError):

        r.split_sections(sections)


def test_excessive_message_count():

    sections = ["A" * 4000 for _ in range(21)]

    with pytest.raises(r.DailyReportError):

        r.split_sections(sections)


def test_complete_report_multipart(
    evidence,
    resource,
):

    for key, _ in r.SUPABASE_METRICS:

        evidence["supabase_resources"][key] = resource.copy()

    for key, _ in r.OTHER_METRICS:

        evidence["other_resources"][key] = resource.copy()

    for key, _ in r.LOCAL_BUDGETS:

        evidence["daily_budgets"][key] = resource.copy()

        evidence["monthly_budgets"][key] = resource.copy()

    messages = r.build_daily_report(evidence)

    assert len(messages) > 1

    assert all(r.message_units(message) <= r.MAX_MESSAGE_UNITS for message in messages)

    combined = "\n".join(messages)

    assert "SAFETY STATUS" in combined

    for _, label in r.SUPABASE_METRICS:

        assert label in combined


# ==================================================
# CREDENTIAL EXCLUSION
# ==================================================


def test_credentials_not_included(
    evidence,
    monkeypatch,
):

    secrets = {
        "OPENAQ_API_KEY": "synthetic-openaq-secret",
        "SUPABASE_SERVICE_ROLE_KEY": "synthetic-supabase-secret",
        "DATABRICKS_TOKEN": "synthetic-databricks-secret",
        "TELEGRAM_BOT_TOKEN": "synthetic-telegram-secret",
        "TELEGRAM_CHAT_ID": "synthetic-chat-secret",
        "GITHUB_TOKEN": "synthetic-github-secret",
    }

    for key, value in secrets.items():

        monkeypatch.setenv(key, value)

    evidence["credentials"] = secrets

    combined = "\n".join(r.build_daily_report(evidence))

    for secret in secrets.values():

        assert secret not in combined


def test_unrecognized_fields_not_included(
    evidence,
):

    evidence["pipeline"]["raw_error"] = "synthetic-sensitive-error"

    evidence["cities"]["Delhi"]["secret"] = "synthetic-sensitive-value"

    combined = "\n".join(r.build_daily_report(evidence))

    assert "synthetic-sensitive-error" not in combined
    assert "synthetic-sensitive-value" not in combined



# ==================================================
# FORMATTER PRESENTATION REGRESSION TESTS
# ==================================================


def test_report_newline_rendering_regression():

    from notifications.daily_report import split_sections

    messages = split_sections(
        (
            "SECTION ONE\nFirst line",
            "SECTION TWO\nSecond line",
        )
    )

    assert len(messages) == 1

    message = messages[0]

    assert r"\n" not in message
    assert "MONITOR\nDaily report" in message
    assert "SECTION ONE\nFirst line" in message
    assert "First line\n\nSECTION TWO" in message


def test_report_large_integer_formatting_regression():

    from notifications.daily_report import format_usage_number

    assert format_usage_number(3100000) == "3,100,000"
    assert format_usage_number(3100310) == "3,100,310"
    assert format_usage_number(1550) == "1,550"
    assert format_usage_number(0) == "0"


def test_report_decimal_formatting_regression():

    from notifications.daily_report import format_usage_number

    assert format_usage_number(0.027) == "0.027"
    assert format_usage_number(0.001) == "0.001"
    assert format_usage_number(1.25) == "1.25"
    assert format_usage_number(10.0) == "10"


def test_report_complete_section_preservation_regression():

    from notifications.daily_report import (
        split_sections,
        message_units,
        MAX_MESSAGE_UNITS,
    )

    first = "SECTION ONE\n" + "A" * 3500

    second = "SECTION TWO\n" + "B" * 1000

    messages = split_sections((first, second))

    assert len(messages) == 2

    assert first in messages[0]
    assert second in messages[1]

    assert "SECTION TWO" not in messages[0]

    assert all(
        message_units(message) <= MAX_MESSAGE_UNITS
        for message in messages
    )


def test_report_oversized_section_fallback_regression():

    from notifications.daily_report import (
        split_sections,
        message_units,
        MAX_MESSAGE_UNITS,
    )

    lines = [
        f"Line {index}: " + "X" * 100
        for index in range(100)
    ]

    messages = split_sections(
        ("\n".join(lines),)
    )

    assert len(messages) > 1

    combined = "\n".join(messages)

    for line in lines:
        assert combined.count(line) == 1

    assert all(
        message_units(message) <= MAX_MESSAGE_UNITS
        for message in messages
    )

    assert r"\n" not in combined
