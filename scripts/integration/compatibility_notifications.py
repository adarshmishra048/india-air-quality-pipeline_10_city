"""Telegram notifications for Supabase compatibility testing."""

import os

from telegram_notifier import TelegramNotifier

NOTIFICATION_ENV_VAR = "SUPABASE_COMPATIBILITY_TELEGRAM_ENABLED"

ALLOWED_STATUSES = {
    "started": "🔵 STARTED",
    "success": "🟢 SUCCESS",
    "failed": "🔴 FAILED",
    "blocked": "🔒 BLOCKED",
    "budget_exhausted": "🟠 SAFETY STOP",
}


def notifications_enabled() -> bool:
    """Require explicit notification authorization."""

    return os.environ.get(NOTIFICATION_ENV_VAR) == "true"


def build_notification(
    *,
    status: str,
    summary: dict,
) -> str:
    """Build a notification using approved fields only."""

    if not isinstance(status, str):
        raise ValueError("Invalid notification status.")

    if status not in ALLOWED_STATUSES:
        raise ValueError("Invalid notification status.")

    if not isinstance(summary, dict):
        raise ValueError("Invalid compatibility summary.")

    fields = {
        "unique_objects": "Unique test objects",
        "upload_attempts": "Upload attempts",
        "read_attempts": "Read attempts",
        "total_requests": "Total operation attempts",
        "upload_bytes_reserved": "Reserved upload bytes",
        "download_bytes_reserved": "Reserved download bytes",
    }

    lines = [
        "🧪 INDIA AIR QUALITY PIPELINE",
        "",
        "Supabase Compatibility Testing",
        "",
        f"Status: {ALLOWED_STATUSES[status]}",
        "",
        "📊 Operation Summary",
    ]

    for field, label in fields.items():
        value = summary.get(field, 0)

        if type(value) is not int or value < 0:
            raise ValueError("Invalid notification counter.")

        lines.append(f"{label}: {value:,}")

    lines.extend(
        [
            "",
            "🛡️ Safety Configuration",
            "Production enabled: No",
            "Deletion allowed: No",
            "Automatic retries configured: No",
            "",
            "Counters represent reserved operation attempts,",
            "not confirmed provider billing or usage.",
        ]
    )

    return "\n".join(lines)


def send_compatibility_notification(
    *,
    status: str,
    summary: dict,
    cloud_authorized: bool = False,
) -> bool:
    """Send an explicitly authorized notification."""

    if cloud_authorized is not True:
        return False

    if not notifications_enabled():
        return False

    try:
        message = build_notification(
            status=status,
            summary=summary,
        )

        notifier = TelegramNotifier()

        notifier.send_message(message)

        return True

    except Exception:
        # Notification failures must not interrupt
        # compatibility testing or expose credentials.

        return False
