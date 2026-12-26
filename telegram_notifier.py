"""Reusable Telegram notification client."""

import os

import requests


class TelegramNotificationError(RuntimeError):
    """Raised when a Telegram notification cannot be sent."""


class TelegramNotifier:
    """Send notifications through the Telegram Bot API."""

    def __init__(
        self,
        bot_token=None,
        chat_id=None,
        timeout=15,
        session=None,
    ):
        self._bot_token = (
            bot_token if bot_token is not None else os.getenv("TELEGRAM_BOT_TOKEN", "")
        ).strip()

        self._chat_id = str(
            chat_id if chat_id is not None else os.getenv("TELEGRAM_CHAT_ID", "")
        ).strip()

        if not self._bot_token:
            raise ValueError("TELEGRAM_BOT_TOKEN is required.")

        if not self._chat_id:
            raise ValueError("TELEGRAM_CHAT_ID is required.")

        if timeout <= 0:
            raise ValueError("Timeout must be positive.")

        self._timeout = timeout
        self._session = session if session is not None else requests.Session()

    def send_message(self, message, buttons=None):
        """Send a message with optional inline buttons."""

        if not isinstance(message, str) or not message.strip():
            raise ValueError("Message must be a non-empty string.")

        if len(message.encode("utf-16-le")) // 2 > 4096:
            raise ValueError("Message exceeds Telegram's length limit.")

        payload = {
            "chat_id": self._chat_id,
            "text": message,
        }

        if buttons is not None:
            payload["reply_markup"] = {
                "inline_keyboard": buttons,
            }

        url = "https://api.telegram.org/" f"bot{self._bot_token}/sendMessage"

        # ==================================================
        # HTTP REQUEST AND STATUS VALIDATION
        # ==================================================

        try:
            response = self._session.post(
                url,
                json=payload,
                timeout=self._timeout,
            )

            response.raise_for_status()

        except requests.Timeout:
            raise TelegramNotificationError("Telegram request timed out.") from None

        except requests.RequestException:
            raise TelegramNotificationError("Telegram API request failed.") from None

        # ==================================================
        # JSON RESPONSE VALIDATION
        # ==================================================

        try:
            data = response.json()

        except ValueError:
            raise TelegramNotificationError(
                "Telegram returned an invalid JSON response."
            ) from None

        # ==================================================
        # TELEGRAM API RESPONSE VALIDATION
        # ==================================================

        if not isinstance(data, dict) or data.get("ok") is not True:
            raise TelegramNotificationError("Telegram rejected the notification.")

        result = data.get("result")

        if not isinstance(result, dict):
            raise TelegramNotificationError("Telegram returned an invalid result.")

        message_id = result.get("message_id")

        if type(message_id) is not int:
            raise TelegramNotificationError(
                "Telegram response is missing a valid message ID."
            )

        return message_id
