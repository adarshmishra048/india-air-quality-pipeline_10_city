"""Dynamic HTTP request policy for notebook downloads."""

from datetime import datetime, timezone
from threading import RLock
from urllib.parse import quote

from databricks_integration import notebook_parameters as n

LIVE_DOWNLOAD_READY = False

MAX_HTTP_SENDS = 10


class NotebookRequestError(RuntimeError):
    """Unauthorized or unsafe HTTP request."""


def require(condition, message):

    if not condition:
        raise NotebookRequestError(message)


def utc_now():

    return datetime.now(timezone.utc)


class DownloadRequestGuard:
    """Restrict HTTP sends to a validated daily inventory."""

    def __init__(
        self,
        parameters,
        *,
        reservation_date,
    ):

        validated = n.validate_daily_notebook_request(parameters)

        require(
            type(reservation_date) is str
            and reservation_date == utc_now().date().isoformat(),
            "Invalid UTC reservation date.",
        )

        self._reservation_date = reservation_date

        self._plan_sha256 = validated["plan_sha256"]

        self._allowed_keys = frozenset(
            obj["key"] for obj in validated["plan"]["objects"]
        )

        require(
            len(self._allowed_keys) == MAX_HTTP_SENDS,
            "Invalid approved object inventory.",
        )

        self._endpoint = n.EXPECTED_ENDPOINT

        self._bucket = n.EXPECTED_BUCKET

        self._attempted_keys = set()

        self._sent_keys = set()

        self._confirmed_keys = set()

        self._expected_key = None

        self._failed = False

        self._lock = RLock()

    @property
    def allowed_keys(self):

        return self._allowed_keys

    @property
    def attempted_keys(self):

        with self._lock:

            return frozenset(self._attempted_keys)

    @property
    def sent_keys(self):

        with self._lock:

            return frozenset(self._sent_keys)

    @property
    def confirmed_keys(self):

        with self._lock:

            return frozenset(self._confirmed_keys)

    def _require_active(self):

        require(
            not self._failed,
            "Request guard is permanently blocked.",
        )

        require(
            utc_now().date().isoformat() == self._reservation_date,
            "UTC reservation date changed.",
        )

    def expected_url(self, key):

        require(
            type(key) is str and key in self._allowed_keys,
            "Object key not authorized.",
        )

        return f"{self._endpoint}/{self._bucket}/" f"{quote(key, safe='/')}"

    def arm(self, key):

        with self._lock:

            try:

                self._require_active()

                require(
                    self._expected_key is None,
                    "Request guard already armed.",
                )

                require(
                    type(key) is str and key in self._allowed_keys,
                    "Object key not authorized.",
                )

                require(
                    key not in self._attempted_keys,
                    "Repeated object attempt blocked.",
                )

                require(
                    len(self._attempted_keys) < MAX_HTTP_SENDS,
                    "Attempt allowance exhausted.",
                )

                # Charge the attempt before calling the SDK.
                self._attempted_keys.add(key)

                self._expected_key = key

            except BaseException:

                self._failed = True

                raise

    def check(self, request, **kwargs):
        """Compatible with the SDK before-send event."""

        with self._lock:

            try:

                self._require_active()

                key = self._expected_key

                require(
                    key is not None,
                    "Request guard is not armed.",
                )

                require(
                    getattr(request, "method", None) == "GET",
                    "Only GET requests are permitted.",
                )

                require(
                    getattr(request, "url", None) == self.expected_url(key),
                    "Unauthorized request destination.",
                )

                require(
                    key not in self._sent_keys,
                    "Duplicate HTTP send blocked.",
                )

                require(
                    len(self._sent_keys) < MAX_HTTP_SENDS,
                    "HTTP request allowance exhausted.",
                )

                # Charge the send before network transport.
                self._sent_keys.add(key)

            except BaseException:

                self._failed = True

                raise

    def require_single_send(self):

        with self._lock:

            try:

                self._require_active()

                require(
                    self._expected_key is not None
                    and self._expected_key in self._sent_keys,
                    "Expected HTTP send not observed.",
                )

            except BaseException:

                self._failed = True

                raise

    def confirm_verified_object(self, key):
        """
        Record confirmation after payload verification
        and successful raw persistence.

        The caller must independently verify both.
        """

        with self._lock:

            try:

                self.require_single_send()

                require(
                    key == self._expected_key,
                    "Unexpected confirmation key.",
                )

                require(
                    key not in self._confirmed_keys,
                    "Duplicate confirmation blocked.",
                )

                self._confirmed_keys.add(key)

                self._expected_key = None

            except BaseException:

                self._failed = True

                raise

    def abort(self):
        """Permanently block further requests."""

        with self._lock:

            self._failed = True

            self._expected_key = None

    def require_complete(self):

        with self._lock:

            self._require_active()

            require(
                self._expected_key is None,
                "Unfinished download attempt.",
            )

            require(
                self._attempted_keys == self._allowed_keys,
                "Incomplete attempt inventory.",
            )

            require(
                self._sent_keys == self._allowed_keys,
                "Incomplete HTTP send inventory.",
            )

            require(
                self._confirmed_keys == self._allowed_keys,
                "Incomplete verified inventory.",
            )

    def snapshot(self):

        with self._lock:

            return {
                "plan_sha256": self._plan_sha256,
                "reservation_date_utc": (self._reservation_date),
                "allowed_objects": len(self._allowed_keys),
                "attempted_objects": len(self._attempted_keys),
                "observed_http_sends": len(self._sent_keys),
                "confirmed_objects": len(self._confirmed_keys),
                "remaining_attempts": (
                    0 if self._failed else MAX_HTTP_SENDS - len(self._attempted_keys)
                ),
                "armed": (self._expected_key is not None),
                "blocked": self._failed,
                "execution_authorized": False,
                "automatic_retry_enabled": False,
                "automatic_resume_enabled": False,
                "production_enabled": False,
            }
