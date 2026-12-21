import fcntl
import json
import os
import socket

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

# ============================================================
# CONFIGURATION
# ============================================================

LOCK_DIR = Path("data/metadata/pipeline_locks")

DEFAULT_LOCK_PATH = LOCK_DIR / "daily_pipeline.lock"


# ============================================================
# CUSTOM EXCEPTION
# ============================================================


class PipelineLockError(RuntimeError):
    """Raised when the pipeline lock cannot be acquired."""


# ============================================================
# LOCK UTILITIES
# ============================================================


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def build_lock_metadata(extraction_date=None):
    return {
        "pid": os.getpid(),
        "hostname": socket.gethostname(),
        "acquired_at": utc_now(),
        "extraction_date": extraction_date,
    }


# ============================================================
# PIPELINE EXECUTION LOCK
# ============================================================


@contextmanager
def acquire_pipeline_lock(
    lock_path=DEFAULT_LOCK_PATH,
    *,
    extraction_date=None,
):
    """
    Acquire a non-blocking exclusive pipeline lock.

    The lock is released automatically when the context
    exits, including when an exception occurs.

    The lock file is intentionally retained after release.
    Its existence does not indicate an active lock.
    """

    lock_path = Path(lock_path).resolve()

    lock_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    with lock_path.open(
        "a+",
        encoding="utf-8",
    ) as lock_file:

        # ----------------------------------------------------
        # Acquire exclusive non-blocking lock
        # ----------------------------------------------------

        try:
            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

        except BlockingIOError as error:
            raise PipelineLockError(
                "Another daily pipeline execution is active. "
                f"Lock unavailable: {lock_path}"
            ) from error

        try:
            # ------------------------------------------------
            # Record lock ownership metadata
            # ------------------------------------------------

            metadata = build_lock_metadata(extraction_date)

            lock_file.seek(0)
            lock_file.truncate(0)

            json.dump(
                metadata,
                lock_file,
                indent=4,
                ensure_ascii=False,
                allow_nan=False,
            )

            lock_file.flush()
            os.fsync(lock_file.fileno())

            # ------------------------------------------------
            # Allow protected pipeline execution
            # ------------------------------------------------

            yield metadata

        finally:
            # ------------------------------------------------
            # Release the operating system lock
            # ------------------------------------------------

            fcntl.flock(
                lock_file.fileno(),
                fcntl.LOCK_UN,
            )
