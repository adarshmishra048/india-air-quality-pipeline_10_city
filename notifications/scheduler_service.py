"""Local background service for the air quality scheduler."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import signal
import stat
import threading
import time

from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path

from notifications import scheduler_dispatcher as sd

PROJECT_ROOT = Path(__file__).resolve().parents[1]

LOCK_PATH = PROJECT_ROOT / "data/metadata/locks/scheduler_service.lock"

LIVE_SERVICE_READY = False

AUTHORIZATION_ENV = "PIPELINE_SCHEDULER_SERVICE_ENABLED"

CHECK_INTERVAL_SECONDS = 5
LOG_INTERVAL_SECONDS = 300


class SchedulerServiceError(RuntimeError):
    """Scheduler service execution error."""


def require(condition, message):

    if not condition:
        raise SchedulerServiceError(message)


def utc_now():

    return datetime.now(timezone.utc).isoformat()


def service_authorized(*, authorized=False):

    return (
        authorized is True
        and LIVE_SERVICE_READY is True
        and os.environ.get(AUTHORIZATION_ENV) == "true"
        and sd.dispatcher_authorized(authorized=True)
    )


@contextmanager
def exclusive_service_lock():

    directory = LOCK_PATH.parent

    directory.mkdir(
        parents=True,
        exist_ok=True,
        mode=0o700,
    )

    require(
        directory.resolve(strict=True) == directory,
        "Symbolic lock directory prohibited.",
    )

    descriptor = os.open(
        LOCK_PATH,
        os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_CLOEXEC,
        0o600,
    )

    locked = False

    try:

        metadata = os.fstat(descriptor)

        require(
            stat.S_ISREG(metadata.st_mode),
            "Invalid scheduler lock file.",
        )

        require(
            metadata.st_uid == os.getuid(),
            "Invalid scheduler lock owner.",
        )

        require(
            metadata.st_nlink == 1,
            "Invalid scheduler lock link count.",
        )

        require(
            stat.S_IMODE(metadata.st_mode) == 0o600,
            "Invalid scheduler lock permissions.",
        )

        try:

            fcntl.flock(
                descriptor,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )

            locked = True

        except BlockingIOError as exc:

            raise SchedulerServiceError(
                "Another scheduler service is running."
            ) from exc

        yield

    finally:

        try:

            if locked:

                fcntl.flock(
                    descriptor,
                    fcntl.LOCK_UN,
                )

        finally:

            os.close(descriptor)


def emit_status(event, **fields):

    payload = {
        "event": event,
        "timestamp_utc": utc_now(),
        **fields,
    }

    print(
        json.dumps(
            payload,
            sort_keys=True,
            default=str,
        ),
        flush=True,
    )


def run_service(
    *,
    execute=False,
    authorized=False,
    once=False,
):

    require(
        type(execute) is bool,
        "Invalid execution flag.",
    )

    require(
        type(authorized) is bool,
        "Invalid authorization flag.",
    )

    require(
        type(once) is bool,
        "Invalid single-cycle flag.",
    )

    if execute and not service_authorized(
        authorized=authorized,
    ):

        emit_status(
            "SERVICE_BLOCKED",
            reason="LIVE_AUTHORIZATION_REQUIRED",
        )

        return 1

    stop_event = threading.Event()

    def request_shutdown(signum, frame):

        stop_event.set()

    previous_handlers = {}

    cycle_count = 0
    exit_code = 0

    last_log_at = None
    last_cycle_status = None
    last_review_required = False
    last_observed_utc = None

    try:

        with exclusive_service_lock():

            for signum in (
                signal.SIGINT,
                signal.SIGTERM,
            ):

                previous_handlers[signum] = signal.signal(
                    signum,
                    request_shutdown,
                )

            emit_status(
                "SERVICE_STARTED",
                execution_mode=("LIVE" if execute else "DRY_RUN"),
                check_interval_seconds=CHECK_INTERVAL_SECONDS,
                log_interval_seconds=LOG_INTERVAL_SECONDS,
                automatic_retry_enabled=False,
                automatic_resume_enabled=False,
                automatic_catchup_enabled=False,
            )

            while not stop_event.is_set():

                if execute and not service_authorized(
                    authorized=authorized,
                ):

                    emit_status(
                        "SERVICE_BLOCKED",
                        reason="AUTHORIZATION_REVOKED",
                    )

                    exit_code = 1

                    break

                wall_now = datetime.now(timezone.utc)
                if last_observed_utc is not None and wall_now < last_observed_utc:
                    emit_status(
                        "SERVICE_HALTED",
                        reason="CLOCK_REGRESSION",
                        manual_review_required=True,
                        automatic_retry_enabled=False,
                    )
                    exit_code = 1
                    break

                started = time.monotonic()

                try:

                    result = sd.run_scheduler_cycle(
                        execute=execute,
                        authorized=(authorized if execute else False),
                        stop_requested=stop_event.is_set,
                    )

                    cycle_count += 1
                    last_observed_utc = datetime.now(timezone.utc)
                    if last_observed_utc < wall_now:
                        emit_status(
                            "SERVICE_HALTED",
                            reason="CLOCK_REGRESSION",
                            manual_review_required=True,
                            automatic_retry_enabled=False,
                        )
                        exit_code = 1
                        break

                    require(
                        type(result) is dict,
                        "Invalid scheduler cycle result.",
                    )

                    current_status = result.get("status")

                    reserved_operations = result.get("reserved_operations", 0)

                    invoked_operations = result.get("invoked_operations", 0)

                    review_required = bool(result.get("manual_review_required", False))

                    current_time = time.monotonic()

                    periodic_log_due = (
                        last_log_at is None
                        or current_time - last_log_at >= LOG_INTERVAL_SECONDS
                    )

                    status_changed = current_status != last_cycle_status

                    review_changed = review_required != last_review_required

                    operation_activity = bool(reserved_operations) or bool(
                        invoked_operations
                    )

                    should_log = (
                        periodic_log_due
                        or status_changed
                        or review_changed
                        or operation_activity
                        or once
                    )

                    if should_log:

                        emit_status(
                            "SCHEDULER_CYCLE",
                            cycle_number=cycle_count,
                            status=current_status,
                            due_task_count=result.get("schedule", {}).get(
                                "due_task_count"
                            ),
                            reserved_operations=reserved_operations,
                            invoked_operations=invoked_operations,
                            manual_review_required=review_required,
                        )

                        last_log_at = current_time

                    if current_status == "CLOCK_REGRESSION":

                        emit_status(
                            "SERVICE_HALTED",
                            reason="CLOCK_REGRESSION",
                        )

                        exit_code = 1

                        break

                    if review_required and should_log:

                        emit_status(
                            "MANUAL_REVIEW_REQUIRED",
                            automatic_retry_enabled=False,
                        )

                    if last_review_required and not review_required:

                        emit_status(
                            "CURRENT_CYCLE_REVIEW_NOT_REPORTED",
                            persistent_review_resolved=False,
                            automatic_resume_enabled=False,
                        )

                    last_cycle_status = current_status
                    last_review_required = review_required

                except Exception:

                    emit_status(
                        "SERVICE_HALTED",
                        reason="SCHEDULER_CYCLE_ERROR",
                        manual_review_required=True,
                        automatic_retry_enabled=False,
                    )

                    exit_code = 1

                    break

                if once:

                    break

                elapsed = time.monotonic() - started

                wait_seconds = max(
                    0.0,
                    CHECK_INTERVAL_SECONDS - elapsed,
                )

                stop_event.wait(wait_seconds)

            emit_status(
                "SERVICE_STOPPED",
                completed_cycles=cycle_count,
                shutdown_requested=stop_event.is_set(),
                exit_code=exit_code,
            )

    except Exception:

        emit_status(
            "SERVICE_HALTED",
            reason="SERVICE_INITIALIZATION_ERROR",
            automatic_retry_enabled=False,
        )

        return 1

    finally:

        for signum, previous in previous_handlers.items():

            signal.signal(
                signum,
                previous,
            )

    return exit_code


def main():

    parser = argparse.ArgumentParser(
        description="India Air Quality Scheduler Service",
    )

    parser.add_argument(
        "--once",
        action="store_true",
        help="Evaluate one scheduler cycle and exit.",
    )

    parser.add_argument(
        "--execute",
        action="store_true",
        help="Request explicitly authorized live execution.",
    )

    parser.add_argument(
        "--authorize-service",
        action="store_true",
        help="Provide explicit service authorization.",
    )

    args = parser.parse_args()

    if args.authorize_service and not args.execute:

        parser.error("--authorize-service requires --execute")

    return run_service(
        execute=args.execute,
        authorized=args.authorize_service,
        once=args.once,
    )


if __name__ == "__main__":

    raise SystemExit(main())
