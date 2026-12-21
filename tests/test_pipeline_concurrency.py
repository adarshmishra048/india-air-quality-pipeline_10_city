import subprocess
import sys
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from pipeline_lock import (
    acquire_pipeline_lock,
)

HOLDER_CODE = """
import sys

from pipeline_lock import acquire_pipeline_lock

with acquire_pipeline_lock(
    lock_path=sys.argv[1],
    extraction_date="2026-12-20",
):
    print("LOCK_ACQUIRED", flush=True)
    sys.stdin.readline()

print("LOCK_RELEASED", flush=True)
"""


CONTENDER_CODE = """
import sys

from pipeline_lock import (
    acquire_pipeline_lock,
    PipelineLockError,
)

try:
    with acquire_pipeline_lock(
        lock_path=sys.argv[1],
        extraction_date=sys.argv[2],
    ):
        print("LOCK_ACQUIRED", flush=True)

except PipelineLockError:
    print("LOCK_BLOCKED", flush=True)
    sys.exit(10)
"""


class PipelineConcurrencyTests(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.lock_path = self.root / "daily_pipeline.lock"

        self.project_root = Path(__file__).resolve().parents[1]

    # ========================================================
    # PROCESS MANAGEMENT
    # ========================================================

    def cleanup_process(self, process):

        if process.poll() is None:
            process.kill()

        process.communicate(timeout=10)

    def start_holder(self):

        import selectors

        process = subprocess.Popen(
            [
                sys.executable,
                "-u",
                "-c",
                HOLDER_CODE,
                str(self.lock_path),
            ],
            cwd=self.project_root,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )

        self.addCleanup(
            self.cleanup_process,
            process,
        )

        with selectors.DefaultSelector() as selector:

            selector.register(
                process.stdout,
                selectors.EVENT_READ,
            )

            ready = selector.select(timeout=10)

            self.assertTrue(
                ready,
                "Timed out waiting for lock acquisition.",
            )

            message = process.stdout.readline().strip()

        self.assertEqual(
            message,
            "LOCK_ACQUIRED",
        )

        self.assertIsNone(process.poll())

        return process

    def run_contender(
        self,
        extraction_date="2026-12-20",
    ):

        return subprocess.run(
            [
                sys.executable,
                "-c",
                CONTENDER_CODE,
                str(self.lock_path),
                extraction_date,
            ],
            cwd=self.project_root,
            capture_output=True,
            text=True,
            timeout=10,
        )

    def release_holder(self, process):

        stdout, stderr = process.communicate(
            input="release\n",
            timeout=10,
        )

        self.assertEqual(
            process.returncode,
            0,
            stderr,
        )

        self.assertIn(
            "LOCK_RELEASED",
            stdout,
        )

    # ========================================================
    # INDEPENDENT PROCESS CONTENTION
    # ========================================================

    def test_independent_process_blocked(self):

        holder = self.start_holder()

        result = self.run_contender()

        self.assertEqual(
            result.returncode,
            10,
            result.stderr,
        )

        self.assertEqual(
            result.stdout.strip(),
            "LOCK_BLOCKED",
        )

        self.assertIsNone(holder.poll())

        self.release_holder(holder)

    # ========================================================
    # DIFFERENT DATES CANNOT BYPASS GLOBAL LOCK
    # ========================================================

    def test_different_date_process_blocked(self):

        holder = self.start_holder()

        result = self.run_contender(
            extraction_date="2026-12-19",
        )

        self.assertEqual(
            result.returncode,
            10,
            result.stderr,
        )

        self.assertEqual(
            result.stdout.strip(),
            "LOCK_BLOCKED",
        )

        self.release_holder(holder)

    # ========================================================
    # NORMAL PROCESS EXIT
    # ========================================================

    def test_lock_available_after_normal_exit(self):

        holder = self.start_holder()

        self.release_holder(holder)

        result = self.run_contender()

        self.assertEqual(
            result.returncode,
            0,
            result.stderr,
        )

        self.assertEqual(
            result.stdout.strip(),
            "LOCK_ACQUIRED",
        )

    # ========================================================
    # ABRUPT PROCESS TERMINATION
    # ========================================================

    def test_lock_available_after_process_killed(self):

        holder = self.start_holder()

        holder.kill()

        holder.communicate(timeout=10)

        self.assertNotEqual(
            holder.returncode,
            0,
        )

        self.assertTrue(self.lock_path.exists())

        result = self.run_contender()

        self.assertEqual(
            result.returncode,
            0,
            result.stderr,
        )

        self.assertEqual(
            result.stdout.strip(),
            "LOCK_ACQUIRED",
        )

    # ========================================================
    # PARENT PROCESS AND CHILD PROCESS CONTENTION
    # ========================================================

    def test_child_blocked_by_parent_lock(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date="2026-12-20",
        ):

            result = self.run_contender()

            self.assertEqual(
                result.returncode,
                10,
                result.stderr,
            )

            self.assertEqual(
                result.stdout.strip(),
                "LOCK_BLOCKED",
            )

        result = self.run_contender()

        self.assertEqual(
            result.returncode,
            0,
            result.stderr,
        )

        self.assertEqual(
            result.stdout.strip(),
            "LOCK_ACQUIRED",
        )


if __name__ == "__main__":

    unittest.main()
