import json
import os
import socket
import unittest

from pathlib import Path
from tempfile import TemporaryDirectory

from pipeline_lock import (
    acquire_pipeline_lock,
    PipelineLockError,
)


class PipelineLockTests(unittest.TestCase):

    def setUp(self):

        self.temp_dir = TemporaryDirectory()

        self.addCleanup(self.temp_dir.cleanup)

        self.root = Path(self.temp_dir.name)

        self.lock_path = self.root / "locks" / "daily_pipeline.lock"

        self.extraction_date = "2026-12-20"

    # ========================================================
    # LOCK CREATION
    # ========================================================

    def test_lock_file_created(self):

        self.assertFalse(self.lock_path.exists())

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ):

            self.assertTrue(self.lock_path.is_file())

    # ========================================================
    # LOCK METADATA
    # ========================================================

    def test_lock_metadata(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ) as metadata:

            self.assertEqual(
                metadata["pid"],
                os.getpid(),
            )

            self.assertEqual(
                metadata["hostname"],
                socket.gethostname(),
            )

            self.assertEqual(
                metadata["extraction_date"],
                self.extraction_date,
            )

            self.assertIsNotNone(metadata["acquired_at"])

            stored_metadata = json.loads(self.lock_path.read_text(encoding="utf-8"))

            self.assertEqual(
                stored_metadata,
                metadata,
            )

    # ========================================================
    # CONCURRENT EXECUTION PREVENTION
    # ========================================================

    def test_second_lock_acquisition_blocked(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ):

            with self.assertRaises(PipelineLockError):

                with acquire_pipeline_lock(
                    lock_path=self.lock_path,
                    extraction_date=self.extraction_date,
                ):

                    self.fail("Second lock acquisition succeeded.")

    # ========================================================
    # GLOBAL LOCK PROTECTION
    # ========================================================

    def test_different_dates_share_same_lock(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date="2026-12-19",
        ):

            with self.assertRaises(PipelineLockError):

                with acquire_pipeline_lock(
                    lock_path=self.lock_path,
                    extraction_date="2026-12-20",
                ):

                    self.fail("Different date bypassed the lock.")

    # ========================================================
    # NORMAL LOCK RELEASE
    # ========================================================

    def test_lock_released_after_normal_execution(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ):

            pass

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ) as metadata:

            self.assertEqual(
                metadata["pid"],
                os.getpid(),
            )

    # ========================================================
    # EXCEPTION SAFETY
    # ========================================================

    def test_lock_released_after_exception(self):

        with self.assertRaisesRegex(
            RuntimeError,
            "Simulated pipeline failure",
        ):

            with acquire_pipeline_lock(
                lock_path=self.lock_path,
                extraction_date=self.extraction_date,
            ):

                raise RuntimeError("Simulated pipeline failure")

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ) as metadata:

            self.assertEqual(
                metadata["pid"],
                os.getpid(),
            )

    # ========================================================
    # KEYBOARD INTERRUPTION SAFETY
    # ========================================================

    def test_lock_released_after_keyboard_interrupt(self):

        with self.assertRaises(KeyboardInterrupt):

            with acquire_pipeline_lock(
                lock_path=self.lock_path,
                extraction_date=self.extraction_date,
            ):

                raise KeyboardInterrupt()

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ) as metadata:

            self.assertEqual(
                metadata["pid"],
                os.getpid(),
            )

    # ========================================================
    # PERSISTENT LOCK FILE SAFETY
    # ========================================================

    def test_persistent_lock_file_does_not_block_execution(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ):

            pass

        self.assertTrue(self.lock_path.exists())

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ):

            self.assertTrue(self.lock_path.exists())

    # ========================================================
    # LOCK METADATA REFRESH
    # ========================================================

    def test_lock_metadata_updated_on_reacquisition(self):

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date="2026-12-19",
        ):

            pass

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date="2026-12-20",
        ) as metadata:

            self.assertEqual(
                metadata["extraction_date"],
                "2026-12-20",
            )

            stored_metadata = json.loads(self.lock_path.read_text(encoding="utf-8"))

            self.assertEqual(
                stored_metadata,
                metadata,
            )

    # ========================================================
    # INDEPENDENT LOCK PATHS
    # ========================================================

    def test_different_lock_paths_are_independent(self):

        second_lock_path = self.root / "locks" / "second_pipeline.lock"

        with acquire_pipeline_lock(
            lock_path=self.lock_path,
            extraction_date=self.extraction_date,
        ):

            with acquire_pipeline_lock(
                lock_path=second_lock_path,
                extraction_date=self.extraction_date,
            ):

                self.assertTrue(self.lock_path.exists())

                self.assertTrue(second_lock_path.exists())


if __name__ == "__main__":

    unittest.main()
