"""Tests for the recycle bin: trash, restore, purge and recompression pausing."""

from __future__ import annotations

import os
import shutil
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

from logarchive import storage
from logarchive.archive import (
    ArchiveService,
    ConflictError,
    NotFoundError,
    SegmentInTrashError,
)
from logarchive.config import Config

from tests.test_archive import DICT_V1, DICT_V2, SAMPLE


class RecycleBinTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = Path(tempfile.mkdtemp(prefix="logarchive-trash-"))
        self.service = ArchiveService(
            Config(
                data_dir=self.tmp,
                worker_enabled=False,
                verify_writes=True,
                recompress_delay_ms=0,
            )
        )
        self.v1 = self.service.create_dictionary("v1", DICT_V1)
        self.v2 = self.service.create_dictionary("v2", DICT_V2)
        self.service.activate_dictionary(self.v1["id"])

    def tearDown(self) -> None:
        self.service.stop_worker()
        shutil.rmtree(self.tmp, ignore_errors=True)

    def write_segment(self, name: str, payload: bytes = SAMPLE) -> Path:
        path = self.tmp / name
        path.write_bytes(payload)
        return path

    def upload(self, name: str, payload: bytes = SAMPLE) -> dict:
        return self.service.ingest_file(self.write_segment(name, payload), name)

    def download(self, number: int) -> bytes:
        _row, path = self.service.spool_segment(number)
        try:
            return path.read_bytes()
        finally:
            os.unlink(path)

    def blob_files(self) -> set[str]:
        return {entry.name for entry in self.service.blob_dir.iterdir() if entry.is_file()}


class RecycleBinServiceTests(RecycleBinTestCase):
    def test_trash_hides_segment_and_refuses_downloads(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]

        result = self.service.trash_segment(number)
        self.assertTrue(result["in_trash"])
        self.assertIsNotNone(result["trashed_at"])

        # It disappears from the regular listing but remains in the trash.
        self.assertEqual(self.service.list_segments()["total"], 0)
        trash = self.service.list_trash()
        self.assertEqual(trash["total"], 1)
        self.assertEqual(trash["items"][0]["number"], number)

        # Downloads (the start of a new one) are refused.
        with self.assertRaises(SegmentInTrashError) as ctx:
            self.service.spool_segment(number)
        self.assertEqual(ctx.exception.code, "segment_in_trash")

        # The blob itself is retained.
        self.assertEqual(self.blob_files(), {self._row_blob(number)})

    def _row_blob(self, number: int) -> str:
        return self.service.db.query_one(
            "SELECT blob_name FROM segments WHERE number = ?", (number,)
        )["blob_name"]

    def test_trash_is_idempotent_and_unknown_segment_raises(self) -> None:
        segment = self.upload("a.log")
        self.service.trash_segment(segment["number"])
        again = self.service.trash_segment(segment["number"])
        self.assertTrue(again["in_trash"])
        with self.assertRaises(NotFoundError):
            self.service.trash_segment(999)
        with self.assertRaises(NotFoundError):
            self.service.restore_segment(999)
        with self.assertRaises(NotFoundError):
            self.service.purge_segment(999)

    def test_restore_returns_original_number_and_bytes(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        self.service.trash_segment(number)
        self.service.restore_segment(number)

        self.assertEqual(self.service.list_segments()["total"], 1)
        row = self.service.get_segment(number)
        self.assertFalse(row["in_trash"])
        self.assertEqual(row["recompress_state"], "current")
        self.assertEqual(self.download(number), SAMPLE)
        self.assertEqual(self.service.list_trash()["total"], 0)

    def test_restore_non_trashed_segment_is_conflict(self) -> None:
        segment = self.upload("a.log")
        with self.assertRaises(ConflictError) as ctx:
            self.service.restore_segment(segment["number"])
        self.assertEqual(ctx.exception.code, "segment_not_trashed")

    def test_restore_requeues_when_dictionary_changed_while_trashed(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        self.service.trash_segment(number)

        # A new dictionary becomes active while the segment rests in the bin.
        self.service.activate_dictionary(self.v2["id"])
        trash = self.service.list_trash()
        self.assertEqual(trash["items"][0]["recompress_state"], "current")

        restored = self.service.restore_segment(number)
        self.assertEqual(restored["dictionary_id"], self.v1["id"])
        self.assertEqual(restored["recompress_state"], "pending")

        # The worker converts it to the new dictionary and bytes are preserved.
        self.assertEqual(self.service.run_recompression_once(limit=5), 1)
        row = self.service.get_segment(number)
        self.assertEqual(row["dictionary_id"], self.v2["id"])
        self.assertEqual(row["recompress_state"], "current")
        self.assertEqual(self.download(number), SAMPLE)

    def test_trashed_segments_are_not_recompressed(self) -> None:
        first = self.upload("a.log")
        second = self.upload("b.log")
        self.service.trash_segment(first["number"])
        self.service.activate_dictionary(self.v2["id"])

        status = self.service.status()
        # Only the live segment is in the backlog; the trashed one is paused.
        self.assertEqual(status["backlog"], 1)
        self.assertEqual(status["states"]["pending"], 1)
        self.assertEqual(status["trash"]["segments"], 1)

        self.assertEqual(self.service.run_recompression_once(limit=10), 1)
        trashed = self.service.list_trash()["items"][0]
        self.assertEqual(trashed["number"], first["number"])
        self.assertEqual(trashed["dictionary_id"], self.v1["id"])

    def test_dictionary_still_cannot_be_deleted_while_trashed_segment_depends(self) -> None:
        segment = self.upload("a.log")
        self.service.activate_dictionary(self.v2["id"])
        self.service.trash_segment(segment["number"])

        with self.assertRaises(ConflictError) as ctx:
            self.service.delete_dictionary(self.v1["id"])
        self.assertEqual(ctx.exception.code, "dictionary_in_use")
        self.assertEqual(ctx.exception.details["segment_count"], 1)

    def test_purge_deletes_blob_and_survives_restart(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        blob_before = self.blob_files()
        self.assertEqual(len(blob_before), 1)

        with self.assertRaises(ConflictError):
            self.service.purge_segment(number)

        self.service.trash_segment(number)
        self.service.purge_segment(number)

        self.assertEqual(self.blob_files(), set())
        self.assertEqual(self.service.list_trash()["total"], 0)
        with self.assertRaises(NotFoundError):
            self.service.get_segment(number)

        # A fresh process re-opening the data directory still cannot read it.
        restarted = ArchiveService(
            Config(data_dir=self.tmp, worker_enabled=False, recompress_delay_ms=0)
        )
        try:
            with self.assertRaises(NotFoundError):
                restarted.get_segment(number)
            self.assertEqual(restarted.list_segments()["total"], 0)
            self.assertEqual(restarted.list_trash()["total"], 0)
        finally:
            restarted.stop_worker()

    def test_claimed_recompression_cannot_modify_trashed_or_restored_segment(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        self.service.activate_dictionary(self.v2["id"])

        started = threading.Event()
        release = threading.Event()
        original_compress = storage.compress_file

        def slow_compress(*args, **kwargs):
            started.set()
            release.wait(10)
            return original_compress(*args, **kwargs)

        worker_error: list[Exception] = []

        def worker() -> None:
            try:
                self.service.run_recompression_once(limit=1)
            except Exception as exc:  # pragma: no cover - failure path
                worker_error.append(exc)

        with mock.patch("logarchive.archive.storage.compress_file", slow_compress):
            thread = threading.Thread(target=worker)
            thread.start()
            self.assertTrue(started.wait(5), "recompression never started")
            try:
                # The job is in flight. Trash, then restore the same segment.
                self.service.trash_segment(number)
                self.service.restore_segment(number)
            finally:
                release.set()
                thread.join(15)
        self.assertFalse(thread.is_alive())
        self.assertEqual(worker_error, [])

        row = self.service.get_segment(number)
        # The pre-claim job must not have swapped the blob/dictionary.
        self.assertEqual(row["dictionary_id"], self.v1["id"])
        self.assertEqual(row["recompress_state"], "pending")
        self.assertEqual(self.download(number), SAMPLE)

        # The next run (a freshly claimed job) performs the conversion.
        self.assertEqual(self.service.run_recompression_once(limit=5), 1)
        row = self.service.get_segment(number)
        self.assertEqual(row["dictionary_id"], self.v2["id"])
        self.assertEqual(self.download(number), SAMPLE)

    def test_trashing_running_job_leaves_no_orphan_after_completion(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        self.service.activate_dictionary(self.v2["id"])

        started = threading.Event()
        release = threading.Event()
        original_compress = storage.compress_file

        def slow_compress(*args, **kwargs):
            started.set()
            release.wait(10)
            return original_compress(*args, **kwargs)

        with mock.patch("logarchive.archive.storage.compress_file", slow_compress):
            thread = threading.Thread(
                target=lambda: self.service.run_recompression_once(limit=1)
            )
            thread.start()
            self.assertTrue(started.wait(5))
            try:
                self.service.trash_segment(number)
            finally:
                release.set()
                thread.join(15)

        # The abandoned candidate blob must be removed; only the original stays.
        self.assertEqual(self.blob_files(), {self._row_blob(number)})
        trashed = self.service.list_trash()["items"][0]
        self.assertEqual(trashed["dictionary_id"], self.v1["id"])

    def test_restart_recovers_orphan_blob_from_interrupted_purge_conversion(self) -> None:
        first = self.upload("a.log")
        self.service.activate_dictionary(self.v2["id"])
        # Claim the job, then emulate a crash mid-conversion: a candidate blob
        # landed in blobs/ but the metadata never switched.
        batch = self.service._claim_batch()
        self.assertEqual(len(batch), 1)
        candidate = self.service.blob_dir / "orphan-candidate.deflate"
        candidate.write_bytes(b"partial deflate stream")

        restarted = ArchiveService(
            Config(data_dir=self.tmp, worker_enabled=True, recompress_delay_ms=0)
        )
        try:
            self.assertFalse(candidate.exists(), "startup should reclaim orphan blobs")
            restarted.start_worker()
            self.assertTrue(restarted.wait_for_recompression(15))
            self.assertEqual(
                restarted.get_segment(first["number"])["dictionary_id"], self.v2["id"]
            )
            self.assertEqual(self.download(first["number"]), SAMPLE)
        finally:
            restarted.stop_worker()

    def test_restart_does_not_resume_recompression_of_trashed_segments(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        self.service.activate_dictionary(self.v2["id"])
        self.service.trash_segment(number)
        # Simulate an old pending row left behind before the trash operation.
        with self.service.db.write() as conn:
            conn.execute(
                "UPDATE segments SET recompress_state = 'pending' WHERE number = ?",
                (number,),
            )

        restarted = ArchiveService(
            Config(data_dir=self.tmp, worker_enabled=False, recompress_delay_ms=0)
        )
        try:
            self.assertEqual(restarted.status()["backlog"], 0)
            self.assertEqual(restarted.list_trash()["total"], 1)
            # Still on v1: the restart must not have converted the trashed row.
            self.assertEqual(
                restarted.list_trash()["items"][0]["dictionary_id"], self.v1["id"]
            )
        finally:
            restarted.stop_worker()

    def test_status_separates_live_and_trashed_totals(self) -> None:
        first = self.upload("a.log")
        self.upload("b.log")
        self.service.trash_segment(first["number"])
        status = self.service.status()
        self.assertEqual(status["segments"], 1)
        self.assertEqual(status["trash"]["segments"], 1)
        self.assertEqual(status["trash"]["original_bytes"], first["original_size"])

    def test_retry_refuses_trashed_segment(self) -> None:
        segment = self.upload("a.log")
        number = segment["number"]
        self.service.activate_dictionary(self.v2["id"])
        self.service.trash_segment(number)
        with self.assertRaises(ConflictError) as ctx:
            self.service.retry_recompression(number)
        self.assertEqual(ctx.exception.code, "segment_in_trash")
        # Bulk retry also skips the trash.
        self.assertEqual(self.service.retry_recompression()["requeued"], 0)


class RecycleBinMigrationTests(unittest.TestCase):
    def test_preexisting_database_gains_trashed_at_column(self) -> None:
        import sqlite3

        tmp = Path(tempfile.mkdtemp(prefix="logarchive-migrate-"))
        try:
            db_path = tmp / "archive.sqlite3"
            conn = sqlite3.connect(db_path)
            conn.executescript(
                """
                CREATE TABLE dictionaries (
                    id TEXT PRIMARY KEY, name TEXT NOT NULL, size INTEGER NOT NULL,
                    sha256 TEXT NOT NULL, active INTEGER NOT NULL DEFAULT 0,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE segments (
                    number INTEGER PRIMARY KEY AUTOINCREMENT, filename TEXT NOT NULL,
                    original_sha256 TEXT NOT NULL, original_size INTEGER NOT NULL,
                    blob_name TEXT NOT NULL UNIQUE, compressed_sha256 TEXT NOT NULL,
                    compressed_size INTEGER NOT NULL, dictionary_id TEXT,
                    created_at TEXT NOT NULL, recompress_state TEXT,
                    recompress_token TEXT, recompress_attempts INTEGER NOT NULL DEFAULT 0,
                    recompress_next_at REAL NOT NULL DEFAULT 0, recompress_error TEXT
                );
                """
            )
            conn.commit()
            conn.close()

            service = ArchiveService(
                Config(data_dir=tmp, worker_enabled=False, recompress_delay_ms=0)
            )
            try:
                columns = {
                    row[1]
                    for row in sqlite3.connect(db_path).execute(
                        "PRAGMA table_info(segments)"
                    ).fetchall()
                }
                self.assertIn("trashed_at", columns)
                self.assertEqual(service.list_trash()["total"], 0)
            finally:
                service.stop_worker()
        finally:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    unittest.main()
