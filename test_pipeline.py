"""Exercise window boundaries, fencing, redelivery and recovery using actual SQLite files."""
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

import pipeline as q


class BatchTests(unittest.TestCase):
    def setUp(self):
        folder = TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.path = Path(folder.name) / "batch.sqlite3"
        q.initialize(self.path)
        self.db = self.enterContext(q.connection(self.path))

    def test_window_boundaries(self):
        rows = list(q.rolling([(str(i), i * 100) for i in range(1, 22)]))
        self.assertIsNone(rows[3][2])
        self.assertEqual(rows[4][2], 3.0)
        self.assertIsNone(rows[18][3])
        self.assertEqual(rows[19][3], 10.5)
        self.assertEqual(rows[20][2:], (19.0, 11.5))

    def test_every_symbol_matches_serial_reference(self):
        for symbol in q.SYMBOLS:
            quotes = q.prices(symbol)
            self.assertEqual(len(quotes), 252)
            self.assertEqual(list(q.rolling(quotes)), list(q.reference(quotes)))

    def test_cannot_enqueue_a_second_active_job(self):
        q.enqueue(self.db)
        with self.assertRaises(q.Busy):
            q.enqueue(self.db)

    def test_concurrent_claims_are_exclusive(self):
        job = q.enqueue(self.db)

        def acquire(worker):
            with q.connection(self.path) as db:
                return q.claim(db, job, worker, lease=60)

        with ThreadPoolExecutor(max_workers=8) as pool:
            claims = list(pool.map(acquire, range(32)))
        self.assertEqual(claims.count(None), 8)
        self.assertEqual(set(claims) - {None}, {(symbol, 1) for symbol in q.SYMBOLS})

    def test_expired_claim_cannot_replace_a_newer_writer(self):
        job = q.enqueue(self.db)
        symbol, old = q.claim(self.db, job, 1, lease=0)
        retry, current = q.claim(self.db, job, 2, lease=10)
        self.assertEqual(retry, symbol)
        self.assertFalse(q.persist(self.db, job, symbol, old, []))
        q.acknowledge(self.db, job, symbol, old, 1)
        self.assertTrue(q.owns(self.db, job, symbol, current))

    def test_bad_output_is_never_verified(self):
        job = q.enqueue(self.db)
        symbol, token = q.claim(self.db, job, 1, lease=10)
        q.persist(self.db, job, symbol, token, [("2025-01-01", 0, None, None)])
        q.acknowledge(self.db, job, symbol, token, 1)
        self.assertEqual(self.db.execute("SELECT status FROM jobs").fetchone(), ("failed",))

    def test_exhausted_retry_budget(self):
        job = q.enqueue(self.db)
        for _ in range(q.MAX_ATTEMPTS + 1):
            q.claim(self.db, job, 1, lease=0)
        self.assertEqual(self.db.execute("SELECT status FROM jobs").fetchone(), ("failed",))

    def test_crash_after_commit_replays_once_without_duplicates(self):
        job = q.enqueue(self.db, workers=2, fail_once=True)
        q.run(self.path, job, lease=1)
        self.assertEqual(self.db.execute("SELECT status FROM jobs").fetchone(), ("completed",))
        self.assertEqual(self.db.execute("SELECT sum(done),sum(attempt-1) FROM tasks").fetchone(),
                         (24, 1))
        self.assertEqual(self.db.execute("SELECT count(*) FROM results").fetchone(), (6048,))
        replay = self.db.execute("""SELECT day,cents,sma5,sma20 FROM results
                                    WHERE symbol='SYN01' ORDER BY day""").fetchall()
        self.assertEqual(replay, list(q.reference(q.prices("SYN01"))))

    def test_recover_abandoned_claim_from_existing_database(self):
        job = q.enqueue(self.db, workers=1)
        q.claim(self.db, job, 1, lease=0)
        q.initialize(self.path)
        with q.connection(self.path) as new_db:
            self.assertEqual(q.active(new_db)[0], job)
            q.run(self.path, job)
            self.assertEqual(new_db.execute("SELECT status FROM jobs").fetchone(), ("completed",))


if __name__ == "__main__":
    unittest.main()
