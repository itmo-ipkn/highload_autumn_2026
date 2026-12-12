import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from pathlib import Path
from threading import Barrier

from consumer import open_sink, record
from verify import out_of_order, summarize


def row(user, seq, event_id):
    return user, seq, event_id, "events", 0, seq - 1


class VerificationTests(unittest.TestCase):
    def test_dlt_fills_gap_with_tail_and_entire_user_still_missing(self):
        sink = [row("a", 1, "a1"), row("a", 3, "a3"), row("a", 5, "a5")]
        dlt = [row("a", 2, "a2")]
        result, errors = summarize(sink, dlt, {"a": 6, "b": 2})
        self.assertEqual(result["a"], (3, 1, [4, 6], [], 0, [0]))
        self.assertEqual(result["b"][2], [1, 2])
        self.assertEqual(errors, [])

    def test_order_and_conflicts(self):
        sink = [row("a", seq, str(seq)) for seq in (3, 1, 2)]
        result, errors = summarize(sink, [row("a", 1, "different")], {"a": 3})
        self.assertEqual(result["a"][4], 2)
        self.assertEqual(len(errors), 1)
        self.assertEqual(out_of_order([3, 4, 1]), 1)
        self.assertEqual(out_of_order([1, 2, 3]), 0)

    def test_concurrent_sink_initialization(self):
        with tempfile.TemporaryDirectory(dir=".") as directory:
            path = Path(directory) / "sink.sqlite"
            ready = Barrier(8, timeout=5)

            def initialize(_):
                ready.wait()
                with closing(open_sink(path)) as db:
                    return db.execute("PRAGMA journal_mode").fetchone()[0]

            with ThreadPoolExecutor(max_workers=8) as executor:
                self.assertEqual(list(executor.map(initialize, range(8))), ["wal"] * 8)

    def test_insert_and_duplicate_across_connections(self):
        with tempfile.TemporaryDirectory(dir=".") as directory:
            path = Path(directory) / "sink.sqlite"
            first, second = open_sink(path), open_sink(path)
            event = {"user_id": "a", "seq": 1, "event_id": "a1"}
            try:
                self.assertTrue(record(first, event, 1, "events", 0, 7))
                self.assertFalse(record(second, event, 2, "events", 0, 7))
                self.assertEqual(first.execute("SELECT pod, offset FROM events").fetchall(), [(1, 7)])
                self.assertEqual(first.execute("SELECT value FROM counters").fetchone(), (1,))
            finally:
                first.close()
                second.close()


if __name__ == "__main__":
    unittest.main()
