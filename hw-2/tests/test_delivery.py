import json
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock, patch

from app import sink
from app.consumer import Offsets, handle, run
from app.verify import analyze


def event(seq=1, poison=False):
    return {"event_id": f"event-{seq}", "user_id": "alice", "seq": seq,
            "payload": {"poison": poison}}


class DeliveryTest(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.path = self.directory.name + "/sink.db"
        self.db = sink.connect(self.path)
        sink.initialize(self.db)
        self.addCleanup(lambda: self.db.close())

    def test_crash_after_sink_before_offset_commit_is_deduplicated(self):
        self.assertTrue(sink.save(self.db, event(), "old", "events", 0, 5))
        self.db.close()
        self.db = sink.connect(self.path)
        self.assertFalse(sink.save(self.db, event(), "new", "events", 0, 5))
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM processed").fetchone()[0], 1)
        self.assertEqual(self.db.execute("SELECT value FROM counters").fetchone()[0], 1)

    def test_competing_consumers_insert_once(self):
        barrier = threading.Barrier(2)
        results = []
        failures = []

        def write(pod):
            db = sink.connect(self.path)
            try:
                barrier.wait(timeout=5)
                results.append(sink.save(db, event(), pod, "events", 0, 0))
            except Exception as error:
                failures.append(error)
            finally:
                db.close()

        threads = [threading.Thread(target=write, args=(str(i),)) for i in range(2)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10)
        self.assertFalse(failures)
        self.assertEqual(sorted(results), [False, True])
        self.assertEqual(self.db.execute("SELECT value FROM counters").fetchone()[0], 1)

    def test_failed_duplicate_counter_rolls_back_transaction(self):
        sink.save(self.db, event(), "1", "events", 0, 0)
        self.db.execute("CREATE TRIGGER fail_counter BEFORE UPDATE ON counters "
                        "BEGIN SELECT RAISE(ABORT, 'disk error'); END")
        with self.assertRaises(sqlite3.IntegrityError):
            sink.save(self.db, event(), "2", "events", 0, 0)
        self.assertEqual(self.db.execute("SELECT value FROM counters").fetchone()[0], 0)
        self.db.execute("DROP TRIGGER fail_counter")
        self.assertFalse(sink.save(self.db, event(), "2", "events", 0, 0))

    def test_poison_requires_three_attempts_and_confirmed_dlt(self):
        message = Mock()
        message.value.return_value = json.dumps(event(poison=True)).encode()
        message.topic.return_value = "events"
        message.partition.return_value = 1
        message.offset.return_value = 12
        with patch("app.consumer.time.sleep") as sleep, patch("app.consumer.deliver") as send:
            handle(self.db, Mock(), message, "1", 0)
        self.assertEqual(sleep.call_count, 3)
        self.assertEqual(send.call_count, 1)
        self.assertEqual(send.call_args.kwargs["headers"]["source-offset"], b"12")
        self.assertEqual(self.db.execute("SELECT COUNT(*) FROM processed").fetchone()[0], 0)
        with patch("app.consumer.time.sleep"), patch("app.consumer.deliver", side_effect=RuntimeError("outage")):
            with self.assertRaises(RuntimeError):
                handle(self.db, Mock(), message, "1", 0)

    def test_dlt_delivery_failure_never_advances_source_offset(self):
        message = Mock()
        message.error.return_value = None
        message.value.return_value = json.dumps(event(poison=True)).encode()
        message.topic.return_value = "events"
        message.partition.return_value = 1
        message.offset.return_value = 12
        consumer = Mock()
        consumer.poll.return_value = message
        offsets = Offsets()
        with patch("app.consumer.time.sleep"), patch("app.consumer.deliver", side_effect=RuntimeError("outage")):
            with self.assertRaises(RuntimeError):
                run(consumer, offsets, self.db, Mock(), Mock(requested=False), "1", 0)
        self.assertEqual(offsets.pending, {})
        consumer.commit.assert_not_called()

    def test_failed_commit_retains_offsets_and_lost_assignment_clears(self):
        offsets = Offsets()
        message = Mock()
        message.topic.return_value = "events"
        message.partition.return_value = 0
        message.offset.return_value = 12
        offsets.processed(message)
        consumer = Mock()
        partition = Mock(topic="events", partition=0, error="not coordinator")
        consumer.commit.return_value = [partition]
        with self.assertRaises(RuntimeError):
            offsets.commit(consumer)
        self.assertEqual(offsets.pending, {("events", 0): 13})
        offsets.lost(consumer, [partition])
        self.assertEqual(offsets.pending, {})

    def test_revoke_only_commits_processed_partitions(self):
        offsets = Offsets()
        offsets.pending = {("events", 0): 13, ("events", 1): 22}
        consumer = Mock()
        consumer.commit.return_value = []
        offsets.revoke(consumer, [Mock(topic="events", partition=0)])
        committed = consumer.commit.call_args.kwargs["offsets"]
        self.assertEqual([(p.partition, p.offset) for p in committed], [(0, 13)])
        self.assertEqual(offsets.pending, {("events", 1): 22})


class VerifyTest(unittest.TestCase):
    def test_dlt_completes_sequence_but_does_not_hide_missing_tail(self):
        expected = [event(1), event(2, True), event(3)]
        actual = [{**event(1), "consumer_id": "1"}]
        result = analyze(expected, actual, [event(2, True)], 4)
        self.assertFalse(result["ok"])
        self.assertEqual(result["missing_events"], 1)
        self.assertEqual(result["seq_gaps"], {"alice": [3]})
        self.assertEqual(result["duplicates_discarded"], 4)

    def test_order_violations_and_dlt_redelivery(self):
        expected = [event(1), event(2, True), event(3)]
        actual = [{**event(i), "consumer_id": "1"} for i in (3, 1)]
        result = analyze(expected, actual, [event(2, True), event(2, True)], 0)
        self.assertTrue(result["ok"])
        self.assertEqual(result["order_violations"], 1)
        self.assertEqual(result["dlt_duplicates"], 1)

    def test_wrong_destination_and_identity_are_rejected(self):
        result = analyze([event()], [], [event()], 0)
        self.assertFalse(result["ok"])
        result = analyze([event()], [{**event(), "seq": 9, "consumer_id": "1"}], [], 0)
        self.assertFalse(result["ok"])

    def test_empty_run_is_not_success(self):
        self.assertFalse(analyze([], [], [], 0)["ok"])


if __name__ == "__main__":
    unittest.main()
