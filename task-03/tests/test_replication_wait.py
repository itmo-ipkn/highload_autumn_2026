import importlib.util
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[1]
SPEC = importlib.util.spec_from_file_location("experiments", ROOT / "scripts/experiments.py")
experiments = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(experiments)


class ReplicationWaitTest(unittest.TestCase):
    def test_waits_until_block_metadata_catches_up(self):
        stale = "Live_repl=3\nLive_repl=3\nUnder-replicated blocks: 0\n"
        ready = "Live_repl=2\nLive_repl=2\nUnder-replicated blocks: 2\n"

        with tempfile.TemporaryDirectory() as directory:
            with patch.object(experiments, "ARTIFACTS", Path(directory)), \
                    patch.object(experiments, "fsck", side_effect=[stale, ready]) as fsck, \
                    patch.object(experiments.time, "sleep") as sleep:
                result = experiments.wait_file_replicas(2, 2, "report.log")

            records = [json.loads(line) for line in
                       (Path(directory) / "hdfs-replication-observations.jsonl").read_text().splitlines()]

        self.assertEqual(result, ready)
        self.assertEqual(fsck.call_count, 2)
        sleep.assert_called_once_with(2)
        self.assertEqual([record["under_replicated_blocks"] for record in records], [0, 2])

    def test_times_out_if_replicas_never_change(self):
        stale = "Live_repl=3\nLive_repl=3\nUnder-replicated blocks: 0\n"

        with tempfile.TemporaryDirectory() as directory:
            with patch.object(experiments, "ARTIFACTS", Path(directory)), \
                    patch.object(experiments, "fsck", return_value=stale), \
                    patch.object(experiments.time, "sleep"), \
                    patch.object(experiments.time, "monotonic", side_effect=[0, 1, 151]):
                with self.assertRaisesRegex(RuntimeError, "Timed out"):
                    experiments.wait_file_replicas(2, 2, "report.log")


if __name__ == "__main__":
    unittest.main()
