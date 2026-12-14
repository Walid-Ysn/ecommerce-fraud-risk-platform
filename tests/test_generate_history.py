import tempfile
import unittest
from pathlib import Path

from ingestion.generate_history import iter_history, write_history
from ingestion.load_history import load_history_csv


class GenerateHistoryTests(unittest.TestCase):
    def test_history_is_reproducible_unique_and_loader_compatible(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            first_path = Path(temp_dir) / "first.csv"
            replay_path = Path(temp_dir) / "replay.csv"
            first_stats = write_history(
                first_path,
                iter_history(rows=100, days=30, seed=9),
            )
            replay_stats = write_history(
                replay_path,
                iter_history(rows=100, days=30, seed=9),
            )

            first_bytes = first_path.read_bytes()
            replay_bytes = replay_path.read_bytes()
            events = load_history_csv(first_path)

        self.assertEqual(first_stats[0], 100)
        self.assertGreaterEqual(first_stats[1], 0)
        self.assertLessEqual(first_stats[1], 100)
        self.assertEqual(replay_stats, first_stats)
        self.assertEqual(first_bytes, replay_bytes)
        self.assertEqual(len(events), 100)
        self.assertEqual(
            len({event["transaction_id"] for event in events}),
            len(events),
        )
        self.assertTrue(
            all(event["source_system"] == "history_csv" for event in events)
        )
        timestamps = [event["event_timestamp"] for event in events]
        self.assertEqual(timestamps, sorted(timestamps))

    def test_history_requires_positive_row_and_day_counts(self):
        with self.assertRaisesRegex(ValueError, "positive integers"):
            list(iter_history(rows=0))
        with self.assertRaisesRegex(ValueError, "positive integers"):
            list(iter_history(rows=1, days=0))

    def test_writer_rejects_empty_events(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with self.assertRaisesRegex(ValueError, "at least one"):
                write_history(Path(temp_dir) / "empty.csv", [])


if __name__ == "__main__":
    unittest.main()
