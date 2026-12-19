import unittest

import pandas as pd

from ml import metrics
from ml.evaluate_model import temporal_split


class MetricsTest(unittest.TestCase):
    def test_precision_recall_and_pr_auc(self):
        result = metrics.all_metrics([0, 0, 1, 1], [0.1, 0.6, 0.7, 0.9], 0.5)
        self.assertAlmostEqual(result["precision"], 2 / 3)
        self.assertEqual(result["recall"], 1.0)
        self.assertEqual(result["pr_auc"], 1.0)

    def test_threshold_prefers_catching_fraud(self):
        self.assertEqual(metrics.best_threshold([0, 0, 1, 1], [0.1, 0.6, 0.55, 0.9]), 0.55)

    def test_split_is_chronological(self):
        frame = pd.DataFrame({"transaction_id": [str(i) for i in range(20)],
                              "event_timestamp": pd.date_range("2026-01-01", periods=20, tz="UTC")[::-1]})
        train, valid, test = temporal_split(frame)
        self.assertLess(train["event_timestamp"].max(), valid["event_timestamp"].min())
        self.assertLess(valid["event_timestamp"].max(), test["event_timestamp"].min())


if __name__ == "__main__":
    unittest.main()
