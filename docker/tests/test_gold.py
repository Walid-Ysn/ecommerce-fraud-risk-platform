import unittest

import pandas as pd

from pipeline.gold_features import (CATEGORICAL_FEATURES, NUMERIC_FEATURES, build_features,
                                    customer_table, kpi_table)


def frame(amounts):
    return pd.DataFrame([{
        "transaction_id": f"T{i}", "customer_id_hash": "c", "amount_eur": float(a), "country": "FR",
        "currency": "EUR", "channel": "batch", "payment_method": "card", "merchant_category": "home",
        "event_timestamp": pd.Timestamp("2026-03-01T10:00:00Z") + pd.Timedelta(minutes=10 * i),
        "is_fraud_simulated": 0} for i, a in enumerate(amounts)])


class GoldTest(unittest.TestCase):
    def test_a_future_transaction_never_changes_past_features(self):
        short = build_features(frame([10, 20, 30]))
        long = build_features(frame([10, 20, 30, 9999]))
        columns = NUMERIC_FEATURES + CATEGORICAL_FEATURES
        pd.testing.assert_frame_equal(short[columns], long[columns].iloc[:3])

    def test_feature_values(self):
        features = build_features(frame([10, 20, 60]))
        self.assertEqual(features["tx_count_1h"].tolist(), [0, 1, 2])
        self.assertEqual(features["avg_amount_prior"].iloc[2], 15)
        self.assertEqual(features["amount_ratio"].iloc[2], 4)
        self.assertEqual(features["seconds_since_prev"].tolist()[1:], [600, 600])

    def test_label_is_not_a_feature(self):
        self.assertNotIn("is_fraud_simulated", NUMERIC_FEATURES + CATEGORICAL_FEATURES)

    def test_business_tables_add_up(self):
        features = build_features(frame([10, 20, 30]))
        self.assertEqual(kpi_table(features)["tx_count"].sum(), 3)
        self.assertEqual(customer_table(features)["total_amount_eur"].iloc[0], 60)


if __name__ == "__main__":
    unittest.main()
