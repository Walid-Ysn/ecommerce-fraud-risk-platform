import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd
from deltalake import DeltaTable

from pipeline import bronze_ingestion
from pipeline_medallion import (
    build_argument_parser,
    create_gold_kpis,
    create_silver_transactions,
    write_delta_table,
)


class MedallionPipelineTests(unittest.TestCase):
    def test_approximate_rates_require_explicit_demo_flag(self):
        parser = build_argument_parser()
        self.assertFalse(parser.parse_args([]).demo_approximate_rates)
        self.assertTrue(
            parser.parse_args(["--demo-approximate-rates"]).demo_approximate_rates
        )

    def test_rate_loader_receives_fallback_only_when_demo_flag_is_set(self):
        with patch(
            "pipeline.bronze_ingestion.load_exchange_rate_rows",
            return_value=[{"target_currency": "USD", "source": "api"}],
        ) as loader:
            with patch("pipeline.bronze_ingestion.lake.upsert", return_value=1):
                bronze_ingestion.ingest_rates({"USD"})
            loader.assert_called_once_with({"USD"})

            loader.reset_mock()
            with patch("pipeline.bronze_ingestion.lake.upsert", return_value=1):
                bronze_ingestion.ingest_rates(
                    {"USD"},
                    demo_approximate_rates=True,
                )
            self.assertEqual(loader.call_count, 1)
            self.assertEqual(loader.call_args.args, ({"USD"},))
            self.assertEqual(
                loader.call_args.kwargs["fallback_path"].name,
                "exchange_rates_fallback.json",
            )

    def test_silver_filters_invalid_rows_and_rounds_half_up(self):
        tx_rows = [
            {
                "transaction_id": "TX-1",
                "customer_id_hash": "hash-1",
                "country": "US",
                "currency": "USD",
                "amount": 1.0,
                "event_timestamp": "2026-01-01 10:00:00",
                "is_fraud_simulated": 1,
            },
            {
                "transaction_id": "TX-2",
                "customer_id_hash": "hash-2",
                "country": "US",
                "currency": "USD",
                "amount": 2.0,
                "event_timestamp": "2026-01-01 10:01:00",
                "is_fraud_simulated": 0,
            },
            {
                "transaction_id": "TX-3",
                "customer_id_hash": "hash-3",
                "country": "US",
                "currency": "USD",
                "amount": -1.0,
                "event_timestamp": "2026-01-01 10:02:00",
                "is_fraud_simulated": 0,
            },
            {
                "transaction_id": "TX-4",
                "customer_id_hash": "hash-4",
                "country": "US",
                "currency": "XXX",
                "amount": 10.0,
                "event_timestamp": "2026-01-01 10:03:00",
                "is_fraud_simulated": 0,
            },
        ]
        fx_rows = [{"target_currency": "USD", "exchange_rate": 8.0}]

        silver = create_silver_transactions(tx_rows, fx_rows)

        self.assertEqual(silver["transaction_id"].tolist(), ["TX-1", "TX-2"])
        self.assertEqual(silver["amount_eur"].tolist(), [0.13, 0.25])

    def test_gold_aggregates_silver_transactions(self):
        silver = pd.DataFrame(
            [
                {
                    "transaction_id": "TX-1",
                    "country": "US",
                    "currency": "USD",
                    "amount_eur": 0.13,
                    "is_fraud_simulated": 1,
                },
                {
                    "transaction_id": "TX-2",
                    "country": "US",
                    "currency": "USD",
                    "amount_eur": 0.25,
                    "is_fraud_simulated": 0,
                },
            ]
        )

        gold = create_gold_kpis(silver).iloc[0]

        self.assertEqual(gold["nb_transactions"], 2)
        self.assertAlmostEqual(gold["ca_total_eur"], 0.38)
        self.assertAlmostEqual(gold["panier_moyen_eur"], 0.19)
        self.assertEqual(gold["nb_fraudes_detectees"], 1)

    def test_delta_table_can_be_written_and_read_without_spark(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            table_path = str(Path(temp_dir) / "table")
            source = pd.DataFrame({"value": [1, 2]})

            write_delta_table(table_path, source)

            restored = DeltaTable(table_path).to_pandas(engine="datafusion")
            self.assertEqual(restored["value"].tolist(), [1, 2])


if __name__ == "__main__":
    unittest.main()
