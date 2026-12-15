import csv
import tempfile
import unittest
from pathlib import Path

from pipeline_medallion import create_silver_transactions
from ingestion.load_history import (
    HistoryCsvError,
    load_history_csv,
    with_ingestion_metadata,
)


SAMPLE_CSV = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "sample"
    / "transactions_history.csv"
)


class LoadHistoryTests(unittest.TestCase):
    def test_loads_synthetic_csv_with_pipeline_contract(self):
        transactions = load_history_csv(SAMPLE_CSV)

        self.assertEqual(len(transactions), 4)
        self.assertEqual(transactions[0]["amount"], 125.5)
        self.assertEqual(transactions[0]["is_fraud_simulated"], 0)
        self.assertEqual(transactions[0]["source_system"], "synthetic_csv")

        rates = [
            {"target_currency": currency, "exchange_rate": 1.0}
            for currency in {transaction["currency"] for transaction in transactions}
        ]
        silver = create_silver_transactions(transactions, rates)
        self.assertEqual(len(silver), len(transactions))

    def test_rejects_csv_missing_required_column(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            csv_path = Path(temp_dir) / "missing-column.csv"
            csv_path.write_text(
                "transaction_id,amount\nTX-1,12.5\n",
                encoding="utf-8",
            )

            with self.assertRaisesRegex(
                HistoryCsvError, "missing required columns"
            ):
                load_history_csv(csv_path)

    def test_rejects_invalid_values_and_duplicate_ids(self):
        headers = [
            "transaction_id",
            "customer_id_hash",
            "amount",
            "currency",
            "country",
            "event_timestamp",
            "is_fraud_simulated",
        ]
        invalid_rows = [
            [
                "TX-1",
                "synthetic-1",
                "not-a-number",
                "USD",
                "US",
                "2026-01-01T10:00:00Z",
                "0",
            ],
            [
                "TX-1",
                "synthetic-1",
                "12.5",
                "USD",
                "US",
                "2026-01-01T10:00:00",
                "0",
            ],
            [
                "TX-1",
                "synthetic-1",
                "12.5",
                "USD",
                "US",
                "2026-01-01T10:00:00Z",
                "2",
            ],
        ]

        with tempfile.TemporaryDirectory() as temp_dir:
            for index, row in enumerate(invalid_rows):
                csv_path = Path(temp_dir) / f"invalid-{index}.csv"
                with csv_path.open("w", encoding="utf-8", newline="") as output:
                    writer = csv.writer(output)
                    writer.writerow(headers)
                    writer.writerow(row)

                with self.subTest(row=row):
                    with self.assertRaises(HistoryCsvError):
                        load_history_csv(csv_path)

            duplicate_path = Path(temp_dir) / "duplicates.csv"
            with duplicate_path.open("w", encoding="utf-8", newline="") as output:
                writer = csv.writer(output)
                writer.writerow(headers)
                writer.writerow(
                    [
                        "TX-1",
                        "synthetic-1",
                        "12.5",
                        "USD",
                        "US",
                        "2026-01-01T10:00:00Z",
                        "0",
                    ]
                )
                writer.writerow(
                    [
                        "TX-1",
                        "synthetic-2",
                        "15.0",
                        "EUR",
                        "FR",
                        "2026-01-01T10:01:00Z",
                        "1",
                    ]
                )

            with self.assertRaisesRegex(HistoryCsvError, "duplicate transaction_id"):
                load_history_csv(duplicate_path)

    def test_replaying_same_csv_returns_identical_records(self):
        first_load = load_history_csv(SAMPLE_CSV)
        replay = load_history_csv(SAMPLE_CSV)

        self.assertEqual(first_load, replay)

    def test_ingestion_metadata_copies_rows_and_uses_one_timestamp(self):
        transactions = load_history_csv(SAMPLE_CSV)
        stamped = list(
            with_ingestion_metadata(
                transactions,
                "2026-12-14T10:00:00Z",
            )
        )

        self.assertEqual(len(stamped), len(transactions))
        self.assertTrue(
            all(row["ingestion_ts"] == "2026-12-14T10:00:00Z" for row in stamped)
        )
        self.assertNotIn("ingestion_ts", transactions[0])


if __name__ == "__main__":
    unittest.main()
