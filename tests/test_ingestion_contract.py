import unittest
from pathlib import Path

from ingestion.load_history import REQUIRED_FIELDS, load_history_csv
from pipeline_medallion import create_silver_transactions
from producer_transactions import CURRENCIES, iter_transactions


SAMPLE_HISTORY = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "sample"
    / "transactions_history.csv"
)


class IngestionContractTests(unittest.TestCase):
    def test_stream_and_batch_events_share_silver_contract(self):
        stream_events = list(iter_transactions(count=5, seed=9876))
        batch_events = load_history_csv(SAMPLE_HISTORY)
        combined_events = stream_events + batch_events

        self.assertTrue(
            all(set(REQUIRED_FIELDS) <= event.keys() for event in combined_events)
        )
        self.assertTrue(
            all(
                event["currency"] in CURRENCIES or event["currency"] == "EUR"
                for event in combined_events
            )
        )
        self.assertEqual(
            len({event["transaction_id"] for event in combined_events}),
            len(combined_events),
        )

        rates = [
            {"target_currency": currency, "exchange_rate": 1.0}
            for currency in {
                event["currency"] for event in combined_events
            }
        ]
        silver = create_silver_transactions(combined_events, rates)

        self.assertEqual(
            set(silver["transaction_id"]),
            {event["transaction_id"] for event in combined_events},
        )


if __name__ == "__main__":
    unittest.main()
