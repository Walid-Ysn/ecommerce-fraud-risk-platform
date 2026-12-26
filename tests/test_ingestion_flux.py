import contextlib
import io
import itertools
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import requests

from ingestion.exchange_rates import DEFAULT_FALLBACK_PATH, load_exchange_rate_rows
from ingestion.generate_history import iter_history, write_history
from ingestion.load_history import load_history_csv, with_ingestion_metadata
from ingestion.synthetic import CURRENCY_BY_COUNTRY, pseudonymize
from producer_transactions import (
    CURRENCIES,
    iter_live_transactions,
    iter_transactions,
    main,
)

FIELDS = {
    "transaction_id", "customer_id_hash", "amount", "currency", "country",
    "payment_method", "merchant_category", "event_timestamp",
    "is_fraud_simulated", "schema_version", "source_system",
}
PERSONAL_FIELDS = {"name", "email", "phone", "card_number", "iban", "address"}


class SyntheticDataTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.history = iter_history(20_000, days=30, seed=7)

    def test_events_have_all_fields_and_no_personal_data(self):
        events = self.history[:100] + list(iter_transactions(count=100, seed=1))
        for event in events:
            self.assertEqual(set(event), FIELDS)
            self.assertFalse(set(event) & PERSONAL_FIELDS)
            self.assertEqual(event["currency"], CURRENCY_BY_COUNTRY[event["country"]])

    def test_fraud_is_rare_and_linked_to_observable_signals(self):
        frauds = [e for e in self.history if e["is_fraud_simulated"]]
        normal = [e for e in self.history if not e["is_fraud_simulated"]]
        self.assertTrue(0.01 < len(frauds) / len(self.history) < 0.05)

        def risky_share(events):
            risky = {"gift_cards", "electronics", "gaming", "travel"}
            return sum(e["merchant_category"] in risky for e in events) / len(events)

        self.assertGreater(risky_share(frauds), risky_share(normal) + 0.2)

    def test_history_is_reproducible_ordered_and_shares_customers_with_stream(self):
        self.assertEqual(iter_history(50, days=5, seed=3), iter_history(50, days=5, seed=3))
        stamps = [e["event_timestamp"] for e in self.history]
        self.assertEqual(stamps, sorted(stamps))
        known = {e["customer_id_hash"] for e in self.history}
        stream = {e["customer_id_hash"] for e in iter_transactions(count=200, seed=5)}
        self.assertGreater(len(stream & known) / len(stream), 0.9)

    def test_generated_history_passes_the_loader_contract(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = write_history(Path(temp_dir) / "history.csv", self.history[:500])
            loaded = load_history_csv(path)

        self.assertEqual(len(loaded), 500)
        stamped = with_ingestion_metadata(loaded, "2026-12-14T10:00:00+00:00")
        self.assertEqual(stamped[0]["ingestion_ts"], "2026-12-14T10:00:00+00:00")
        self.assertNotIn("ingestion_ts", loaded[0])

    def test_pseudonym_depends_on_secret_key(self):
        self.assertEqual(pseudonymize("CUST-1", "key-a"), pseudonymize("CUST-1", "key-a"))
        self.assertNotEqual(pseudonymize("CUST-1", "key-a"), pseudonymize("CUST-1", "key-b"))


class ContinuousStreamTests(unittest.TestCase):
    def test_live_anomalies_are_injected_on_request(self):
        events = list(itertools.islice(
            iter_live_transactions(1, invalid_rate=0.1, duplicate_rate=0.1), 500))

        self.assertTrue(any(e["amount"] < 0 for e in events))
        self.assertLess(len({e["transaction_id"] for e in events}), len(events))
        self.assertTrue(all(e["currency"] in CURRENCIES for e in events))

    def test_continuous_mode_writes_one_json_line_per_event(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            path = Path(temp_dir) / "inbox" / "transactions.jsonl"
            with contextlib.redirect_stdout(io.StringIO()):
                code = main(["--continuous", "--rate", "0", "--count", "25",
                             "--output", str(path)])
            lines = path.read_text(encoding="utf-8").splitlines()

        self.assertEqual(code, 0)
        self.assertEqual(len(lines), 25)
        self.assertEqual(set(json.loads(lines[0])), FIELDS)


class FallbackRateTests(unittest.TestCase):
    def test_local_rates_are_used_when_api_and_cache_are_unavailable(self):
        with tempfile.TemporaryDirectory() as temp_dir:
            with patch("ingestion.exchange_rates.requests.get",
                       side_effect=requests.ConnectionError("offline")):
                with contextlib.redirect_stdout(io.StringIO()):
                    rows = load_exchange_rate_rows(
                        CURRENCIES,
                        cache_path=Path(temp_dir) / "missing.json",
                        fallback_path=DEFAULT_FALLBACK_PATH,
                    )

        self.assertEqual({r["source"] for r in rows}, {"local-sample-fallback"})
        self.assertTrue(set(CURRENCIES) <= {r["target_currency"] for r in rows})


if __name__ == "__main__":
    unittest.main()
