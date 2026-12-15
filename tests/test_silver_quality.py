import json
import os
import tempfile
import unittest
from unittest import mock

import pandas as pd

from common import lake
from pipeline import bronze_ingestion as bronze
from pipeline import silver_transform as silver


def event(**changes):
    base = {"transaction_id": "TX-1", "customer_id_hash": "abc", "amount": 50, "currency": "eur",
            "country": "FR", "payment_method": "card", "merchant_category": "home",
            "event_timestamp": "2026-03-01T10:00:00Z", "is_fraud_simulated": 0, "schema_version": 1}
    base.update(changes)
    return {k: v for k, v in base.items() if v is not None}


def frame(*events):
    payloads = [e if isinstance(e, str) else json.dumps(e) for e in events]
    return bronze.to_bronze(payloads, [f"k{i}" for i in range(len(payloads))], "stream")


class SilverTest(unittest.TestCase):
    def test_each_anomaly_is_rejected_with_its_reason(self):
        clean, rejected, _ = silver.transform(frame(
            event(), event(transaction_id="TX-2", amount=-3), event(transaction_id="TX-3", currency="XXX"),
            event(transaction_id="TX-4", event_timestamp="hier"), "pas du json", event()))
        self.assertEqual(clean["transaction_id"].tolist(), ["TX-1"])
        reasons = ";".join(rejected["rejection_reason"])
        for expected in ("montant_hors_plage", "devise_inconnue", "horodatage_invalide",
                         "champ_manquant:transaction_id", "doublon_transaction_id"):
            self.assertIn(expected, reasons)
        self.assertEqual(len(clean) + len(rejected), 6)

    def test_types_and_uk_alias(self):
        clean, _, _ = silver.transform(frame(event(country="uk", currency="gbp", amount="12.5")))
        self.assertEqual((clean["country"][0], clean["currency"][0], clean["amount"][0]),
                         ("GB", "GBP", 12.5))
        self.assertEqual(str(clean["event_timestamp"].dt.tz), "UTC")

    def test_run_writes_tables_and_is_idempotent(self):
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(
                os.environ, {"LAKE_DIR": tmp, "REPORTS_DIR": tmp}):
            lake.append("bronze.transactions_raw", frame(event(), event(transaction_id="TX-2", amount=-1)))
            lake.append("bronze.exchange_rates_raw", pd.DataFrame([{
                "rate_date": "2026-03-01", "base_currency": "EUR", "target_currency": "EUR",
                "exchange_rate": 1.0, "source": "test", "ingestion_ts": "2026-03-01T00:00:00Z"}]))
            first, second = silver.run(), silver.run()
            self.assertEqual(first, second)
            self.assertEqual(lake.read("silver.transactions_enriched")["amount_eur"].tolist(), [50.0])
            self.assertEqual(len(lake.read("silver.transactions_rejected")), 1)


if __name__ == "__main__":
    unittest.main()
