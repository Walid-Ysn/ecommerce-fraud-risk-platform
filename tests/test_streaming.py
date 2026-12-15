import json
import os
import tempfile
import unittest
from unittest import mock

import pandas as pd

from common import lake
from pipeline.streaming_scoring import Processor


class SpeedPathTest(unittest.TestCase):
    def test_a_replayed_micro_batch_adds_nothing(self):
        event = {"transaction_id": "TX-1", "customer_id_hash": "a", "amount": 10, "currency": "EUR",
                 "country": "FR", "event_timestamp": "2026-03-01T10:00:00Z", "schema_version": 1}
        rows = pd.DataFrame({"value": [json.dumps(event), json.dumps({**event, "transaction_id": "TX-2",
                                                                      "amount": -5})],
                             "topic": "transactions", "partition": 0, "offset": [0, 1]})
        with tempfile.TemporaryDirectory() as tmp, mock.patch.dict(
                os.environ, {"LAKE_DIR": tmp, "MODEL_DIR": tmp}):
            lake.overwrite("silver.exchange_rates", pd.DataFrame([{
                "rate_date": "2026-03-01", "base_currency": "EUR", "target_currency": "EUR",
                "exchange_rate": 1.0, "source": "test", "ingestion_ts": "2026-03-01T00:00:00Z"}]))
            processor = Processor()
            self.assertEqual(processor.process(rows), 1)
            self.assertEqual(processor.process(rows), 0)
            self.assertEqual(len(lake.read("silver.transactions_enriched")), 1)
            self.assertEqual(len(lake.read("silver.transactions_rejected")), 1)


if __name__ == "__main__":
    unittest.main()
