import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from common import lake
from pipeline import bronze_ingestion as bronze

EVENT = {"transaction_id": "TX-1", "customer_id_hash": "abc", "amount": 50, "currency": "EUR",
         "country": "FR", "event_timestamp": "2026-03-01T10:00:00Z"}


class BronzeTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        patcher = mock.patch.dict(os.environ, {"LAKE_DIR": self.tmp.name})
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_replaying_a_file_adds_nothing(self):
        source = Path(self.tmp.name) / "flux.jsonl"
        source.write_text(json.dumps(EVENT) + "\npas du json\n", encoding="utf-8")
        self.assertEqual(bronze.ingest_jsonl(source), 2)
        self.assertEqual(bronze.ingest_jsonl(source), 0)
        table = lake.read("bronze.transactions_raw")
        self.assertEqual(len(table), 2)          # le message illisible est conservé
        self.assertIn("pas du json", set(table["raw_payload"]))

    def test_personal_data_never_reaches_bronze(self):
        frame = bronze.to_bronze([json.dumps({**EVENT, "email": "a@b.fr"})], ["k"], "stream")
        self.assertNotIn("a@b.fr", frame["raw_payload"].iloc[0])


if __name__ == "__main__":
    unittest.main()
