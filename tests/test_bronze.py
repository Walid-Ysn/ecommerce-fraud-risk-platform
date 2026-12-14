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

    def test_offsets_are_committed_after_the_write(self):
        class Consumer:
            committed = None

            def __init__(self, **kwargs):
                pass

            def commit(self, offsets):
                Consumer.committed = {tp.partition: o.offset for tp, o in offsets.items()}

            def close(self):
                pass

        with mock.patch("kafka.KafkaConsumer", Consumer), mock.patch.object(
                bronze, "read_up_to_now", return_value=(["{}", "{}"], ["t-0-4", "t-0-5"])):
            self.assertEqual(bronze.ingest_kafka(), 2)
        self.assertEqual(Consumer.committed, {0: 6})

    def test_reading_stops_at_the_offsets_present_at_start(self):
        class Message:
            def __init__(self, offset):
                self.topic, self.partition, self.offset, self.value = "t", 0, offset, b"{}"

        class EndlessConsumer:                      # un producteur qui n'arrête jamais
            position_ = 0

            def partitions_for_topic(self, topic):
                return {0}

            def assign(self, partitions):
                self.tp = partitions[0]

            def end_offsets(self, partitions):
                return {partitions[0]: 3}

            def position(self, tp):
                return self.position_

            def poll(self, **kwargs):
                batch = [Message(self.position_ + i) for i in range(2)]
                self.position_ += 2
                return {self.tp: batch}

        _, keys = bronze.read_up_to_now(EndlessConsumer(), "t")
        self.assertEqual(keys, ["t-0-0", "t-0-1", "t-0-2"])


if __name__ == "__main__":
    unittest.main()
