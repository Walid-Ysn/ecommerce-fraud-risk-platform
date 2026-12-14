import contextlib
import io
import unittest
from unittest.mock import Mock, patch

from pipeline_medallion import create_silver_transactions
from ingestion.exchange_rates import FRANKFURTER_SUPPORTED_CURRENCIES
from producer_transactions import (
    CURRENCIES,
    DEFAULT_COUNT,
    iter_transactions,
    main,
    send_transactions,
    wait_for_kafka,
)


class ProducerTransactionsTests(unittest.TestCase):
    def test_default_count_is_quick_and_seed_is_reproducible(self):
        first = list(iter_transactions(seed=123))
        second = list(iter_transactions(seed=123))

        self.assertEqual(DEFAULT_COUNT, 50)
        self.assertEqual(first, second)
        self.assertEqual(len(first), DEFAULT_COUNT)
        self.assertTrue(first[0]["transaction_id"].startswith("TX-v3-"))
        self.assertNotEqual(
            first[0]["transaction_id"],
            next(iter_transactions(count=1, seed=456))["transaction_id"],
        )

    def test_progressive_counts_have_unique_ids_and_expected_schema(self):
        expected_fields = {
            "transaction_id",
            "customer_id_hash",
            "amount",
            "currency",
            "country",
            "event_timestamp",
            "is_fraud_simulated",
            "schema_version",
            "source_system",
        }

        for count in (1_000, 10_000, 100_000):
            ids = set()
            first_transaction = None
            for transaction in iter_transactions(count=count, seed=42):
                ids.add(transaction["transaction_id"])
                if first_transaction is None:
                    first_transaction = transaction

            self.assertEqual(len(ids), count)
            self.assertTrue(expected_fields.issubset(first_transaction))
            self.assertTrue(first_transaction["event_timestamp"].endswith("Z"))

    def test_generated_currencies_are_supported_by_frankfurter(self):
        self.assertTrue(set(CURRENCIES).issubset(FRANKFURTER_SUPPORTED_CURRENCIES))

    def test_generated_transaction_is_compatible_with_pipeline(self):
        transaction = next(iter_transactions(count=1, seed=42))
        silver = create_silver_transactions(
            [transaction],
            [
                {
                    "target_currency": transaction["currency"],
                    "exchange_rate": 1.0,
                }
            ],
        )

        self.assertEqual(
            silver["transaction_id"].tolist(),
            [transaction["transaction_id"]],
        )

    def test_sends_in_bounded_batches_and_waits_for_delivery(self):
        producer = Mock()
        transactions = list(iter_transactions(count=5, seed=42))

        with contextlib.redirect_stdout(io.StringIO()):
            sent_count = send_transactions(
                producer, transactions, batch_size=2
            )

        self.assertEqual(sent_count, 5)
        self.assertEqual(
            [call.args[0] for call in producer.send.call_args_list],
            ["transactions"] * 5,
        )
        self.assertEqual(producer.flush.call_count, 3)
        self.assertEqual(producer.send.return_value.get.call_count, 5)

    def test_delivery_errors_are_visible_and_producer_still_closes(self):
        producer = Mock()
        producer.send.return_value.get.side_effect = RuntimeError(
            "broker delivery failed"
        )
        with patch("producer_transactions.KafkaProducer", return_value=producer):
            with contextlib.redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(
                    RuntimeError, "broker delivery failed"
                ):
                    main(["--count", "1", "--seed", "42"])

        producer.close.assert_called_once_with(timeout=60)

    def test_keyboard_interrupt_returns_130_and_closes_producer(self):
        producer = Mock()
        with patch("producer_transactions.KafkaProducer", return_value=producer):
            with patch(
                "producer_transactions.send_transactions",
                side_effect=KeyboardInterrupt,
            ):
                with contextlib.redirect_stdout(io.StringIO()):
                    result = main(["--count", "1"])

        self.assertEqual(result, 130)
        producer.close.assert_called_once_with(timeout=60)

    def test_wait_for_kafka_returns_when_topic_metadata_is_available(self):
        producer = Mock()
        producer.partitions_for.return_value = {0}

        self.assertIsNone(wait_for_kafka(producer, timeout=1))
        producer.partitions_for.assert_called_once_with("transactions")

    def test_wait_for_kafka_retries_until_metadata_is_available(self):
        producer = Mock()
        producer.partitions_for.side_effect = [None, {0}]

        with patch("producer_transactions.time.sleep") as sleep:
            wait_for_kafka(producer, timeout=5, retry_interval=1)

        self.assertEqual(producer.partitions_for.call_count, 2)
        sleep.assert_called_once_with(1)

    def test_wait_for_kafka_fails_with_diagnostics_after_timeout(self):
        producer = Mock()
        producer.partitions_for.return_value = None

        with self.assertRaisesRegex(
            RuntimeError, "docker compose logs --tail=100 kafka"
        ):
            wait_for_kafka(producer, timeout=0)

    def test_main_waits_for_kafka_before_publishing(self):
        producer = Mock()
        producer.partitions_for.return_value = {0}
        with patch("producer_transactions.KafkaProducer", return_value=producer):
            with patch(
                "producer_transactions.send_transactions", return_value=1
            ) as send_transactions_mock:
                with contextlib.redirect_stdout(io.StringIO()):
                    self.assertEqual(main(["--count", "1"]), 0)

        producer.partitions_for.assert_called_once_with("transactions")
        send_transactions_mock.assert_called_once()
        producer.close.assert_called_once_with(timeout=60)


if __name__ == "__main__":
    unittest.main()
