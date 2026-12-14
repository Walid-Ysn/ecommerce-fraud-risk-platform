import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import itertools
import json
import random

from kafka import KafkaProducer


TOPIC = "transactions"
DEFAULT_COUNT = 50
DEFAULT_SEED = 42
DEFAULT_BATCH_SIZE = 1000
BASE_EVENT_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)

CURRENCIES = ["USD", "GBP", "MAD", "JPY", "CHF", "CAD"]
COUNTRIES = ["US", "UK", "MA", "JP", "CH", "CA"]


def positive_int(value):
    count = int(value)
    if count < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return count


def iter_transactions(count=DEFAULT_COUNT, seed=DEFAULT_SEED):
    if count < 1:
        raise ValueError("count must be a positive integer")

    rng = random.Random(seed)
    for index in range(1, count + 1):
        raw_email = f"client_{rng.randint(1, 15)}@exemple.com"
        customer_hash = hashlib.sha256(raw_email.encode()).hexdigest()[:16]
        currency_index = rng.randrange(len(CURRENCIES))
        event_timestamp = (
            BASE_EVENT_TIME + timedelta(seconds=index - 1)
        ).isoformat(timespec="seconds").replace("+00:00", "Z")

        yield {
            "transaction_id": f"TX-{seed}-{index:09d}",
            "customer_id_hash": customer_hash,
            "amount": round(rng.uniform(15.0, 2500.0), 2),
            "currency": CURRENCIES[currency_index],
            "country": COUNTRIES[currency_index],
            "event_timestamp": event_timestamp,
            "is_fraud_simulated": 1 if rng.random() < 0.08 else 0,
            "schema_version": 1,
            "source_system": "simulator",
        }


def send_transactions(producer, transactions, batch_size=DEFAULT_BATCH_SIZE):
    if batch_size < 1:
        raise ValueError("batch_size must be a positive integer")

    sent_count = 0
    transaction_iterator = iter(transactions)
    while True:
        batch = list(itertools.islice(transaction_iterator, batch_size))
        if not batch:
            return sent_count

        futures = [
            producer.send(TOPIC, value=transaction) for transaction in batch
        ]
        producer.flush(timeout=60)
        for future in futures:
            future.get(timeout=60)

        sent_count += len(batch)
        print(f"Envoyées : {sent_count} transactions")


def build_argument_parser():
    parser = argparse.ArgumentParser(
        description="Publie des transactions synthétiques vers Kafka."
    )
    parser.add_argument(
        "--count",
        type=positive_int,
        default=DEFAULT_COUNT,
        help=f"nombre de transactions (défaut : {DEFAULT_COUNT})",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"graine de génération reproductible (défaut : {DEFAULT_SEED})",
    )
    return parser


def main(argv=None):
    args = build_argument_parser().parse_args(argv)
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        linger_ms=10,
        batch_size=64 * 1024,
        compression_type="gzip",
    )

    try:
        print(
            f"🚀 Envoi de {args.count} transactions vers Kafka "
            f"(topic: {TOPIC}, seed: {args.seed})..."
        )
        sent_count = send_transactions(
            producer,
            iter_transactions(args.count, args.seed),
        )
        print(f"✅ {sent_count} transactions envoyées dans Kafka.")
        return 0
    except KeyboardInterrupt:
        print("\n⏹️ Interruption demandée; fermeture du producteur Kafka.")
        return 130
    finally:
        producer.close(timeout=60)


if __name__ == "__main__":
    raise SystemExit(main())
