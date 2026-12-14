import argparse
from datetime import datetime, timedelta, timezone
import hashlib
import itertools
import json
import math
import random
import signal
import time
import uuid

from kafka import KafkaProducer
from kafka.errors import KafkaError


TOPIC = "transactions"
BOOTSTRAP_SERVERS = "localhost:9092"
DEFAULT_COUNT = 50
DEFAULT_SEED = 42
DEFAULT_BATCH_SIZE = 1000
DEFAULT_RATE = 2.0
KAFKA_READY_TIMEOUT_SECONDS = 60
KAFKA_RETRY_INTERVAL_SECONDS = 2
KAFKA_METADATA_TIMEOUT_MS = 5000
BASE_EVENT_TIME = datetime(2026, 1, 1, tzinfo=timezone.utc)

CURRENCIES = ["USD", "GBP", "JPY", "CHF", "CAD"]
COUNTRIES = ["US", "UK", "JP", "CH", "CA"]


def wait_for_kafka(
    producer,
    timeout=KAFKA_READY_TIMEOUT_SECONDS,
    retry_interval=KAFKA_RETRY_INTERVAL_SECONDS,
):
    if timeout < 0:
        raise ValueError("timeout must not be negative")
    if retry_interval <= 0:
        raise ValueError("retry_interval must be positive")

    deadline = time.monotonic() + timeout
    last_error = None
    while True:
        try:
            partitions = producer.partitions_for(TOPIC)
            if partitions:
                return
            last_error = RuntimeError(
                f"Kafka returned no partition metadata for topic '{TOPIC}'."
            )
        except KafkaError as error:
            last_error = error

        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise RuntimeError(
                f"Kafka at {BOOTSTRAP_SERVERS} did not become ready "
                f"within {timeout} seconds for topic '{TOPIC}'. "
                "Start/check it with 'docker compose up -d' and "
                "'docker compose logs --tail=100 kafka'. "
                f"Last error: {last_error}"
            ) from last_error

        time.sleep(min(retry_interval, remaining))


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
            "transaction_id": f"TX-v2-{seed}-{index:09d}",
            "customer_id_hash": customer_hash,
            "amount": round(rng.uniform(15.0, 2500.0), 2),
            "currency": CURRENCIES[currency_index],
            "country": COUNTRIES[currency_index],
            "event_timestamp": event_timestamp,
            "is_fraud_simulated": 1 if rng.random() < 0.08 else 0,
            "schema_version": 1,
            "source_system": "simulator",
        }


def iter_live_transactions(seed=DEFAULT_SEED, run_id=None):
    """Yield schema-compatible synthetic events with unique IDs and UTC times."""
    rng = random.Random(seed)
    run_id = run_id or uuid.uuid4().hex

    for index in itertools.count(1):
        raw_email = f"client_{rng.randint(1, 15)}@exemple.com"
        customer_hash = hashlib.sha256(raw_email.encode()).hexdigest()[:16]
        currency_index = rng.randrange(len(CURRENCIES))
        event_timestamp = datetime.now(timezone.utc).isoformat(
            timespec="seconds"
        ).replace("+00:00", "Z")

        yield {
            "transaction_id": f"TX-v2-live-{run_id}-{index:09d}",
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
        print(f"Envoyees : {sent_count} transactions")


def stream_transactions(
    producer,
    transactions,
    rate=DEFAULT_RATE,
    count=None,
    should_stop=lambda: False,
):
    """Publish at a bounded rate and wait for each delivery acknowledgement."""
    if not math.isfinite(rate) or rate <= 0:
        raise ValueError("rate must be positive")
    if count is not None and count < 1:
        raise ValueError("count must be a positive integer")

    sent_count = 0
    interval = 1.0 / rate
    next_send_at = time.monotonic()
    for transaction in transactions:
        if should_stop() or (count is not None and sent_count >= count):
            break

        producer.send(TOPIC, value=transaction).get(timeout=60)
        sent_count += 1
        if sent_count % 100 == 0:
            print(f"Envoyees : {sent_count} transactions")

        if count is not None and sent_count >= count:
            break
        next_send_at += interval
        delay = next_send_at - time.monotonic()
        if delay > 0:
            time.sleep(delay)
        else:
            next_send_at = time.monotonic()

    return sent_count


def positive_float(value):
    rate = float(value)
    if not math.isfinite(rate) or rate <= 0:
        raise argparse.ArgumentTypeError("must be a positive number")
    return rate


def build_argument_parser():
    parser = argparse.ArgumentParser(
        description="Publie des transactions synthétiques vers Kafka."
    )
    parser.add_argument(
        "--count",
        type=positive_int,
        default=None,
        help=(
            f"nombre de transactions (défaut : {DEFAULT_COUNT}; "
            "flux continu : sans limite)"
        ),
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=DEFAULT_SEED,
        help=f"graine de génération reproductible (défaut : {DEFAULT_SEED})",
    )
    parser.add_argument(
        "--continuous",
        action="store_true",
        help="publie un flux jusqu'à Ctrl+C ou SIGTERM",
    )
    parser.add_argument(
        "--rate",
        type=positive_float,
        default=DEFAULT_RATE,
        help=f"cadence en transactions/seconde pour --continuous (défaut : {DEFAULT_RATE})",
    )
    return parser


def main(argv=None):
    args = build_argument_parser().parse_args(argv)
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        linger_ms=10,
        batch_size=64 * 1024,
        compression_type="gzip",
        max_block_ms=KAFKA_METADATA_TIMEOUT_MS,
    )

    stop_requested = [False]
    previous_sigterm_handler = None
    if args.continuous:
        previous_sigterm_handler = signal.getsignal(signal.SIGTERM)
        signal.signal(signal.SIGTERM, lambda *_: stop_requested.__setitem__(0, True))

    try:
        print(
            f"Attente de Kafka sur {BOOTSTRAP_SERVERS} "
            f"(délai maximal : {KAFKA_READY_TIMEOUT_SECONDS} s)..."
        )
        wait_for_kafka(producer)
        if args.continuous:
            print(
                f"Flux continu vers Kafka (topic: {TOPIC}, cadence: "
                f"{args.rate:g}/s, seed: {args.seed}). Arrêt avec Ctrl+C."
            )
            sent_count = stream_transactions(
                producer,
                iter_live_transactions(args.seed),
                rate=args.rate,
                count=args.count,
                should_stop=lambda: stop_requested[0],
            )
            producer.flush(timeout=60)
        else:
            count = args.count or DEFAULT_COUNT
            print(
                f"Envoi de {count} transactions vers Kafka "
                f"(topic: {TOPIC}, seed: {args.seed})..."
            )
            sent_count = send_transactions(
                producer,
                iter_transactions(count, args.seed),
            )
        print(f"{sent_count} transactions envoyees dans Kafka.")
        return 0
    except KeyboardInterrupt:
        print("\nInterruption demandee; fermeture du producteur Kafka.")
        return 130
    finally:
        if previous_sigterm_handler is not None:
            signal.signal(signal.SIGTERM, previous_sigterm_handler)
        producer.close(timeout=60)


if __name__ == "__main__":
    raise SystemExit(main())
