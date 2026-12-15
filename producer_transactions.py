import argparse
from datetime import datetime, timedelta, timezone
import itertools
import json
import math
from pathlib import Path
import random
import signal
import time
import uuid

from kafka import KafkaProducer
from kafka.errors import KafkaError

from ingestion.synthetic import CURRENCY_BY_COUNTRY, TransactionFactory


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

CURRENCIES = sorted(set(CURRENCY_BY_COUNTRY.values()))
COUNTRIES = list(CURRENCY_BY_COUNTRY)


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
    """Lot reproductible : même nombre et même graine, mêmes événements."""
    if count < 1:
        raise ValueError("count must be a positive integer")

    factory = TransactionFactory(seed)
    for index in range(1, count + 1):
        yield factory.create(
            f"TX-v3-{seed}-{index:09d}",
            BASE_EVENT_TIME + timedelta(seconds=index - 1),
        )


def iter_live_transactions(
    seed=DEFAULT_SEED,
    invalid_rate=0.0,
    duplicate_rate=0.0,
    run_id=None,
):
    """Flux sans fin, horodaté à l'instant présent.

    invalid_rate et duplicate_rate injectent volontairement des montants négatifs
    et des doublons, pour éprouver les contrôles qualité de la couche Silver.
    """
    factory = TransactionFactory(seed)
    anomaly_rng = random.Random(seed + 1)
    run_id = run_id or uuid.uuid4().hex
    previous = None
    for index in itertools.count(1):
        roll = anomaly_rng.random()
        if previous and roll < duplicate_rate:
            yield dict(previous)
            continue
        event = factory.create(
            f"TX-v3-live-{run_id}-{index:09d}", datetime.now(timezone.utc))
        if roll > 1 - invalid_rate:
            event["amount"] = -event["amount"]
        else:
            previous = event
        yield event


def stream_transactions(
    emit,
    transactions,
    rate=DEFAULT_RATE,
    count=None,
    should_stop=lambda: False,
    allow_unthrottled=False,
):
    """Emit one transaction at a time and wait for Kafka delivery when available."""
    if (
        not math.isfinite(rate)
        or rate < 0
        or (rate == 0 and not allow_unthrottled)
    ):
        raise ValueError("rate must be positive")
    if count is not None and count < 1:
        raise ValueError("count must be a positive integer")

    sent_count = 0
    interval = 1.0 / rate if rate else None
    next_send_at = time.monotonic()
    try:
        for transaction in transactions:
            if should_stop() or (count is not None and sent_count >= count):
                break
            if hasattr(emit, "send"):
                future = emit.send(
                    TOPIC,
                    key=transaction["customer_id_hash"],
                    value=transaction,
                )
            else:
                future = emit(transaction)
            if hasattr(future, "get"):
                future.get(timeout=60)
            sent_count += 1
            if sent_count % 100 == 0:
                print(f"Envoyees : {sent_count} transactions")
            if count is not None and sent_count >= count:
                break
            if interval is not None:
                next_send_at += interval
                delay = next_send_at - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                else:
                    next_send_at = time.monotonic()
    except KeyboardInterrupt:
        print("\nArret demande.")
    return sent_count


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
            producer.send(TOPIC, key=transaction["customer_id_hash"], value=transaction)
            for transaction in batch
        ]
        producer.flush(timeout=60)
        for future in futures:
            future.get(timeout=60)

        sent_count += len(batch)
        print(f"Envoyees : {sent_count} transactions")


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
        type=float,
        default=DEFAULT_RATE,
        help=f"cadence en transactions/seconde pour --continuous (défaut : {DEFAULT_RATE})",
    )
    parser.add_argument(
        "--output", type=Path,
        help="en continu : écrire dans ce fichier JSONL (lu par Kafka Connect)",
    )
    parser.add_argument("--invalid-rate", type=float, default=0.0,
                        help="en continu : part de montants négatifs volontaires")
    parser.add_argument("--duplicate-rate", type=float, default=0.0,
                        help="en continu : part de doublons volontaires")
    return parser


def build_kafka_producer():
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        key_serializer=str.encode,
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        linger_ms=10,
        batch_size=64 * 1024,
        compression_type="gzip",
        max_block_ms=KAFKA_METADATA_TIMEOUT_MS,
    )


def stream_to_file(path, transactions, rate, count, should_stop):
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as output:
        def emit(transaction):
            output.write(json.dumps(transaction) + "\n")
            output.flush()

        return stream_transactions(
            emit,
            transactions,
            rate,
            count,
            should_stop,
            allow_unthrottled=True,
        )


def main(argv=None):
    parser = build_argument_parser()
    args = parser.parse_args(argv)
    if args.output and not args.continuous:
        parser.error("--output s'utilise avec --continuous")
    if args.continuous and (
        not math.isfinite(args.rate)
        or args.rate < 0
        or (args.rate == 0 and not args.output)
    ):
        parser.error("--rate doit être positif pour un flux Kafka")

    stop_requested = [False]
    previous_sigterm_handler = None
    producer = None
    try:
        if args.continuous:
            previous_sigterm_handler = signal.getsignal(signal.SIGTERM)
            signal.signal(
                signal.SIGTERM,
                lambda *_: stop_requested.__setitem__(0, True),
            )
            live = iter_live_transactions(
                args.seed,
                args.invalid_rate,
                args.duplicate_rate,
            )

            if args.output:
                print(f"Flux continu vers {args.output} (Ctrl+C pour arreter)...")
                sent_count = stream_to_file(
                    args.output,
                    live,
                    args.rate,
                    args.count,
                    lambda: stop_requested[0],
                )
                print(f"{sent_count} transactions ecrites.")
                return 0

        producer = build_kafka_producer()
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

            def emit(transaction):
                future = producer.send(
                    TOPIC, key=transaction["customer_id_hash"], value=transaction
                )
                future.add_errback(
                    lambda error: print(f"Echec d'envoi : {error}")
                )
                return future

            sent_count = stream_transactions(
                emit,
                live,
                args.rate,
                args.count,
                lambda: stop_requested[0],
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
        if producer is not None:
            producer.close(timeout=60)


if __name__ == "__main__":
    raise SystemExit(main())
