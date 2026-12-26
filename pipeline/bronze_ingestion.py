"""Couche Bronze : les événements tels que reçus + métadonnées d'ingestion.

    python -m pipeline.bronze_ingestion --source all

Tables : bronze.batch_history_raw (historique CSV), bronze.transactions_raw
(Kafka ou fichier JSONL du producteur), bronze.exchange_rates_raw (API).
Chaque ligne a une clé technique `event_key` : rejouer une ingestion n'ajoute rien.
"""
import argparse
import csv
import hashlib
import json
import logging
from pathlib import Path

import pandas as pd

from common import config, lake, schema
from ingestion.exchange_rates import DEFAULT_FALLBACK_PATH, load_exchange_rate_rows

log = logging.getLogger("bronze")
logging.getLogger("kafka").setLevel(logging.WARNING)


def _scrub(payload: str) -> str:
    """Seule retouche autorisée : retirer les données personnelles directes."""
    try:
        data = json.loads(payload)
    except (ValueError, TypeError):
        return "[illisible, masqué]" if "@" in str(payload) else str(payload)
    if isinstance(data, dict):
        found = sorted(k for k in data if k.lower() in schema.FORBIDDEN_FIELDS)
        if found:
            for key in found:
                data.pop(key)
            data["_redacted_fields"] = found
            return json.dumps(data, ensure_ascii=False)
    return payload


def to_bronze(payloads, keys, channel: str, ingestion_timestamp: str | None = None) -> pd.DataFrame:
    return pd.DataFrame({
        "event_key": pd.Series(list(keys), dtype="string"),
        "raw_payload": pd.Series([_scrub(p) for p in payloads], dtype="string"),
        "channel": pd.Series([channel] * len(payloads), dtype="string"),
        "ingestion_timestamp": pd.Series(
            [ingestion_timestamp or lake.utcnow()] * len(payloads), dtype="string"),
    })


def _line_key(source: str, number: int, payload: str) -> str:
    return f"{source}:{number}:{hashlib.sha256(payload.encode()).hexdigest()[:12]}"


def ingest_history(path=None) -> int:
    path = Path(path or config.history_csv())
    with path.open("r", encoding="utf-8-sig", newline="") as handle:
        payloads = [json.dumps(row, ensure_ascii=False) for row in csv.DictReader(handle)]
    keys = [_line_key(path.name, n, p) for n, p in enumerate(payloads, start=2)]
    added = lake.upsert("bronze.batch_history_raw", to_bronze(payloads, keys, "batch"),
                        "event_key", update=False)
    log.info("Historique : %d lignes lues, %d ajoutées en Bronze", len(payloads), added)
    return added


def ingest_jsonl(path) -> int:
    """Fichier écrit par `producer_transactions.py --output` (utile sans Kafka)."""
    path = Path(path)
    payloads = [line for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
    keys = [_line_key(path.name, n, p) for n, p in enumerate(payloads, start=1)]
    added = lake.upsert("bronze.transactions_raw", to_bronze(payloads, keys, "stream"),
                        "event_key", update=False)
    log.info("Flux (fichier) : %d lignes lues, %d ajoutées en Bronze", len(payloads), added)
    return added


def read_up_to_now(consumer, topic: str, max_messages: int = 200_000, idle_polls: int = 5):
    """Lit jusqu'aux offsets présents au démarrage, même si le producteur continue.

    Retourne (messages, clés). `consumer` doit être sans abonnement préalable.
    """
    from kafka import TopicPartition

    partitions = [TopicPartition(topic, p) for p in sorted(consumer.partitions_for_topic(topic) or [])]
    if not partitions:
        return [], []
    consumer.assign(partitions)
    end = consumer.end_offsets(partitions)          # borne figée pour ce passage
    payloads, keys, empty = [], [], 0
    while (len(payloads) < max_messages and empty < idle_polls
           and any(consumer.position(tp) < end[tp] for tp in partitions)):
        batches = consumer.poll(timeout_ms=1000, max_records=2000)
        empty = 0 if batches else empty + 1
        for tp, messages in batches.items():
            for message in messages:
                if message.offset < end[tp]:
                    payloads.append(message.value.decode("utf-8", errors="replace"))
                    keys.append(f"{message.topic}-{message.partition}-{message.offset}")
    return payloads, keys


def ingest_kafka(max_messages: int = 200_000) -> int:
    """Lit ce qui est arrivé depuis le dernier passage, puis valide les offsets.

    Les offsets ne sont validés qu'APRÈS l'écriture : en cas d'arrêt brutal le lot
    est relu, et la clé topic-partition-offset évite de le dupliquer.
    """
    from kafka import KafkaConsumer, TopicPartition
    from kafka.structs import OffsetAndMetadata

    consumer = KafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id="bronze-ingestion",
                             enable_auto_commit=False, auto_offset_reset="earliest")
    added = 0
    try:
        payloads, keys = read_up_to_now(consumer, config.KAFKA_TOPIC, max_messages)
        if payloads:
            added = lake.upsert("bronze.transactions_raw", to_bronze(payloads, keys, "stream"),
                                "event_key", update=False)
            last = {}
            for key in keys:
                topic, partition, offset = key.rsplit("-", 2)
                tp = TopicPartition(topic, int(partition))
                last[tp] = max(last.get(tp, 0), int(offset) + 1)
            consumer.commit({tp: OffsetAndMetadata(offset, "") for tp, offset in last.items()})
    finally:
        consumer.close()
    log.info("Kafka : %d messages lus, %d ajoutés en Bronze", len(payloads), added)
    return added


def ingest_rates(currencies=None, demo_approximate_rates=False) -> int:
    options = (
        {"fallback_path": DEFAULT_FALLBACK_PATH}
        if demo_approximate_rates
        else {}
    )
    rows = load_exchange_rate_rows(currencies or schema.CURRENCIES, **options)
    frame = pd.DataFrame(rows)
    added = lake.upsert("bronze.exchange_rates_raw", frame,
                        ["rate_date", "base_currency", "target_currency", "source"], update=False)
    log.info("Taux de change (%s) : %d ajoutés en Bronze", frame["source"].iloc[0], added)
    return added


def main(argv=None):
    parser = argparse.ArgumentParser(description="Ingestion vers la couche Bronze.")
    parser.add_argument("--source", choices=["all", "history", "kafka", "file", "rates"], default="all")
    parser.add_argument("--file", help="fichier JSONL (source=file) ou CSV (source=history)")
    parser.add_argument(
        "--demo-approximate-rates",
        action="store_true",
        help="autorise les taux locaux approximatifs pour une démonstration hors réseau",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    if args.source in ("all", "rates"):
        ingest_rates(demo_approximate_rates=args.demo_approximate_rates)
    if args.source in ("all", "history"):
        ingest_history(args.file if args.source == "history" else None)
    if args.source in ("all", "kafka"):
        ingest_kafka()
    if args.source == "file":
        if not args.file:
            parser.error("--file est obligatoire avec --source file")
        ingest_jsonl(args.file)


if __name__ == "__main__":
    main()
