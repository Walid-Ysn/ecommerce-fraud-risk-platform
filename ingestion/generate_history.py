"""Génère l'historique batch synthétique (pour l'analyse et l'entraînement).

    python -m ingestion.generate_history --rows 60000 --days 90 --seed 7

Les mêmes paramètres produisent exactement le même fichier. Le fichier n'est pas
versionné : c'est ce script qui l'est.
"""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from pathlib import Path
import random

from ingestion.load_history import load_history_csv
from ingestion.synthetic import TransactionFactory

DEFAULT_OUTPUT = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "history"
    / "transactions_history_v1.csv"
)
HISTORY_END = datetime(2026, 12, 1, tzinfo=timezone.utc)


def iter_history(rows=60_000, days=90, seed=7):
    if rows < 1 or days < 1:
        raise ValueError("rows and days must be positive integers")
    time_rng = random.Random(seed + 1)
    start = HISTORY_END - timedelta(days=days)
    moments = []
    for _ in range(rows):
        moment = start + timedelta(seconds=time_rng.randrange(days * 86400))
        if moment.hour < 6 and time_rng.random() < 0.6:   # moins d'achats la nuit
            moment = moment.replace(hour=time_rng.randint(8, 22))
        moments.append(moment)

    factory = TransactionFactory(seed, source_system="history_csv", shift_night=True)
    events = [
        factory.create(f"HIST-v1-{seed}-{index:09d}", moment)
        for index, moment in enumerate(sorted(moments), start=1)
    ]
    return sorted(events, key=lambda e: (e["event_timestamp"], e["transaction_id"]))


def write_history(path, events):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    events = list(events)
    if not events:
        raise ValueError("events must contain at least one transaction")

    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(events[0]))
        writer.writeheader()
        writer.writerows(events)
    return path


def positive_int(value):
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def main(argv=None):
    parser = argparse.ArgumentParser(description="Génère un historique synthétique.")
    parser.add_argument("--rows", type=positive_int, default=60_000)
    parser.add_argument("--days", type=positive_int, default=90)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args(argv)

    events = iter_history(args.rows, args.days, args.seed)
    write_history(args.output, events)
    checked = load_history_csv(args.output)    # même contrat que tout CSV chargé
    frauds = sum(event["is_fraud_simulated"] for event in checked)
    print(f"{len(checked)} transactions écrites dans {args.output} "
          f"({frauds / len(checked):.2%} de fraudes simulées).")
    return len(checked)


if __name__ == "__main__":
    main()
