"""Generate a reproducible synthetic CSV history matching the current event schema."""
import argparse
import csv
from datetime import datetime, timedelta, timezone
from itertools import chain
from pathlib import Path
import random

from producer_transactions import iter_transactions


DEFAULT_ROWS = 60_000
DEFAULT_DAYS = 90
DEFAULT_SEED = 7
HISTORY_END = datetime(2026, 12, 1, tzinfo=timezone.utc)
DEFAULT_OUTPUT = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "history"
    / "transactions_history_v1.csv"
)


def iter_history(rows=DEFAULT_ROWS, days=DEFAULT_DAYS, seed=DEFAULT_SEED):
    if rows < 1 or days < 1:
        raise ValueError("rows and days must be positive integers")

    start = HISTORY_END - timedelta(days=days)
    time_rng = random.Random(seed + 1)
    moments = sorted(
        start + timedelta(seconds=time_rng.randrange(days * 86400))
        for _ in range(rows)
    )

    for index, (event, moment) in enumerate(
        zip(iter_transactions(rows, seed), moments), start=1
    ):
        event["transaction_id"] = f"HIST-v1-{seed}-{index:09d}"
        event["event_timestamp"] = (
            moment.isoformat(timespec="seconds").replace("+00:00", "Z")
        )
        event["source_system"] = "history_csv"
        yield event


def write_history(path, events):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    iterator = iter(events)
    first_event = next(iterator, None)
    if first_event is None:
        raise ValueError("events must contain at least one transaction")

    event_count = 0
    fraud_count = 0
    with path.open("w", encoding="utf-8", newline="") as output:
        writer = csv.DictWriter(output, fieldnames=list(first_event))
        writer.writeheader()
        for event in chain((first_event,), iterator):
            writer.writerow(event)
            event_count += 1
            fraud_count += int(event["is_fraud_simulated"])

    return event_count, fraud_count


def positive_int(value):
    parsed = int(value)
    if parsed < 1:
        raise argparse.ArgumentTypeError("must be a positive integer")
    return parsed


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Generate a reproducible synthetic transaction history CSV."
    )
    parser.add_argument("--rows", type=positive_int, default=DEFAULT_ROWS)
    parser.add_argument("--days", type=positive_int, default=DEFAULT_DAYS)
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    args = parser.parse_args(argv)

    event_count, fraud_count = write_history(
        args.output,
        iter_history(args.rows, args.days, args.seed),
    )
    fraud_percentage = 100 * fraud_count / event_count
    print(
        f"{event_count} transactions écrites dans {args.output} "
        f"({fraud_percentage:.2f}% de fraudes simulées)."
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
