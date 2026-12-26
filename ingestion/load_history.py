import argparse
import csv
from datetime import datetime, timedelta, timezone
import math
from pathlib import Path


REQUIRED_FIELDS = (
    "transaction_id",
    "customer_id_hash",
    "amount",
    "currency",
    "country",
    "event_timestamp",
    "is_fraud_simulated",
)
OPTIONAL_DEFAULTS = {
    "schema_version": "1",
    "source_system": "batch_csv",
}
DEFAULT_CSV_PATH = (
    Path(__file__).resolve().parents[1]
    / "data"
    / "sample"
    / "transactions_history.csv"
)


class HistoryCsvError(ValueError):
    """Raised when a history CSV does not match the transaction contract."""


def _parse_row(row, line_number):
    if None in row:
        raise HistoryCsvError(
            f"Line {line_number}: row contains more values than the CSV header."
        )

    missing_values = [
        field for field, value in row.items() if value is None
    ]
    if missing_values:
        raise HistoryCsvError(
            f"Line {line_number}: missing values for columns "
            f"{', '.join(missing_values)}."
        )

    transaction = {
        field: value.strip()
        for field, value in row.items()
        if field is not None
    }

    for field in REQUIRED_FIELDS:
        if not transaction.get(field):
            raise HistoryCsvError(
                f"Line {line_number}: required field '{field}' is empty."
            )

    try:
        amount = float(transaction["amount"])
    except ValueError as error:
        raise HistoryCsvError(
            f"Line {line_number}: amount must be numeric."
        ) from error
    if not math.isfinite(amount) or amount <= 0:
        raise HistoryCsvError(
            f"Line {line_number}: amount must be a finite positive number."
        )
    transaction["amount"] = amount

    fraud_label = transaction["is_fraud_simulated"]
    if fraud_label not in {"0", "1"}:
        raise HistoryCsvError(
            f"Line {line_number}: is_fraud_simulated must be 0 or 1."
        )
    transaction["is_fraud_simulated"] = int(fraud_label)

    timestamp = transaction["event_timestamp"]
    try:
        parsed_timestamp = datetime.fromisoformat(
            timestamp[:-1] + "+00:00" if timestamp.endswith("Z") else timestamp
        )
    except ValueError as error:
        raise HistoryCsvError(
            f"Line {line_number}: event_timestamp must be ISO 8601 UTC."
        ) from error
    if (
        parsed_timestamp.tzinfo is None
        or parsed_timestamp.utcoffset() != timedelta(0)
    ):
        raise HistoryCsvError(
            f"Line {line_number}: event_timestamp must include UTC timezone."
        )
    transaction["event_timestamp"] = (
        parsed_timestamp.isoformat().replace("+00:00", "Z")
    )

    schema_version = transaction.get("schema_version")
    if schema_version is None:
        transaction["schema_version"] = int(OPTIONAL_DEFAULTS["schema_version"])
    else:
        try:
            transaction["schema_version"] = int(schema_version)
        except ValueError as error:
            raise HistoryCsvError(
                f"Line {line_number}: schema_version must be an integer."
            ) from error
        if transaction["schema_version"] < 1:
            raise HistoryCsvError(
                f"Line {line_number}: schema_version must be positive."
            )

    source_system = transaction.get("source_system")
    if source_system is None:
        transaction["source_system"] = OPTIONAL_DEFAULTS["source_system"]
    elif not source_system:
        raise HistoryCsvError(
            f"Line {line_number}: source_system must not be empty."
        )

    return transaction


def load_history_csv(csv_path):
    """Validate a transaction-history CSV and return normalized event rows."""
    path = Path(csv_path)
    with path.open("r", encoding="utf-8-sig", newline="") as csv_file:
        reader = csv.DictReader(csv_file)
        fieldnames = reader.fieldnames
        if not fieldnames:
            raise HistoryCsvError("CSV is empty or has no header row.")

        normalized_fieldnames = [field.strip() for field in fieldnames]
        if any(not field for field in normalized_fieldnames):
            raise HistoryCsvError("CSV contains an empty column name.")
        if len(set(normalized_fieldnames)) != len(normalized_fieldnames):
            raise HistoryCsvError("CSV contains duplicate column names.")

        missing_fields = sorted(set(REQUIRED_FIELDS) - set(normalized_fieldnames))
        if missing_fields:
            raise HistoryCsvError(
                f"CSV is missing required columns: {', '.join(missing_fields)}."
            )
        reader.fieldnames = normalized_fieldnames

        transactions = []
        seen_ids = set()
        for line_number, row in enumerate(reader, start=2):
            transaction = _parse_row(row, line_number)
            transaction_id = transaction["transaction_id"]
            if transaction_id in seen_ids:
                raise HistoryCsvError(
                    f"Line {line_number}: duplicate transaction_id "
                    f"'{transaction_id}'."
                )
            seen_ids.add(transaction_id)
            transactions.append(transaction)

    if not transactions:
        raise HistoryCsvError("CSV contains no transaction rows.")
    return transactions


def with_ingestion_metadata(transactions, ingestion_timestamp=None):
    """Copy events with one UTC ingestion timestamp without changing the source."""
    if ingestion_timestamp is None:
        ingestion_timestamp = (
            datetime.now(timezone.utc).isoformat(timespec="seconds").replace(
                "+00:00", "Z"
            )
        )
    return [
        {**transaction, "ingestion_ts": ingestion_timestamp}
        for transaction in transactions
    ]


def build_argument_parser():
    parser = argparse.ArgumentParser(
        description="Valide et charge un historique de transactions CSV."
    )
    parser.add_argument(
        "csv_path",
        nargs="?",
        default=str(DEFAULT_CSV_PATH),
        help="chemin du CSV (défaut : jeu synthétique du dépôt)",
    )
    return parser


def main(argv=None):
    parser = build_argument_parser()
    args = parser.parse_args(argv)
    try:
        transactions = load_history_csv(args.csv_path)
    except (HistoryCsvError, OSError) as error:
        parser.error(str(error))

    print(
        f"CSV valide : {len(transactions)} transactions chargées en mémoire "
        f"depuis {args.csv_path}."
    )
    print(
        "Les événements respectent le contrat transactionnel; "
        "l’écriture Bronze reste à intégrer au pipeline Lakehouse."
    )
    return len(transactions)


if __name__ == "__main__":
    main()
