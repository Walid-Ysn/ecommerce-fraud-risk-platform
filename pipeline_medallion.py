import argparse
from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import json

from deltalake import DeltaTable, write_deltalake
from kafka import KafkaConsumer
import pandas as pd

from ingestion.exchange_rates import (
    DEFAULT_FALLBACK_PATH,
    ExchangeRateError,
    load_exchange_rate_rows,
)


def build_argument_parser():
    parser = argparse.ArgumentParser(
        description="Traite les transactions Kafka et écrit les tables Delta."
    )
    parser.add_argument(
        "--demo-approximate-rates",
        action="store_true",
        help=(
            "autorise explicitement des taux locaux approximatifs si l'API et le "
            "cache frais sont indisponibles; démonstration uniquement"
        ),
    )
    return parser


def get_exchange_rate_rows(required_currencies, demo_approximate_rates=False):
    if demo_approximate_rates:
        return load_exchange_rate_rows(
            required_currencies,
            fallback_path=DEFAULT_FALLBACK_PATH,
        )
    return load_exchange_rate_rows(required_currencies)


def create_silver_transactions(tx_rows, fx_rows):
    transactions = pd.DataFrame(tx_rows)
    rates = pd.DataFrame(fx_rows)

    valid_transactions = transactions.loc[
        (transactions["amount"] > 0)
        & transactions["transaction_id"].notna()
        & transactions["currency"].notna()
    ]
    enriched = valid_transactions.merge(
        rates,
        left_on="currency",
        right_on="target_currency",
        how="inner",
    )
    enriched["amount_eur"] = [
        float(
            (Decimal(str(amount)) / Decimal(str(rate))).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
        )
        for amount, rate in zip(enriched["amount"], enriched["exchange_rate"])
    ]
    return enriched[
        [
            "transaction_id",
            "customer_id_hash",
            "country",
            "currency",
            "amount",
            "exchange_rate",
            "amount_eur",
            "event_timestamp",
            "is_fraud_simulated",
        ]
    ]


def create_gold_kpis(silver_transactions):
    return (
        silver_transactions.groupby(
            ["country", "currency"], as_index=False, dropna=False
        )
        .agg(
            nb_transactions=("transaction_id", "count"),
            ca_total_eur=("amount_eur", "sum"),
            panier_moyen_eur=("amount_eur", "mean"),
            nb_fraudes_detectees=("is_fraud_simulated", "sum"),
        )
    )


def write_delta_table(path, dataframe):
    write_deltalake(path, dataframe, mode="overwrite")


def main(argv=None):
    args = build_argument_parser().parse_args(argv)
    ingestion_ts = datetime.now(timezone.utc).isoformat()
    print("📥 [BRONZE] Lecture du flux Kafka...")
    consumer = KafkaConsumer(
        "transactions",
        bootstrap_servers="localhost:9092",
        auto_offset_reset="earliest",
        consumer_timeout_ms=3000,
        value_deserializer=lambda message: json.loads(message.decode("utf-8")),
    )
    try:
        tx_rows = [message.value for message in consumer]
    finally:
        consumer.close()

    if not tx_rows:
        raise RuntimeError(
            "Aucune transaction trouvée dans Kafka. "
            "Lancez d'abord producer_transactions.py."
        )

    required_currencies = {
        row["currency"]
        for row in tx_rows
        if isinstance(row.get("currency"), str) and row["currency"].strip()
    }
    print("\n📥 [BRONZE] Appel API Frankfurter...")
    fx_rows = get_exchange_rate_rows(
        required_currencies,
        demo_approximate_rates=args.demo_approximate_rates,
    )
    available_currencies = {
        row["target_currency"] for row in fx_rows
    }
    unpriced_currencies = {
        row["currency"]
        for row in tx_rows
        if isinstance(row.get("currency"), str)
    } - available_currencies
    if unpriced_currencies:
        raise ExchangeRateError(
            "Transactions cannot be converted because rates are missing for: "
            f"{', '.join(sorted(unpriced_currencies))}."
        )

    fx_bronze_path = "./lakehouse/bronze/exchange_rates"
    write_delta_table(fx_bronze_path, pd.DataFrame(fx_rows))

    tx_bronze = pd.DataFrame(tx_rows).assign(ingestion_ts=ingestion_ts)
    tx_bronze_path = "./lakehouse/bronze/transactions"
    write_delta_table(tx_bronze_path, tx_bronze)

    print("🧹 [SILVER] Contrôles qualité et conversion en EUR...")
    fx_bronze = DeltaTable(fx_bronze_path).to_pandas(engine="datafusion")
    tx_bronze = DeltaTable(tx_bronze_path).to_pandas(engine="datafusion")
    silver_transactions = create_silver_transactions(
        tx_bronze.to_dict(orient="records"),
        fx_bronze.to_dict(orient="records"),
    )

    if silver_transactions.empty:
        raise RuntimeError(
            "Aucune transaction valide n'a de taux de change correspondant."
        )

    silver_path = "./lakehouse/silver/transactions_enriched"
    write_delta_table(silver_path, silver_transactions)

    print("🏆 [GOLD] Création du cube décisionnel par devise/pays...")
    silver_transactions = DeltaTable(silver_path).to_pandas(engine="datafusion")
    gold_kpis = create_gold_kpis(silver_transactions)
    write_delta_table("./lakehouse/gold/kpi_pays_devises", gold_kpis)

    print("\n📊 RÉSULTAT COUCHE GOLD (Prêt pour Superset / SQL) :")
    print(gold_kpis.to_string(index=False))


if __name__ == "__main__":
    main()
