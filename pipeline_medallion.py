from datetime import datetime, timezone
from decimal import Decimal, ROUND_HALF_UP
import json

from deltalake import DeltaTable, write_deltalake
from kafka import KafkaConsumer
import pandas as pd
import requests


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


def main():
    print("\n📥 [BRONZE] Appel API Frankfurter...")
    response = requests.get(
        "https://api.frankfurter.dev/v1/latest", timeout=15
    )
    response.raise_for_status()
    fx_json = response.json()

    ingestion_ts = datetime.now(timezone.utc).isoformat()
    fx_rows = [
        {
            "rate_date": fx_json["date"],
            "base_currency": fx_json["base"],
            "target_currency": currency,
            "exchange_rate": float(rate),
            "ingestion_ts": ingestion_ts,
            "source": "api.frankfurter.dev",
        }
        for currency, rate in fx_json["rates"].items()
    ]
    fx_rows.append(
        {
            "rate_date": fx_json["date"],
            "base_currency": "EUR",
            "target_currency": "EUR",
            "exchange_rate": 1.0,
            "ingestion_ts": ingestion_ts,
            "source": "api.frankfurter.dev",
        }
    )

    fx_bronze_path = "./lakehouse/bronze/exchange_rates"
    write_delta_table(fx_bronze_path, pd.DataFrame(fx_rows))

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
