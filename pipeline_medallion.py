import argparse
import logging
from decimal import Decimal, ROUND_HALF_UP

from deltalake import write_deltalake
import pandas as pd
import pyarrow as pa


def build_argument_parser():
    parser = argparse.ArgumentParser(
        description="Exécute le pipeline Lakehouse Bronze, Silver, Gold et ML."
    )
    parser.add_argument(
        "--demo-approximate-rates",
        action="store_true",
        help=(
            "autorise explicitement des taux locaux approximatifs uniquement "
            "pour une démonstration hors réseau"
        ),
    )
    return parser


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
    write_deltalake(path, pa.Table.from_pandas(dataframe, preserve_index=False),
                    mode="overwrite", schema_mode="overwrite")


def main(argv=None):
    """Chaîne batch complète : Bronze -> Silver -> Gold -> modèle -> scores -> cube."""
    args = build_argument_parser().parse_args(argv)
    from common import config, lake
    from ml import train_model
    from ml.features import current_model_info
    from pipeline import bronze_ingestion, cube, gold_features, scoring, silver_transform

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    log = logging.getLogger("medallion")

    bronze_ingestion.ingest_rates(
        demo_approximate_rates=args.demo_approximate_rates
    )
    if not config.history_csv().exists():
        from ingestion import generate_history
        generate_history.main(["--output", str(config.history_csv())])
    bronze_ingestion.ingest_history()
    try:
        bronze_ingestion.ingest_kafka()
    except Exception as error:      # Kafka arrêté : l'historique suffit pour le batch
        log.warning("Flux Kafka non lu (%s)", error)

    silver_transform.run()
    gold_features.run()
    if current_model_info() is None:
        train_model.train()
    scoring.run()
    cube.run()

    kpi = lake.read("gold.kpi_transactions")
    log.info("Gold prêt : %d transactions, %.0f EUR, %d alertes",
             kpi["tx_count"].sum(), kpi["amount_eur"].sum(), kpi["suspect_count"].sum())


if __name__ == "__main__":
    main()
