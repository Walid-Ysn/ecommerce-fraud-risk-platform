"""Affiche un résumé des résultats M2 (tables, qualité, modèle, réconciliation)."""
from common import config, lake

TABLES = ["bronze.batch_history_raw", "bronze.transactions_raw", "bronze.exchange_rates_raw",
          "silver.transactions_clean", "silver.transactions_enriched", "silver.transactions_rejected",
          "silver.exchange_rates", "gold.transaction_features", "gold.kpi_transactions",
          "gold.customer_risk_features", "gold.cube_transactions", "gold.fraud_scoring",
          "gold.reconciliation"]


def main():
    print("\n=== Tables Delta ===")
    for table in TABLES:
        print(f"{table:34s} {len(lake.read(table)):>8d} lignes")
    scores = lake.read("gold.fraud_scoring", columns=["scored_by_speed", "is_suspect"])
    if not scores.empty:
        print(f"\nScorées par le chemin temps réel : {int(scores['scored_by_speed'].sum())}")
        print(f"Transactions suspectes : {int(scores['is_suspect'].sum())}")
    reconciliation = lake.read("gold.reconciliation")
    if not reconciliation.empty:
        print("\n=== Réconciliation (5 derniers jours) ===")
        print(reconciliation.sort_values("day").tail(5).to_string(index=False))
    model = config.reports_dir() / "model_report.md"
    if model.exists():
        print("\n" + model.read_text(encoding="utf-8"))


if __name__ == "__main__":
    main()
