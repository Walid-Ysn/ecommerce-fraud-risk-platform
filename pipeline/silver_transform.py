"""Couche Silver : typage, contrôles qualité, déduplication et conversion en EUR.

    python -m pipeline.silver_transform

Silver est reconstruite depuis tout Bronze : le résultat ne dépend pas du nombre
d'exécutions. Les lignes refusées vont en quarantaine avec leur motif.
Le chemin temps réel réutilise `transform` et `enrich` sur chaque micro-lot.
"""
import logging

import pandas as pd

from common import lake
from quality import rules

log = logging.getLogger("silver")
SILVER_COLUMNS = ["transaction_id", "customer_id_hash", "event_timestamp", "amount", "currency",
                  "country", "payment_method", "merchant_category", "source_system",
                  "schema_version", "is_fraud_simulated", "channel", "ingestion_timestamp"]


def transform(bronze: pd.DataFrame):
    """Bronze -> (valides, rejetées, candidat typé). Aucune ligne ne disparaît sans motif."""
    if bronze.empty:
        return pd.DataFrame(columns=SILVER_COLUMNS), pd.DataFrame(), pd.DataFrame()
    bronze = bronze.reset_index(drop=True)
    data = rules.typed(rules.parse(bronze["raw_payload"]))
    data["channel"] = bronze["channel"].astype(str)
    data["ingestion_timestamp"] = bronze["ingestion_timestamp"].astype(str)
    reasons = rules.rejection_reasons(data)

    # Déduplication : parmi les lignes valides, la première arrivée gagne.
    order = data.sort_values("ingestion_timestamp", kind="stable").index
    valid_ids = data.loc[order].loc[reasons.loc[order] == "", "transaction_id"]
    duplicated = valid_ids.duplicated()
    reasons.loc[duplicated[duplicated].index] = "doublon_transaction_id"

    bad = reasons != ""
    rejected = bronze.loc[bad, ["event_key", "raw_payload", "channel", "ingestion_timestamp"]].copy()
    rejected["rejection_reason"] = reasons[bad]

    clean = data.loc[~bad, SILVER_COLUMNS].copy()
    clean["schema_version"] = clean["schema_version"].astype("int64")
    clean["is_fraud_simulated"] = clean["is_fraud_simulated"].astype("Int64")
    return clean.reset_index(drop=True), rejected.reset_index(drop=True), data


def rates_to_silver(raw: pd.DataFrame) -> pd.DataFrame:
    """Un taux par date et devise (le dernier ingéré)."""
    if raw.empty:
        raise RuntimeError("Aucun taux de change : lancer pipeline.bronze_ingestion --source rates")
    frame = raw.sort_values("ingestion_ts").drop_duplicates(
        ["rate_date", "target_currency"], keep="last")
    return frame[["rate_date", "base_currency", "target_currency", "exchange_rate",
                  "source", "ingestion_ts"]].reset_index(drop=True)


def enrich(clean: pd.DataFrame, rates: pd.DataFrame) -> pd.DataFrame:
    """Ajoute le taux publié à la date de l'événement, à défaut le premier disponible."""
    if clean.empty:
        return clean.assign(exchange_rate=[], rate_date=[], rate_source=[], amount_eur=[])
    left = clean.copy()
    left["_day"] = left["event_timestamp"].dt.tz_localize(None).dt.normalize().astype("datetime64[ns]")
    right = rates.rename(columns={"target_currency": "currency", "source": "rate_source"})
    right = right[["rate_date", "currency", "exchange_rate", "rate_source"]].copy()
    right["_day"] = pd.to_datetime(right["rate_date"]).astype("datetime64[ns]")
    right = right.sort_values("_day")
    merged = pd.merge_asof(left.sort_values("_day", kind="stable"), right,
                           on="_day", by="currency", direction="backward")
    missing = merged["exchange_rate"].isna()
    if missing.any():
        first = right.drop_duplicates("currency").set_index("currency")
        for column in ("exchange_rate", "rate_date", "rate_source"):
            merged.loc[missing, column] = merged.loc[missing, "currency"].map(first[column])
    if merged["exchange_rate"].isna().any():
        raise ValueError("Taux de change manquant pour au moins une devise")
    merged["amount_eur"] = (merged["amount"] / merged["exchange_rate"].astype(float)).round(2)
    return merged.drop(columns="_day").reset_index(drop=True)


def bronze_all() -> pd.DataFrame:
    columns = ["event_key", "raw_payload", "channel", "ingestion_timestamp"]
    frames = [lake.read(t, columns=columns)
              for t in ("bronze.batch_history_raw", "bronze.transactions_raw")]
    frames = [f for f in frames if not f.empty]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()


def run() -> dict:
    from quality.expectations import validate as gx_validate

    with lake.lake_lock():
        bronze = bronze_all()
        if bronze.empty:
            raise RuntimeError("Bronze est vide : lancer pipeline.bronze_ingestion")
        clean, rejected, candidate = transform(bronze)
        rates = rates_to_silver(lake.read("bronze.exchange_rates_raw"))

        # Porte d'entrée : on valide avant d'écrire.
        reports = [gx_validate.validate(candidate, "avant_nettoyage"),
                   gx_validate.validate(clean, "entree_silver")]
        gx_validate.write_report(reports)
        if not reports[1]["success"]:
            raise RuntimeError("Le lot ne respecte pas les attentes qualité : Silver inchangée")

        lake.overwrite("silver.exchange_rates", rates)
        lake.overwrite("silver.transactions_clean", clean)
        lake.overwrite("silver.transactions_enriched", enrich(clean, rates))
        lake.overwrite("silver.transactions_rejected", rejected)
    summary = {"bronze": len(bronze), "silver": len(clean), "rejected": len(rejected)}
    log.info("Silver : %s", summary)
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()
