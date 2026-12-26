"""Scoring batch avec le modèle publié, tables métier et réconciliation speed/batch.

    python -m pipeline.scoring
"""
import logging

import pandas as pd

from common import lake
from ml.features import current_model_info, decide, load_model, predict
from ml.spark import get_spark
from pipeline import gold_features

log = logging.getLogger("scoring")
SCORE_COLUMNS = ["transaction_id", "customer_id_hash", "event_timestamp", "amount_eur", "country",
                 "merchant_category", "score", "is_suspect", "risk_level", "model_version",
                 "threshold", "speed_score", "speed_model_version", "scored_by_speed", "scored_at"]


def typed_scores(df: pd.DataFrame) -> pd.DataFrame:
    """Types stables : le batch et le temps réel écrivent le même schéma."""
    df = df.copy()
    df["speed_score"] = df["speed_score"].astype("float64")
    df["speed_model_version"] = df["speed_model_version"].astype("string")
    df["scored_by_speed"] = df["scored_by_speed"].astype(bool)
    return df[SCORE_COLUMNS]


def reconcile(features: pd.DataFrame, scores: pd.DataFrame) -> pd.DataFrame:
    """Par jour : ce que Silver contient face à ce que chaque chemin a scoré."""
    df = features[["transaction_id", "event_timestamp", "channel"]].merge(
        scores[["transaction_id", "score", "speed_score", "speed_model_version",
                "model_version", "scored_by_speed"]], on="transaction_id", how="left")
    df["day"] = df["event_timestamp"].dt.strftime("%Y-%m-%d")
    df["stream"] = (df["channel"] == "stream").astype(int)
    df["batch_scored"] = df["score"].notna().astype(int)
    df["speed_scored"] = df["scored_by_speed"].fillna(False).astype(int)
    same = df["speed_model_version"].fillna("") == df["model_version"].fillna("-")
    df["gap"] = (df["score"] - df["speed_score"]).abs().where(same)
    out = df.groupby("day", as_index=False).agg(
        silver_total=("transaction_id", "count"), from_stream=("stream", "sum"),
        scored_batch=("batch_scored", "sum"), scored_speed=("speed_scored", "sum"),
        mean_abs_score_gap=("gap", "mean"))
    out["missing_in_batch"] = out["silver_total"] - out["scored_batch"]
    out["mean_abs_score_gap"] = out["mean_abs_score_gap"].astype("float64")
    return out


def run() -> int:
    info = current_model_info()
    if info is None:
        raise RuntimeError("Aucun modèle publié : lancer ml.train_model")
    spark = get_spark("batch-scoring")
    model = load_model(info)
    with lake.lake_lock():
        features = lake.read("gold.transaction_features")
        old = lake.read("gold.fraud_scoring")
        scored = decide(predict(spark, model, features), info)
        scored = scored.merge(features[["transaction_id", "customer_id_hash", "event_timestamp",
                                        "amount_eur", "country", "merchant_category"]],
                              on="transaction_id")
        speed = ["transaction_id", "speed_score", "speed_model_version", "scored_by_speed"]
        if old.empty:
            scored = scored.assign(speed_score=float("nan"), speed_model_version=None,
                                   scored_by_speed=False)
        else:
            scored = scored.merge(old[speed], on="transaction_id", how="left")
            scored["scored_by_speed"] = scored["scored_by_speed"].fillna(False)
        scored["scored_at"] = lake.utcnow()
        scored = typed_scores(scored)
        lake.overwrite("gold.fraud_scoring", scored)
        gold_features.publish_business_tables(features, scored)
        lake.overwrite("gold.reconciliation", reconcile(features, scored))
    log.info("Scoring batch : %d transactions, %d suspectes",
             len(scored), int(scored["is_suspect"].sum()))
    return len(scored)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()
