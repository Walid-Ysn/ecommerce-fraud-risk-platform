"""Passage pandas -> Spark et application du modèle publié."""
import json

import pandas as pd
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

from common import config
from pipeline.gold_features import CATEGORICAL_FEATURES, NUMERIC_FEATURES


def to_spark(spark, df: pd.DataFrame, label: bool = False):
    columns = ["transaction_id"] + NUMERIC_FEATURES + CATEGORICAL_FEATURES
    data = df[columns].copy()
    data[NUMERIC_FEATURES] = data[NUMERIC_FEATURES].astype(float)
    data[CATEGORICAL_FEATURES] = data[CATEGORICAL_FEATURES].astype(str)
    if label:
        data["label"] = df["is_fraud_simulated"].astype(float).to_numpy()
    return spark.createDataFrame(data)


def current_model_info() -> dict | None:
    path = config.model_dir() / "current.json"
    return json.loads(path.read_text()) if path.exists() else None


def load_model(info: dict) -> PipelineModel:
    return PipelineModel.load(str(config.model_dir() / info["path"]))


def predict(spark, model: PipelineModel, df: pd.DataFrame) -> pd.DataFrame:
    """Probabilité de fraude par transaction_id."""
    out = model.transform(to_spark(spark, df))
    return out.select("transaction_id", vector_to_array("probability")[1].alias("score")).toPandas()


def decide(scored: pd.DataFrame, info: dict) -> pd.DataFrame:
    threshold = float(info["threshold"])
    scored = scored.copy()
    scored["is_suspect"] = scored["score"] >= threshold
    scored["risk_level"] = "faible"
    scored.loc[scored["score"] >= threshold / 2, "risk_level"] = "moyen"
    scored.loc[scored["score"] >= threshold, "risk_level"] = "élevé"
    scored["model_version"] = info["version"]
    scored["threshold"] = threshold
    return scored
