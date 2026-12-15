"""Entraînement Spark MLlib : régression logistique, forêt aléatoire, GBT.

    python -m ml.train_model

Le modèle est choisi sur la VALIDATION ; le test ne sert qu'à l'estimation finale.
reports/model_report.json contient paramètres, version des données, métriques et
chemin de l'artefact : c'est ce que M3 peut enregistrer dans MLflow.
"""
import json
import logging
import shutil
import time

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from common import config, lake
from ml import evaluate_model, metrics
from ml.features import predict, to_spark
from ml.spark import get_spark
from pipeline.gold_features import CATEGORICAL_FEATURES, NUMERIC_FEATURES

log = logging.getLogger("train")
SEED = 42


def candidates() -> dict:
    return {
        "logistic_regression": (
            LogisticRegression(featuresCol="features", weightCol="weight", maxIter=50, regParam=0.01),
            {"maxIter": 50, "regParam": 0.01}),
        "random_forest": (
            RandomForestClassifier(featuresCol="features", weightCol="weight", numTrees=60,
                                   maxDepth=8, seed=SEED),
            {"numTrees": 60, "maxDepth": 8}),
        "gbt": (
            GBTClassifier(featuresCol="features", weightCol="weight", maxIter=25, maxDepth=4, seed=SEED),
            {"maxIter": 25, "maxDepth": 4}),
    }


def build_pipeline(classifier) -> Pipeline:
    indexers = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep")
                for c in CATEGORICAL_FEATURES]
    encoder = OneHotEncoder(inputCols=[f"{c}_idx" for c in CATEGORICAL_FEATURES],
                            outputCols=[f"{c}_ohe" for c in CATEGORICAL_FEATURES])
    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + [f"{c}_ohe" for c in CATEGORICAL_FEATURES], outputCol="raw_features")
    scaler = StandardScaler(inputCol="raw_features", outputCol="features", withStd=True, withMean=False)
    return Pipeline(stages=indexers + [encoder, assembler, scaler, classifier])


def training_frame(features):
    """Historique batch étiqueté seulement : le flux de démonstration est accéléré,
    il fausserait les variables de fréquence et le jeu de test temporel."""
    return features[features["is_fraud_simulated"].notna() & (features["channel"] == "batch")]


def train() -> dict:
    data = training_frame(lake.read("gold.transaction_features"))
    if len(data) < 1000 or data["is_fraud_simulated"].sum() < 30:
        raise RuntimeError(f"Données étiquetées insuffisantes ({len(data)} lignes)")
    data_version = lake.version("gold.transaction_features")
    train_df, valid_df, test_df = evaluate_model.temporal_split(data)
    y_valid = valid_df["is_fraud_simulated"].astype(int).to_numpy()
    y_test = test_df["is_fraud_simulated"].astype(int).to_numpy()

    spark = get_spark("train")
    rate = float(train_df["is_fraud_simulated"].mean())
    # Fraude rare : les deux classes reçoivent le même poids total.
    weighted = to_spark(spark, train_df, label=True).withColumn(
        "weight", F.when(F.col("label") == 1, 0.5 / rate).otherwise(0.5 / (1 - rate))).cache()

    results, fitted = {}, {}
    for name, (classifier, params) in candidates().items():
        started = time.time()
        model = build_pipeline(classifier).fit(weighted)
        scores = {}
        for part, frame in (("valid", valid_df), ("test", test_df)):
            predicted = predict(spark, model, frame).set_index("transaction_id")
            scores[part] = predicted.loc[frame["transaction_id"], "score"].to_numpy()
        threshold = metrics.best_threshold(y_valid, scores["valid"])
        results[name] = {
            "params": params, "training_seconds": round(time.time() - started, 1),
            "valid": metrics.all_metrics(y_valid, scores["valid"], threshold),
            "test": metrics.all_metrics(y_test, scores["test"], threshold)}
        fitted[name] = model
        log.info("%s : PR-AUC validation=%.3f test=%.3f", name,
                 results[name]["valid"]["pr_auc"], results[name]["test"]["pr_auc"])

    best = max(results, key=lambda n: results[n]["valid"]["pr_auc"])
    version = time.strftime("v%Y%m%d-%H%M%S", time.gmtime())
    path = f"{version}-{best}"
    config.model_dir().mkdir(parents=True, exist_ok=True)
    fitted[best].write().overwrite().save(str(config.model_dir() / path))

    baselines = evaluate_model.baselines(valid_df, test_df)
    summary = {
        "version": version, "best": best, "artifact": path,
        "threshold": results[best]["valid"]["threshold"],
        "rows": {"train": len(train_df), "valid": len(valid_df), "test": len(test_df)},
        "test_fraud_rate": float(y_test.mean()), "data_delta_version": data_version,
        "split": "temporel 70/15/15", "features": NUMERIC_FEATURES + CATEGORICAL_FEATURES,
        "candidates": results,
        "test": {**baselines, **{n: r["test"] for n, r in results.items()}}}
    evaluate_model.write_report(summary)

    info = {"version": version, "path": path, "name": best, "threshold": summary["threshold"]}
    temporary = config.model_dir() / "current.tmp"
    temporary.write_text(json.dumps(info))
    temporary.replace(config.model_dir() / "current.json")     # publication atomique
    for old in config.model_dir().glob("v*"):
        if old.is_dir() and old.name != path:
            shutil.rmtree(old, ignore_errors=True)
    log.info("Modèle publié : %s (%s)", best, version)
    return summary


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    train()
