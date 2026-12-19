"""Enregistre le dernier entraînement dans MLflow.

    python -m mlops.log_mlflow

Lit reports/model_report.json produit par ml.train_model (partie M2), sans modifier
l'entraînement : paramètres, version des données, métriques, artefact du modèle et
version dans le registre. Relancer la commande ne crée pas de doublon.
"""
import hashlib
import json
import logging
import os

from mlflow.exceptions import MlflowException
from mlflow.tracking import MlflowClient

from common import config

log = logging.getLogger("mlflow-log")
EXPERIMENT = "fraude-transactions"
REGISTERED = "fraude_transactions"
METRICS = ("precision", "recall", "f1", "pr_auc", "roc_auc", "tp", "fp", "fn")


def file_sha256(path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for block in iter(lambda: handle.read(1 << 20), b""):
            digest.update(block)
    return digest.hexdigest()


def parent_params(report: dict) -> dict:
    params = {"model_version": report["version"], "best_model": report["best"],
              "threshold": round(report["threshold"], 6), "split": report["split"],
              "data_table": "gold.transaction_features",
              "data_delta_version": report["data_delta_version"],
              "features": ",".join(report["features"]),
              **{f"rows_{k}": v for k, v in report["rows"].items()}}
    history = config.history_csv()
    if history.exists():
        params["history_file"] = history.name
        params["history_sha256"] = file_sha256(history)[:16]
    return params


def _log_metrics(client, run_id, prefix, values):
    for name in METRICS:
        if name in values:
            client.log_metric(run_id, f"{prefix}_{name}", float(values[name]))


def log_report(client: MlflowClient, report: dict) -> str:
    experiment = client.get_experiment_by_name(EXPERIMENT)
    experiment_id = experiment.experiment_id if experiment else client.create_experiment(EXPERIMENT)
    existing = client.search_runs(
        [experiment_id], f"tags.model_version = '{report['version']}' and attributes.status = 'FINISHED'")
    if existing:
        log.info("Version %s déjà enregistrée", report["version"])
        return existing[0].info.run_id

    parent = client.create_run(experiment_id, run_name=f"entrainement-{report['version']}",
                               tags={"model_version": report["version"]})
    run_id = parent.info.run_id
    for key, value in parent_params(report).items():
        client.log_param(run_id, key, value)
    best = report["candidates"][report["best"]]
    _log_metrics(client, run_id, "valid", best["valid"])
    _log_metrics(client, run_id, "test", best["test"])
    for name, values in report["test"].items():
        if name.startswith("baseline_"):
            _log_metrics(client, run_id, name, values)

    for name, result in report["candidates"].items():
        child = client.create_run(experiment_id, run_name=name, tags={
            "mlflow.parentRunId": run_id, "candidate": name})
        for key, value in result["params"].items():
            client.log_param(child.info.run_id, key, value)
        client.log_metric(child.info.run_id, "training_seconds", result["training_seconds"])
        _log_metrics(client, child.info.run_id, "valid", result["valid"])
        _log_metrics(client, child.info.run_id, "test", result["test"])
        client.set_terminated(child.info.run_id)

    client.log_artifacts(run_id, str(config.model_dir() / report["artifact"]), "model")
    for name in ("model_report.json", "model_report.md", "quality_report.md"):
        path = config.reports_dir() / name
        if path.exists():
            client.log_artifact(run_id, str(path), "reports")

    try:
        client.create_registered_model(REGISTERED, description="Modèle Spark MLlib de détection de fraude")
    except MlflowException:
        pass                                            # déjà créé
    version = client.create_model_version(
        REGISTERED, source=f"{parent.info.artifact_uri}/model", run_id=run_id)
    client.set_registered_model_alias(REGISTERED, "production", version.version)
    client.set_terminated(run_id)
    log.info("MLflow : run %s, %s version %s", run_id, REGISTERED, version.version)
    return run_id


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    uri = os.getenv("MLFLOW_TRACKING_URI")
    if not uri:
        raise RuntimeError("MLFLOW_TRACKING_URI n'est pas défini")
    path = config.reports_dir() / "model_report.json"
    if not path.exists():
        raise RuntimeError("Aucun rapport de modèle : lancer ml.train_model")
    log_report(MlflowClient(uri), json.loads(path.read_text(encoding="utf-8")))


if __name__ == "__main__":
    main()
