"""Métriques de la plateforme pour Prometheus puis Grafana (port 9108).

    python -m monitoring.exporter

Disponibilité des composants, débit et retard Kafka, fraîcheur et volume des tables,
rejets qualité, état des DAG Airflow et métriques du modèle publié.
Chaque mesure est indépendante : un composant en panne n'empêche pas les autres.
"""
import base64
import json
import logging
import os
import socket
import time
import urllib.request

import pandas as pd
from deltalake import DeltaTable
from prometheus_client import Counter, Gauge, start_http_server

from common import config, lake
from governance.catalog import definition, last_write_ms

log = logging.getLogger("exporter")

UP = Gauge("platform_component_up", "1 si le composant répond", ["component"])
END_OFFSET = Gauge("kafka_topic_end_offset", "Messages publiés par partition", ["topic", "partition"])
LAG = Gauge("kafka_consumer_lag", "Messages pas encore traités", ["consumer"])
ROWS = Gauge("lakehouse_table_rows", "Lignes par table Delta", ["table"])
AGE = Gauge("lakehouse_table_age_seconds", "Secondes depuis la dernière écriture", ["table"])
REJECTED = Gauge("quality_rejected_rows", "Lignes en quarantaine par motif", ["reason"])
SPEED_SCORED = Gauge("fraud_speed_scored_transactions", "Transactions scorées en temps réel")
SUSPECTS = Gauge("fraud_suspect_transactions", "Transactions jugées suspectes")
SPEED_AGE = Gauge("speed_last_batch_age_seconds", "Secondes depuis le dernier micro-lot terminé")
DAG_SUCCESS = Gauge("airflow_dag_last_run_success", "1 = dernier run réussi, 0 = échec", ["dag"])
DAG_DURATION = Gauge("airflow_dag_last_run_seconds", "Durée du dernier run terminé", ["dag"])
FAILED_RUNS = Gauge("airflow_dag_failed_runs", "Runs en échec parmi les 25 derniers", ["dag"])
MODEL = Gauge("model_test_metric", "Métrique du modèle publié sur le test", ["metric"])
ERRORS = Counter("exporter_errors", "Mesures qui ont échoué", ["probe"])

COMPONENTS = {"kafka": os.getenv("KAFKA_BOOTSTRAP", "kafka:29092"),
              "kafka_connect": "http://kafka-connect:8083/connectors",
              "airflow": "http://airflow-webserver:8080/health",
              "mlflow": "http://mlflow:5000/health",
              "superset": "http://superset:8088/health",
              "postgres": "postgres:5432"}


def reachable(target: str) -> bool:
    try:
        if target.startswith("http"):
            with urllib.request.urlopen(target, timeout=3) as response:
                return response.status == 200
        host, port = target.rsplit(":", 1)
        with socket.create_connection((host, int(port)), timeout=3):
            return True
    except (OSError, ValueError):
        return False


def probe_components():
    for name, target in COMPONENTS.items():
        UP.labels(name).set(reachable(target))


def speed_checkpoint(root=None):
    """(offsets validés par partition, date) du dernier micro-lot Spark terminé."""
    root = root or config.lake_dir() / "_checkpoints" / "speed"
    commits = sorted((p for p in (root / "commits").glob("*") if p.name.isdigit()),
                     key=lambda p: int(p.name))
    if not commits:
        return None, None
    last = commits[-1]
    offsets = (root / "offsets" / last.name).read_text(encoding="utf-8").strip().splitlines()[-1]
    return ({int(k): int(v) for k, v in json.loads(offsets).get(config.KAFKA_TOPIC, {}).items()},
            last.stat().st_mtime)


def probe_kafka():
    from kafka import KafkaConsumer, TopicPartition

    consumer = KafkaConsumer(bootstrap_servers=config.KAFKA_BOOTSTRAP, group_id="bronze-ingestion",
                             enable_auto_commit=False)
    try:
        topic = config.KAFKA_TOPIC
        partitions = [TopicPartition(topic, p) for p in consumer.partitions_for_topic(topic) or []]
        end = consumer.end_offsets(partitions)
        for tp, offset in end.items():
            END_OFFSET.labels(topic, str(tp.partition)).set(offset)
        LAG.labels("batch").set(sum(end[tp] - (consumer.committed(tp) or 0) for tp in partitions))
        done, stamp = speed_checkpoint()
        if done is not None:
            LAG.labels("temps_reel").set(sum(max(end[tp] - done.get(tp.partition, 0), 0)
                                             for tp in partitions))
            SPEED_AGE.set(time.time() - stamp)
    finally:
        consumer.close()


def probe_lakehouse():
    for table in definition()["tables"]:
        if not lake.exists(table):
            continue
        delta = DeltaTable(lake.path(table))
        ROWS.labels(table).set(delta.to_pyarrow_dataset().count_rows())
        stamp = last_write_ms(delta)
        if stamp:
            AGE.labels(table).set(max(time.time() - stamp / 1000, 0))
    rejected = lake.read("silver.transactions_rejected", columns=["rejection_reason"])
    if not rejected.empty:
        REJECTED.clear()
        for reason, count in rejected["rejection_reason"].value_counts().items():
            REJECTED.labels(reason).set(int(count))
    scores = lake.read("gold.fraud_scoring", columns=["scored_by_speed", "is_suspect"])
    if not scores.empty:
        SPEED_SCORED.set(int(scores["scored_by_speed"].sum()))
        SUSPECTS.set(int(scores["is_suspect"].sum()))


def airflow_runs(dag_id: str) -> list:
    base = os.getenv("AIRFLOW_URL", "http://airflow-webserver:8080")
    token = base64.b64encode(
        f"{os.environ['AIRFLOW_VIEWER_USER']}:{os.environ['AIRFLOW_VIEWER_PASSWORD']}".encode()).decode()
    request = urllib.request.Request(
        f"{base}/api/v1/dags/{dag_id}/dagRuns?order_by=-execution_date&limit=25",
        headers={"Authorization": f"Basic {token}"})
    with urllib.request.urlopen(request, timeout=10) as response:
        return json.load(response)["dag_runs"]


def probe_airflow():
    for dag_id in ("fraud_pipeline", "gouvernance_retention", "gouvernance_effacement"):
        runs = airflow_runs(dag_id)
        finished = [r for r in runs if r["state"] in ("success", "failed")]
        FAILED_RUNS.labels(dag_id).set(sum(r["state"] == "failed" for r in runs))
        if finished:
            last = finished[0]
            DAG_SUCCESS.labels(dag_id).set(last["state"] == "success")
            DAG_DURATION.labels(dag_id).set(
                (pd.Timestamp(last["end_date"]) - pd.Timestamp(last["start_date"])).total_seconds())


def probe_model():
    path = config.reports_dir() / "model_report.json"
    if not path.exists():
        return
    report = json.loads(path.read_text(encoding="utf-8"))
    best = report["candidates"][report["best"]]["test"]
    for name in ("precision", "recall", "f1", "pr_auc", "roc_auc"):
        MODEL.labels(name).set(best[name])


def collect():
    for probe in (probe_components, probe_kafka, probe_lakehouse, probe_airflow, probe_model):
        try:
            probe()
        except Exception as error:                      # la mesure suivante doit continuer
            ERRORS.labels(probe.__name__).inc()
            log.warning("%s : %s", probe.__name__, error)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)
    start_http_server(int(os.getenv("EXPORTER_PORT", "9108")))
    while True:
        collect()
        time.sleep(int(os.getenv("EXPORTER_INTERVAL", "15")))


if __name__ == "__main__":
    main()
