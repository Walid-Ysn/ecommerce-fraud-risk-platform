"""Vérifie la plateforme complète après son démarrage.

    docker compose --profile full --profile verif run --rm verification

Attend le premier run du DAG, puis contrôle MLflow, la base de restitution et ses
droits, Superset, Prometheus et Grafana. Code de sortie 1 si un contrôle échoue.
"""
import base64
import json
import os
import sys
import time
import urllib.request

from sqlalchemy import create_engine, text

RESULTS = []


def check(label, ok, detail=""):
    RESULTS.append(bool(ok))
    print(f"[{'OK' if ok else 'KO'}] {label}{' : ' + str(detail) if detail else ''}", flush=True)


def call(url, user=None, password=None, data=None, headers=None):
    request = urllib.request.Request(url, headers=dict(headers or {}))
    if user:
        token = base64.b64encode(f"{user}:{password}".encode()).decode()
        request.add_header("Authorization", f"Basic {token}")
    if data is not None:
        request.data = json.dumps(data).encode()
        request.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(request, timeout=20) as response:
        body = response.read().decode()
    try:
        return json.loads(body)
    except ValueError:
        return body


def wait(label, probe, minutes):
    deadline, last = time.time() + minutes * 60, None
    while time.time() < deadline:
        try:
            value = probe()
            if value:
                return value
        except Exception as error:
            last = error
        time.sleep(10)
    print(f"Délai dépassé pour {label} : {last}")
    return None


def airflow(path):
    return call(f"http://airflow-webserver:8080/api/v1/{path}", "analyste",
                os.environ["AIRFLOW_VIEWER_PASSWORD"])


def dag_finished():
    runs = airflow("dags/fraud_pipeline/dagRuns?order_by=-execution_date&limit=1")["dag_runs"]
    return runs[0] if runs and runs[0]["state"] in ("success", "failed") else None


def check_airflow():
    print("Attente du premier run du DAG (10 à 20 minutes au premier démarrage)...", flush=True)
    run = wait("le DAG fraud_pipeline", dag_finished, 40)
    check("DAG Airflow fraud_pipeline", run and run["state"] == "success", run and run["state"])
    if run:
        tasks = airflow(f"dags/fraud_pipeline/dagRuns/{run['dag_run_id']}/taskInstances")["task_instances"]
        bad = [t["task_id"] for t in tasks if t["state"] != "success"]
        check("Tâches du DAG", not bad, f"{len(tasks) - len(bad)}/{len(tasks)} réussies {bad or ''}")


def check_mlflow():
    base = os.environ["MLFLOW_TRACKING_URI"] + "/api/2.0/mlflow"
    experiment = call(f"{base}/experiments/get-by-name?experiment_name=fraude-transactions")["experiment"]
    runs = call(f"{base}/runs/search", data={"experiment_ids": [experiment["experiment_id"]]})["runs"]
    check("MLflow : expérience et runs", len(runs) >= 4, f"{len(runs)} runs")
    parents = [r for r in runs if not any(t["key"] == "mlflow.parentRunId" for t in r["data"]["tags"])]
    listing = call(f"{base}/artifacts/list?run_id={parents[0]['info']['run_id']}")
    names = [f["path"] for f in listing.get("files", [])]
    check("MLflow : artefact du modèle", "model" in names, names)


def check_mart():
    engine = create_engine(os.environ["BI_DB_URL"])
    with engine.connect() as connection:
        for table in ("kpi_transactions", "customer_risk", "fraud_scoring", "reconciliation",
                      "catalog_tables", "quality_results"):
            count = connection.execute(text(f"SELECT count(*) FROM mart.{table}")).scalar()
            check(f"Restitution mart.{table}", count > 0, f"{count} lignes")
    try:
        with engine.begin() as connection:
            connection.execute(text("DELETE FROM mart.kpi_transactions"))
        check("Accès : le rôle de lecture ne peut pas écrire", False)
    except Exception:
        check("Accès : le rôle de lecture ne peut pas écrire", True)


def check_superset():
    def login():
        return call("http://superset:8088/api/v1/security/login", data={
            "username": "analyste", "password": os.environ["SUPERSET_VIEWER_PASSWORD"],
            "provider": "db", "refresh": True}).get("access_token")

    def charts():
        headers = {"Authorization": f"Bearer {login()}"}
        found = call("http://superset:8088/api/v1/dashboard/fraude/charts", headers=headers)["result"]
        return found or None

    found = wait("le tableau de bord Superset", charts, 15)
    check("Superset : tableau de bord visible par l'analyste", found, f"{len(found or [])} graphiques")


def check_monitoring():
    def prometheus(query):
        return call(f"http://prometheus:9090/api/v1/query?query={query}")["data"]["result"]

    def all_up():
        result = prometheus("platform_component_up")
        return result if result and all(r["value"][1] == "1" for r in result) else None

    result = wait("les composants", all_up, 5) or prometheus("platform_component_up")
    down = [r["metric"]["component"] for r in result if r["value"][1] != "1"]
    check("Prometheus : composants disponibles", result and not down, down or f"{len(result)} en ligne")
    for label, query in (("retard Kafka", "kafka_consumer_lag"),
                         ("état des DAG", "airflow_dag_last_run_success"),
                         ("scoring temps réel", "fraud_speed_scored_transactions>0")):
        check(f"Prometheus : {label}", wait(label, lambda q=query: prometheus(q), 4))
    password = os.environ["GRAFANA_ADMIN_PASSWORD"]
    dashboard = call("http://grafana:3000/api/dashboards/uid/monitoring-fraude", "admin", password)
    check("Grafana : tableau de monitoring", dashboard["dashboard"]["panels"],
          f"{len(dashboard['dashboard']['panels'])} panneaux")
    answer = call("http://grafana:3000/api/ds/query", "admin", password, data={
        "from": "now-5m", "to": "now", "queries": [{
            "refId": "A", "datasource": {"uid": "prometheus"}, "expr": "platform_component_up",
            "instant": True}]})
    check("Grafana : lecture des métriques", answer["results"]["A"].get("frames"))


def main():
    for step in (check_airflow, check_mlflow, check_mart, check_superset, check_monitoring):
        try:
            step()
        except Exception as error:
            check(step.__name__, False, error)
    print(f"\n{sum(RESULTS)}/{len(RESULTS)} contrôles réussis")
    sys.exit(0 if RESULTS and all(RESULTS) else 1)


if __name__ == "__main__":
    main()
