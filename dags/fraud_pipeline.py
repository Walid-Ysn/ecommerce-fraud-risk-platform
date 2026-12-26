"""DAG principal : ingestion -> qualité -> Gold -> modèle -> MLflow -> restitution.

Chaque tâche appelle le même module que l'on peut lancer à la main. Les tâches
tournent avec le Python du projet (/usr/local/bin/python), pas celui d'Airflow.
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

PYTHON = "/usr/local/bin/python"
APP = "/app"

with DAG(
    dag_id="fraud_pipeline",
    description="Chaîne batch de détection de fraude (Bronze, Silver, Gold, ML, restitution)",
    schedule="0 2 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=1),
                  "execution_timeout": timedelta(minutes=30)},
    tags=["fraude", "batch"],
) as dag:

    def step(task_id: str, command: str) -> BashOperator:
        return BashOperator(task_id=task_id, cwd=APP, bash_command=f"{PYTHON} {command}",
                            append_env=True)

    history = BashOperator(
        task_id="preparer_historique", cwd=APP, append_env=True,
        bash_command=f'test -f "$HISTORY_CSV" || {PYTHON} -m ingestion.generate_history --output "$HISTORY_CSV"')
    # Taux approximatifs seulement si on le demande explicitement (démonstration hors réseau).
    rates = step("ingerer_taux", "-m pipeline.bronze_ingestion --source rates "
                                 "${DEMO_APPROXIMATE_RATES:+--demo-approximate-rates}")
    load_history = step("ingerer_historique", "-m pipeline.bronze_ingestion --source history")
    kafka = step("ingerer_kafka", "-m pipeline.bronze_ingestion --source kafka")
    erasures = step("appliquer_effacements", "-m governance.erase --apply")
    silver = step("qualite_et_silver", "-m pipeline.silver_transform")
    gold = step("tables_gold", "-m pipeline.gold_features")
    cube = step("cube_spark_sql", "-m pipeline.cube")
    train = step("entrainer_modele", "-m ml.train_model")
    tracking = step("suivi_mlflow", "-m mlops.log_mlflow")
    scoring = step("scorer_batch", "-m pipeline.scoring")
    publish = step("publier_restitution", "-m serving.publish")
    catalog = step("mettre_a_jour_catalogue", "-m governance.catalog")

    history >> load_history
    [rates, load_history, kafka] >> erasures >> silver >> gold >> cube >> train
    train >> tracking
    train >> scoring >> publish >> catalog
