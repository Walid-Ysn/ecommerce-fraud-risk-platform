"""DAG de gouvernance : rétention quotidienne et effacement à la demande."""
from datetime import datetime

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.bash import BashOperator

PYTHON = "/usr/local/bin/python"

with DAG(dag_id="gouvernance_retention", schedule="30 3 * * *", start_date=datetime(2026, 1, 1),
         catchup=False, is_paused_upon_creation=False, tags=["rgpd"],
         description="Supprime les données brutes plus anciennes que RETENTION_DAYS") as retention_dag:
    BashOperator(task_id="purger_donnees_brutes", cwd="/app", append_env=True,
                 bash_command=f"{PYTHON} -m governance.retention")

with DAG(dag_id="gouvernance_effacement", schedule=None, start_date=datetime(2026, 1, 1),
         catchup=False, is_paused_upon_creation=False, tags=["rgpd"],
         description="Droit à l'effacement d'un client (lancement manuel)",
         params={"customer_id_hash": Param("", type="string", pattern="^[0-9a-f]{16,64}$",
                                           description="Pseudonyme du client à effacer")}) as erasure_dag:
    # La valeur passe par une variable d'environnement : elle n'est jamais insérée dans la commande.
    erase = BashOperator(
        task_id="effacer_client", cwd="/app", append_env=True,
        env={"CUSTOMER": "{{ params.customer_id_hash }}"},
        bash_command=f'{PYTHON} -m governance.erase --customer "$CUSTOMER"')
    rebuild = BashOperator(
        task_id="reconstruire_restitution", cwd="/app", append_env=True,
        bash_command=(f"{PYTHON} -m pipeline.silver_transform && {PYTHON} -m pipeline.gold_features"
                      f" && {PYTHON} -m pipeline.cube && {PYTHON} -m pipeline.scoring"
                      f" && {PYTHON} -m serving.publish && {PYTHON} -m governance.catalog"))
    erase >> rebuild
