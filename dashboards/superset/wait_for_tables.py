"""Attend que le DAG ait publié les tables de restitution (30 minutes au plus)."""
import os
import sys
import time

from sqlalchemy import create_engine, inspect

NEEDED = {"kpi_transactions", "customer_risk", "fraud_scoring", "reconciliation",
          "model_metrics", "quality_results", "catalog_tables"}
engine = create_engine(os.environ["BI_DB_URL"])
for _ in range(180):
    try:
        missing = NEEDED - set(inspect(engine).get_table_names(schema="mart"))
    except Exception as error:
        missing = {str(error)}
    if not missing:
        print("Tables de restitution prêtes")
        sys.exit(0)
    time.sleep(10)
print("Tables absentes :", ", ".join(sorted(missing)))
sys.exit(1)
