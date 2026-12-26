"""Cube analytique construit avec Spark SQL (GROUP BY CUBE) -> gold.cube_transactions.

    python -m pipeline.cube

Axes : mois, pays, devise, segment client. 'TOUS' signifie que l'axe est totalisé ;
`level` est le nombre d'axes détaillés (0 = total général).
"""
import logging

from common import lake
from ml.spark import get_spark

log = logging.getLogger("cube")
DIMENSIONS = ["month", "country", "currency", "customer_segment"]

CUBE_SQL = """
SELECT
  IF(GROUPING(month) = 1, 'TOUS', month) AS month,
  IF(GROUPING(country) = 1, 'TOUS', country) AS country,
  IF(GROUPING(currency) = 1, 'TOUS', currency) AS currency,
  IF(GROUPING(customer_segment) = 1, 'TOUS', customer_segment) AS customer_segment,
  CAST(4 - GROUPING(month) - GROUPING(country) - GROUPING(currency)
         - GROUPING(customer_segment) AS INT) AS level,
  COUNT(*) AS tx_count,
  ROUND(SUM(amount_eur), 2) AS amount_eur,
  ROUND(AVG(amount_eur), 2) AS avg_amount_eur,
  SUM(fraud) AS labelled_fraud_count,
  ROUND(AVG(fraud), 5) AS fraud_rate
FROM transactions
GROUP BY CUBE(month, country, currency, customer_segment)
"""


def run() -> int:
    features = lake.read("gold.transaction_features")
    if features.empty:
        raise RuntimeError("Gold est vide : lancer pipeline.gold_features")
    features["month"] = features["event_timestamp"].dt.strftime("%Y-%m")
    features["fraud"] = features["is_fraud_simulated"].fillna(0).astype(int)
    spark = get_spark("cube")
    spark.createDataFrame(features[DIMENSIONS + ["amount_eur", "fraud"]]) \
        .createOrReplaceTempView("transactions")
    cube = spark.sql(CUBE_SQL).toPandas().sort_values(["level"] + DIMENSIONS).reset_index(drop=True)
    lake.overwrite("gold.cube_transactions", cube)
    log.info("Cube Spark SQL : %d cellules", len(cube))
    return len(cube)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()
