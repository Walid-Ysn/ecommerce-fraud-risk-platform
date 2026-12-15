"""Chemin Speed : Kafka -> Bronze -> Silver -> score -> gold.fraud_scoring.

    python -m pipeline.streaming_scoring        (Spark Structured Streaming)

Mêmes règles que le batch (`transform`, `enrich`, `build_features`). Rejouer un
micro-lot ne duplique rien : clés topic-partition-offset puis transaction_id.
"""
import logging

import pandas as pd

from common import config, lake
from ml.features import current_model_info, decide, load_model, predict
from pipeline import gold_features
from pipeline.bronze_ingestion import ingest_rates, to_bronze
from pipeline.scoring import typed_scores
from pipeline.silver_transform import enrich, rates_to_silver, transform

log = logging.getLogger("speed")
KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.5"


class Processor:
    """Traite un micro-lot ; indépendant de Kafka, donc testable."""

    def __init__(self, spark=None):
        self.spark = spark
        self.model_info, self.model = None, None

    def _refresh_model(self):
        info = current_model_info()
        if self.spark and info and (self.model_info is None or info["version"] != self.model_info["version"]):
            self.model, self.model_info = load_model(info), info
            log.info("Modèle chargé : %s", info["version"])

    def process(self, rows: pd.DataFrame) -> int:
        """rows : colonnes value (texte), topic, partition, offset. Retourne les nouvelles valides."""
        if rows.empty:
            return 0
        keys = [f"{r.topic}-{r.partition}-{r.offset}" for r in rows.itertuples()]
        bronze = to_bronze(rows["value"].tolist(), keys, "stream")
        with lake.lake_lock():
            lake.upsert("bronze.transactions_raw", bronze, "event_key", update=False)
            clean, rejected, _ = transform(bronze)
            lake.upsert("silver.transactions_rejected", rejected, "event_key", update=False)
            if not clean.empty:
                known = lake.read("silver.transactions_clean", columns=["transaction_id"],
                                  filters=[("transaction_id", "in", clean["transaction_id"].tolist())])
                if not known.empty:
                    clean = clean[~clean["transaction_id"].isin(known["transaction_id"])]
            if clean.empty:
                return 0
            enriched = enrich(clean, lake.read("silver.exchange_rates"))
            lake.upsert("silver.transactions_clean", clean, "transaction_id", update=False)
            lake.upsert("silver.transactions_enriched", enriched, "transaction_id", update=False)
            self._score(enriched)
        return len(clean)

    def _score(self, new: pd.DataFrame) -> None:
        self._refresh_model()
        if self.model is None:          # pas encore de modèle : le batch scorera
            return
        customers = new["customer_id_hash"].unique().tolist()
        history = lake.read("silver.transactions_enriched",
                            filters=[("customer_id_hash", "in", customers)])
        features = gold_features.build_features(history)
        features = features[features["transaction_id"].isin(new["transaction_id"])]
        scored = decide(predict(self.spark, self.model, features), self.model_info)
        scored = scored.merge(features[["transaction_id", "customer_id_hash", "event_timestamp",
                                        "amount_eur", "country", "merchant_category"]],
                              on="transaction_id")
        scored["speed_score"] = scored["score"]
        scored["speed_model_version"] = scored["model_version"]
        scored["scored_by_speed"] = True
        scored["scored_at"] = lake.utcnow()
        lake.upsert("gold.fraud_scoring", typed_scores(scored), "transaction_id")
        log.info("%d transactions scorées, %d suspectes", len(scored), int(scored["is_suspect"].sum()))


def main():
    from ml.spark import get_spark

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    spark = get_spark("speed-layer", packages=KAFKA_PACKAGE)
    processor = Processor(spark)
    if not lake.exists("silver.exchange_rates"):
        ingest_rates()
        lake.overwrite("silver.exchange_rates",
                       rates_to_silver(lake.read("bronze.exchange_rates_raw")))

    stream = (spark.readStream.format("kafka")
              .option("kafka.bootstrap.servers", config.KAFKA_BOOTSTRAP)
              .option("subscribe", config.KAFKA_TOPIC)
              .option("startingOffsets", "earliest")
              .option("maxOffsetsPerTrigger", 2000)
              .option("failOnDataLoss", "false")
              .load()
              .selectExpr("CAST(value AS STRING) AS value", "topic", "partition", "offset"))

    def handle(batch, batch_id):
        count = processor.process(batch.toPandas())
        log.info("Micro-lot %s : %d nouvelles transactions valides", batch_id, count)

    query = (stream.writeStream.foreachBatch(handle)
             .option("checkpointLocation", str(config.lake_dir() / "_checkpoints" / "speed"))
             .trigger(processingTime="5 seconds").start())
    query.awaitTermination()


if __name__ == "__main__":
    main()
