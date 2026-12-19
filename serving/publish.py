"""Publie les tables Gold vers PostgreSQL (schéma `mart`) pour Superset et Grafana.

    python -m serving.publish

Le lakehouse reste la référence : PostgreSQL n'en est qu'une copie de restitution,
remplacée en entier à chaque passage, dans une seule transaction.
L'identifiant client est pseudonymisé une seconde fois (HMAC avec une clé propre à
la restitution) : les tableaux de bord ne voient jamais l'identifiant du lakehouse.
"""
import hashlib
import hmac
import json
import logging
import os

import pandas as pd
from sqlalchemy import create_engine, text

from common import config, lake

log = logging.getLogger("publish")
SCHEMA = "mart"


def mart_url() -> str:
    url = os.getenv("MART_DB_URL")
    if not url:
        raise RuntimeError("MART_DB_URL n'est pas défini (voir .env.example)")
    return url


def customer_ref(values: pd.Series, key: str | None = None) -> pd.Series:
    key = key or os.getenv("SERVING_PSEUDONYM_KEY")
    if not key:
        raise RuntimeError("SERVING_PSEUDONYM_KEY n'est pas défini")
    cache = {v: "C-" + hmac.new(key.encode(), str(v).encode(), hashlib.sha256).hexdigest()[:12]
             for v in values.dropna().unique()}
    return values.map(cache)


def _private(frame: pd.DataFrame) -> pd.DataFrame:
    if "customer_id_hash" not in frame.columns:
        return frame
    out = frame.copy()
    out.insert(1, "customer_ref", customer_ref(out.pop("customer_id_hash")))
    return out


def quality_frames() -> dict:
    path = config.reports_dir() / "quality_report.json"
    if not path.exists():
        return {}
    rows = [{"stage": r["stage"], "evaluated_at": pd.to_datetime(r["evaluated_at"]),
             "rows_checked": r["rows"], "expectation": e["expectation"], "column_name": e["column"],
             "success": e["success"], "unexpected_count": e["unexpected_count"]}
            for r in json.loads(path.read_text(encoding="utf-8")) for e in r["results"]]
    return {"quality_results": pd.DataFrame(rows)}


def model_frames() -> dict:
    path = config.reports_dir() / "model_report.json"
    if not path.exists():
        return {}
    report = json.loads(path.read_text(encoding="utf-8"))
    rows = [{"version": report["version"], "model": name, "published": name == report["best"],
             **{k: m[k] for k in ("precision", "recall", "f1", "pr_auc", "roc_auc", "tp", "fp", "fn")}}
            for name, m in report["test"].items()]
    return {"model_metrics": pd.DataFrame(rows)}


def rejected_frame() -> dict:
    rejected = lake.read("silver.transactions_rejected",
                         columns=["rejection_reason", "channel", "ingestion_timestamp"])
    if rejected.empty:
        rejected = pd.DataFrame(columns=["rejection_reason", "channel", "ingestion_timestamp"])
    rejected["day"] = rejected["ingestion_timestamp"].astype(str).str[:10]
    out = rejected.groupby(["day", "channel", "rejection_reason"], as_index=False).size()
    return {"rejections": out.rename(columns={"size": "rejected_count"})}


def build_frames() -> dict:
    frames = {}
    for name, table in (("kpi_transactions", "gold.kpi_transactions"),
                        ("customer_risk", "gold.customer_risk_features"),
                        ("fraud_scoring", "gold.fraud_scoring"),
                        ("cube_transactions", "gold.cube_transactions"),
                        ("reconciliation", "gold.reconciliation")):
        frame = lake.read(table)
        if frame.empty:
            raise RuntimeError(f"{table} est vide : lancer la chaîne avant de publier")
        for column in ("day",):
            if column in frame.columns:
                frame[column] = pd.to_datetime(frame[column])
        frames[name] = _private(frame)
    frames.update(rejected_frame())
    frames.update(quality_frames())
    frames.update(model_frames())
    return frames


def write(frames: dict, engine) -> None:
    with engine.begin() as connection:
        for name, frame in frames.items():
            frame.to_sql(name, connection, schema=SCHEMA, if_exists="replace", index=False,
                         chunksize=2000, method="multi")


def publish() -> dict:
    frames = build_frames()
    engine = create_engine(mart_url())
    try:
        write(frames, engine)
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    finally:
        engine.dispose()
    counts = {name: len(frame) for name, frame in frames.items()}
    log.info("Restitution publiée : %s", counts)
    return counts


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    publish()
