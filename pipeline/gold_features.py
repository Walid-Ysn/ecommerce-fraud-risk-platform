"""Couche Gold : variables prédictives (sans fuite temporelle) et tables métier.

    python -m pipeline.gold_features

Chaque variable d'une transaction n'utilise que les transactions STRICTEMENT
antérieures du même client. Le label de fraude n'est jamais une variable.
"""
import logging

import numpy as np
import pandas as pd

from common import lake

log = logging.getLogger("gold")

NUMERIC_FEATURES = ["amount_eur", "log_amount", "hour", "day_of_week", "is_night",
                    "tx_count_1h", "tx_count_24h", "amount_sum_24h", "prior_tx_count",
                    "avg_amount_prior", "amount_ratio", "seconds_since_prev",
                    "is_new_country", "is_new_payment_method"]
CATEGORICAL_FEATURES = ["merchant_category", "payment_method", "country", "customer_segment"]
NO_HISTORY_GAP = 90 * 86400.0
RISKY_CATEGORIES = ["gift_cards", "electronics", "gaming"]


def segment(prior_tx_count, avg_amount_prior) -> np.ndarray:
    """Segment client au moment de l'achat, déduit uniquement de son passé."""
    prior = np.asarray(prior_tx_count)
    average = np.asarray(avg_amount_prior)
    return np.select([prior < 3, average >= 120, prior >= 25],
                     ["nouveau", "gros_panier", "regulier"], default="occasionnel")


def build_features(transactions: pd.DataFrame) -> pd.DataFrame:
    if transactions.empty:
        return transactions.assign(**{f: [] for f in NUMERIC_FEATURES})
    df = transactions.copy()
    df["event_timestamp"] = pd.to_datetime(df["event_timestamp"], utc=True)
    df = df.sort_values(["customer_id_hash", "event_timestamp", "transaction_id"]).reset_index(drop=True)
    seconds = df["event_timestamp"].dt.tz_localize(None).to_numpy("datetime64[s]").astype("int64")
    amount = df["amount_eur"].to_numpy(float)
    size = len(df)
    count_1h, count_24h, sum_24h = np.zeros(size), np.zeros(size), np.zeros(size)
    prior, average, gap = np.zeros(size), np.zeros(size), np.full(size, NO_HISTORY_GAP)
    for index in df.groupby("customer_id_hash", sort=False).indices.values():
        t, a = seconds[index], amount[index]
        total = np.concatenate([[0.0], np.cumsum(a)])
        position = np.arange(len(index))
        start_1h = np.searchsorted(t, t - 3600, side="left")
        start_24h = np.searchsorted(t, t - 86400, side="left")
        count_1h[index] = position - start_1h
        count_24h[index] = position - start_24h
        sum_24h[index] = total[position] - total[start_24h]
        prior[index] = position
        average[index] = np.divide(total[position], position, out=a.copy(), where=position > 0)
        gap[index[1:]] = np.diff(t)
    df["log_amount"] = np.log1p(df["amount_eur"])
    df["hour"] = df["event_timestamp"].dt.hour
    df["day_of_week"] = df["event_timestamp"].dt.dayofweek
    df["is_night"] = (df["hour"] < 6).astype(int)
    df["tx_count_1h"], df["tx_count_24h"], df["amount_sum_24h"] = count_1h, count_24h, sum_24h
    df["prior_tx_count"], df["avg_amount_prior"] = prior, average
    df["amount_ratio"] = df["amount_eur"] / np.maximum(average, 1.0)
    df["seconds_since_prev"] = np.minimum(gap, NO_HISTORY_GAP)
    for column, name in (("country", "is_new_country"), ("payment_method", "is_new_payment_method")):
        first = ~df.duplicated(["customer_id_hash", column])
        df[name] = (first & (df["prior_tx_count"] > 0)).astype(int)
    df["customer_segment"] = segment(prior, average)
    return df


def rule_score(features: pd.DataFrame) -> np.ndarray:
    """Baseline métier sans apprentissage : part de 4 signaux d'alerte (0 à 1)."""
    signals = ((features["amount_ratio"] > 2.5).astype(int) + features["is_new_country"].astype(int)
               + features["merchant_category"].isin(RISKY_CATEGORIES).astype(int)
               + (features["tx_count_1h"] >= 1).astype(int))
    return signals.to_numpy() / 4.0


def _with_alerts(features: pd.DataFrame, scores: pd.DataFrame | None) -> pd.DataFrame:
    """Alerte = décision du modèle s'il existe, sinon au moins 3 signaux sur 4."""
    df = features.copy()
    if scores is not None and not scores.empty:
        df = df.merge(scores[["transaction_id", "score", "is_suspect"]], on="transaction_id", how="left")
        df["is_suspect"] = df["is_suspect"].fillna(False).astype(int)
        df["score"] = df["score"].fillna(0.0)
    else:
        df["score"] = rule_score(df)
        df["is_suspect"] = (df["score"] >= 0.75).astype(int)
    df["labelled_fraud"] = df["is_fraud_simulated"].fillna(0).astype(int)
    return df


def kpi_table(features: pd.DataFrame, scores: pd.DataFrame | None = None) -> pd.DataFrame:
    """KPI par jour, pays, devise, segment client et canal."""
    df = _with_alerts(features, scores)
    df["day"] = df["event_timestamp"].dt.strftime("%Y-%m-%d")
    out = df.groupby(["day", "country", "currency", "customer_segment", "channel"], as_index=False).agg(
        tx_count=("transaction_id", "count"), amount_eur=("amount_eur", "sum"),
        suspect_count=("is_suspect", "sum"), labelled_fraud_count=("labelled_fraud", "sum"))
    out["avg_amount_eur"] = (out["amount_eur"] / out["tx_count"]).round(2)
    out["amount_eur"] = out["amount_eur"].round(2)
    out["suspect_rate"] = out["suspect_count"] / out["tx_count"]
    return out


def customer_table(features: pd.DataFrame, scores: pd.DataFrame | None = None) -> pd.DataFrame:
    """Une ligne par client : profil et score de risque (0 à 100) sur 30 jours.

    score = 100 x (0,7 x moyenne des 3 scores les plus élevés + 0,3 x part d'alertes)
    """
    df = _with_alerts(features, scores).sort_values("event_timestamp")
    base = df.groupby("customer_id_hash").agg(
        customer_segment=("customer_segment", "last"), main_country=("country", "last"),
        tx_count=("transaction_id", "count"), total_amount_eur=("amount_eur", "sum"),
        avg_amount_eur=("amount_eur", "mean"), last_event=("event_timestamp", "max"))
    recent = df[df["event_timestamp"] >= df["event_timestamp"].max() - pd.Timedelta(days=30)]
    top = (recent.sort_values("score", ascending=False).groupby("customer_id_hash").head(3)
           .groupby("customer_id_hash")["score"].mean())
    share = recent.groupby("customer_id_hash")["is_suspect"].mean()
    base["suspect_share_30d"] = share.reindex(base.index).fillna(0).astype(float)
    base["risk_score"] = (100 * (0.7 * top.reindex(base.index).fillna(0)
                                 + 0.3 * base["suspect_share_30d"])).round(1)
    base["risk_level"] = pd.cut(base["risk_score"], [-1, 30, 60, 101],
                                labels=["faible", "moyen", "élevé"]).astype(str)
    return base.reset_index()


def publish_business_tables(features: pd.DataFrame, scores: pd.DataFrame | None = None) -> None:
    lake.overwrite("gold.kpi_transactions", kpi_table(features, scores))
    lake.overwrite("gold.customer_risk_features", customer_table(features, scores))


def run() -> int:
    with lake.lake_lock():
        enriched = lake.read("silver.transactions_enriched")
        if enriched.empty:
            raise RuntimeError("Silver est vide : lancer pipeline.silver_transform")
        features = build_features(enriched)
        keep = list(dict.fromkeys(
            ["transaction_id", "customer_id_hash", "event_timestamp", "currency", "channel",
             "is_fraud_simulated"] + NUMERIC_FEATURES + CATEGORICAL_FEATURES))
        lake.overwrite("gold.transaction_features", features[keep])
        scores = lake.read("gold.fraud_scoring")
        publish_business_tables(features[keep], scores)
    log.info("Gold : %d transactions, variables et tables métier à jour", len(features))
    return len(features)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    run()
