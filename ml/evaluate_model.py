"""Découpage temporel, références (baselines) et rapport d'évaluation."""
import json

import numpy as np
import pandas as pd

from common import config
from ml import metrics
from pipeline.gold_features import rule_score


def temporal_split(df: pd.DataFrame, train=0.70, valid=0.15):
    """Passé -> entraînement, puis validation, puis test (le plus récent)."""
    df = df.sort_values(["event_timestamp", "transaction_id"]).reset_index(drop=True)
    a, b = int(len(df) * train), int(len(df) * (train + valid))
    return df.iloc[:a], df.iloc[a:b], df.iloc[b:]


def baselines(valid: pd.DataFrame, test: pd.DataFrame) -> dict:
    y_valid = valid["is_fraud_simulated"].astype(int).to_numpy()
    y_test = test["is_fraud_simulated"].astype(int).to_numpy()
    threshold = metrics.best_threshold(y_valid, rule_score(valid))
    return {
        "baseline_jamais_fraude": metrics.all_metrics(y_test, np.zeros(len(y_test)), 0.5),
        "baseline_regles": metrics.all_metrics(y_test, rule_score(test), threshold),
    }


def write_report(summary: dict) -> None:
    out = config.reports_dir()
    out.mkdir(parents=True, exist_ok=True)
    (out / "model_report.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    columns = ["precision", "recall", "f1", "pr_auc", "roc_auc", "tp", "fp", "fn"]
    lines = ["# Évaluation du modèle (test temporel, données synthétiques)", "",
             f"Modèle publié : **{summary['best']}**, seuil {summary['threshold']:.3f}, "
             f"version {summary['version']}.", "",
             f"Lignes : entraînement {summary['rows']['train']}, validation {summary['rows']['valid']}, "
             f"test {summary['rows']['test']}. Fraudes dans le test : {summary['test_fraud_rate']:.2%}.",
             f"Table d'entrée : gold.transaction_features (version Delta {summary['data_delta_version']}).",
             "", "| Modèle | " + " | ".join(columns) + " |", "|---" * (len(columns) + 1) + "|"]
    for name, m in summary["test"].items():
        lines.append(f"| {name} | " + " | ".join(
            f"{m[c]:.3f}" if isinstance(m[c], float) else str(m[c]) for c in columns) + " |")
    (out / "model_report.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
