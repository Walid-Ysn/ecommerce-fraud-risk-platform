"""Chemins et paramètres, tous modifiables par variables d'environnement."""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "transactions")


def _dir(variable: str, default: str) -> Path:
    return Path(os.getenv(variable) or ROOT / default)


def lake_dir() -> Path:
    return _dir("LAKE_DIR", "lakehouse")


def model_dir() -> Path:
    return _dir("MODEL_DIR", "models")


def reports_dir() -> Path:
    return _dir("REPORTS_DIR", "reports")


def history_csv() -> Path:
    return _dir("HISTORY_CSV", "data/history/transactions_history_v1.csv")
