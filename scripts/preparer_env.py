"""Crée le fichier .env avec des mots de passe aléatoires (s'il n'existe pas).

    py -3.11 scripts/preparer_env.py

Le fichier .env n'est jamais versionné. Les mots de passe des interfaces s'y lisent.
"""
import base64
import os
import secrets
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
GENERATED = ["POSTGRES_PASSWORD", "AIRFLOW_DB_PASSWORD", "MLFLOW_DB_PASSWORD",
             "SUPERSET_DB_PASSWORD", "PUBLISHER_DB_PASSWORD", "BI_DB_PASSWORD",
             "AIRFLOW_ADMIN_PASSWORD", "AIRFLOW_VIEWER_PASSWORD", "AIRFLOW_SECRET_KEY",
             "SUPERSET_ADMIN_PASSWORD", "SUPERSET_VIEWER_PASSWORD", "SUPERSET_SECRET_KEY",
             "GRAFANA_ADMIN_PASSWORD", "SERVING_PSEUDONYM_KEY"]


def content() -> str:
    lines = ["# Généré par scripts/preparer_env.py - NE PAS VERSIONNER", "PSEUDONYM_KEY="]
    lines += [f"{name}={secrets.token_hex(16)}" for name in GENERATED]
    lines.append("AIRFLOW_FERNET_KEY=" + base64.urlsafe_b64encode(os.urandom(32)).decode())
    return "\n".join(lines) + "\n"


def main(path=ROOT / ".env") -> int:
    if path.exists():
        print(f"{path.name} existe déjà : rien à faire.")
        return 0
    path.write_text(content(), encoding="utf-8")
    print(f"{path.name} créé.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
