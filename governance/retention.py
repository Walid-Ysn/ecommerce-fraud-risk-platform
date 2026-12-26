"""Durée de conservation des données brutes du flux.

    python -m governance.retention            # RETENTION_DAYS (90 par défaut)

Supprime du lakehouse les événements du flux (bruts et rejetés) plus anciens que la
durée fixée. L'historique batch est le jeu d'entraînement versionné : il est
régénérable et n'est pas purgé ici. Kafka a sa propre rétention (7 jours).
"""
import argparse
import logging
import os

import pandas as pd
from deltalake import DeltaTable

from common import lake

log = logging.getLogger("retention")
TABLES = ["bronze.transactions_raw", "silver.transactions_rejected"]


def purge(days: int, now=None) -> dict:
    if days < 1:
        raise ValueError("La durée de conservation doit être d'au moins 1 jour")
    now = pd.Timestamp(now) if now is not None else pd.Timestamp.now(tz="UTC")
    cutoff = (now - pd.Timedelta(days=days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    removed = {}
    with lake.lake_lock():
        for table in TABLES:
            if not lake.exists(table):
                continue
            delta = DeltaTable(lake.path(table))
            metrics = delta.delete(f"ingestion_timestamp < '{cutoff}'")
            removed[table] = int(metrics.get("num_deleted_rows") or 0)
            delta.vacuum(retention_hours=168, dry_run=False)
    log.info("Rétention %d jours (avant %s) : %s", days, cutoff, removed)
    return removed


def main(argv=None):
    parser = argparse.ArgumentParser(description="Purge des données brutes anciennes.")
    parser.add_argument("--days", type=int, default=int(os.getenv("RETENTION_DAYS", "90")))
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    purge(args.days)


if __name__ == "__main__":
    main()
