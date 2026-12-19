"""Droit à l'effacement : supprime un client de toutes les tables Delta.

    python -m governance.erase --customer <identifiant pseudonymisé>   # demande
    python -m governance.erase --apply                                 # ré-applique la liste

La demande est mémorisée dans governance.erasure_requests. La chaîne batch ré-applique
la liste après chaque ingestion, pour qu'un historique rechargé ne fasse pas revenir
le client. VACUUM supprime ensuite physiquement les anciens fichiers.
"""
import argparse
import logging
import re

import pandas as pd
from deltalake import DeltaTable

from common import lake

log = logging.getLogger("erase")
REQUESTS = "governance.erasure_requests"
CUSTOMER_TABLES = ["silver.transactions_clean", "silver.transactions_enriched",
                   "gold.transaction_features", "gold.customer_risk_features", "gold.fraud_scoring"]
PAYLOAD_TABLES = ["bronze.batch_history_raw", "bronze.transactions_raw",
                  "silver.transactions_rejected"]
CUSTOMER_PATTERN = re.compile(r"^[0-9a-f]{16,64}$")


def validate_customer(value: str) -> str:
    value = value.strip().lower()
    if not CUSTOMER_PATTERN.match(value):
        raise ValueError("Identifiant attendu : l'empreinte hexadécimale du client (16 à 64 caractères)")
    return value


def requested() -> list:
    frame = lake.read(REQUESTS)
    return [] if frame.empty else sorted(frame["customer_id_hash"].unique())


def _vacuum(table: str) -> None:
    DeltaTable(lake.path(table)).vacuum(retention_hours=0, dry_run=False,
                                        enforce_retention_duration=False)


def apply(customers=None) -> dict:
    """Retire les clients demandés. Retourne le nombre de lignes supprimées par table."""
    customers = requested() if customers is None else list(customers)
    removed = {}
    if not customers:
        return removed
    pattern = "|".join(map(re.escape, customers))
    with lake.lake_lock():
        for table in CUSTOMER_TABLES + PAYLOAD_TABLES:
            frame = lake.read(table)
            if frame.empty:
                continue
            if table in CUSTOMER_TABLES:
                gone = frame["customer_id_hash"].isin(customers)
            else:
                gone = frame["raw_payload"].astype(str).str.contains(pattern, regex=True)
            if gone.any():
                lake.overwrite(table, frame[~gone])
                _vacuum(table)
                removed[table] = int(gone.sum())
    if removed:
        log.info("Effacement appliqué : %s", removed)
    return removed


def request(customer: str, reason: str = "demande de la personne concernée") -> dict:
    customer = validate_customer(customer)
    lake.upsert(REQUESTS, pd.DataFrame([{"customer_id_hash": customer, "reason": reason,
                                         "requested_at": lake.utcnow()}]),
                "customer_id_hash", update=False)
    return apply([customer])


def main(argv=None):
    parser = argparse.ArgumentParser(description="Effacement d'un client (RGPD art. 17).")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--customer")
    group.add_argument("--apply", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(message)s")
    removed = apply() if args.apply else request(args.customer)
    log.info("Lignes supprimées : %s", sum(removed.values()))


if __name__ == "__main__":
    main()
