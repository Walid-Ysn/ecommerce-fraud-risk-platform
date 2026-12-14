"""Typage et règles de qualité ligne à ligne, avec un motif pour chaque rejet."""
import json

import pandas as pd

from common import schema

COLUMNS = schema.REQUIRED_FIELDS + schema.OPTIONAL_FIELDS


def parse(payloads: pd.Series) -> pd.DataFrame:
    """JSON -> colonnes texte ; un message illisible donne une ligne vide (donc rejetée)."""
    records = []
    for payload in payloads:
        try:
            data = json.loads(payload)
            data = data if isinstance(data, dict) else {}
        except (ValueError, TypeError):
            data = {}
        records.append({c: (None if data.get(c) in (None, "") else str(data[c])) for c in COLUMNS})
    return pd.DataFrame(records, columns=COLUMNS, index=payloads.index, dtype=object)


def typed(raw: pd.DataFrame) -> pd.DataFrame:
    out = raw.copy()
    out["currency"] = out["currency"].str.strip().str.upper()
    out["country"] = out["country"].str.strip().str.upper().replace(schema.COUNTRY_ALIASES)
    out["amount"] = pd.to_numeric(out["amount"], errors="coerce").astype("float64")
    for column in ("payment_method", "merchant_category"):
        out[column] = out[column].str.strip().str.lower().fillna(schema.UNKNOWN)
    out["source_system"] = out["source_system"].fillna(schema.UNKNOWN)
    out["schema_version"] = pd.to_numeric(out["schema_version"].fillna("1"), errors="coerce")
    out["label_present"] = out["is_fraud_simulated"].notna()
    out["is_fraud_simulated"] = pd.to_numeric(out["is_fraud_simulated"], errors="coerce")
    out["event_timestamp"] = pd.to_datetime(
        out["event_timestamp"], errors="coerce", utc=True, format="ISO8601")
    return out


def rejection_reasons(data: pd.DataFrame, now: pd.Timestamp | None = None) -> pd.Series:
    """data = sortie de typed(). Retourne les motifs séparés par ';' ('' si valide)."""
    now = now or pd.Timestamp.now(tz="UTC")
    checks = {f"champ_manquant:{c}": data[c].isna()
              for c in ("transaction_id", "customer_id_hash", "currency", "country")}
    checks.update({
        "montant_absent_ou_non_numerique": data["amount"].isna(),
        "montant_hors_plage": data["amount"].notna()
        & ~data["amount"].between(schema.AMOUNT_MIN, schema.AMOUNT_MAX),
        "horodatage_invalide": data["event_timestamp"].isna(),
        "horodatage_futur": data["event_timestamp"] > now + pd.Timedelta(minutes=5),
        "version_schema_inconnue": data["schema_version"] != schema.SCHEMA_VERSION,
        "devise_inconnue": data["currency"].notna() & ~data["currency"].isin(schema.CURRENCIES),
        "pays_inconnu": data["country"].notna() & ~data["country"].isin(schema.COUNTRIES),
        "moyen_paiement_inconnu": ~data["payment_method"].isin(schema.PAYMENT_VALUES),
        "categorie_inconnue": ~data["merchant_category"].isin(schema.CATEGORY_VALUES),
        "label_invalide": data["label_present"] & ~data["is_fraud_simulated"].isin([0, 1]),
    })
    flags = pd.DataFrame(checks, index=data.index).fillna(False).to_numpy(dtype=bool)
    names = list(checks)
    return pd.Series([";".join(n for n, bad in zip(names, row) if bad) for row in flags],
                     index=data.index, dtype=object)
