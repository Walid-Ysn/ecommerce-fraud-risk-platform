"""Contrat des transactions (aligné sur la partie M1, ingestion/synthetic.py)."""
from ingestion.synthetic import CATEGORIES, CURRENCY_BY_COUNTRY, PAYMENT_METHODS, SCHEMA_VERSION

REQUIRED_FIELDS = ["transaction_id", "customer_id_hash", "amount", "currency",
                   "country", "event_timestamp"]
OPTIONAL_FIELDS = ["payment_method", "merchant_category", "is_fraud_simulated",
                   "schema_version", "source_system"]
COUNTRIES = sorted(CURRENCY_BY_COUNTRY)
CURRENCIES = sorted(set(CURRENCY_BY_COUNTRY.values()))
COUNTRY_ALIASES = {"UK": "GB"}
UNKNOWN = "inconnu"
CATEGORY_VALUES = CATEGORIES + [UNKNOWN]
PAYMENT_VALUES = PAYMENT_METHODS + [UNKNOWN]
AMOUNT_MIN, AMOUNT_MAX = 0.01, 5_000_000.0      # en devise d'origine (le yen impose une borne haute)
# Données personnelles directes : jamais écrites dans le Lakehouse.
FORBIDDEN_FIELDS = {"email", "name", "full_name", "phone", "address", "card_number", "iban", "ip"}
