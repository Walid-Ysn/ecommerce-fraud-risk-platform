"""Modèle de données synthétiques partagé par le flux et l'historique.

Aucune personne réelle : clients, achats et fraudes sont inventés. Les mêmes
clients (graine fixe) apparaissent dans l'historique et dans le flux, ce qui
permet de calculer des variables par client dans les traitements suivants.

La fraude suit des signaux volontairement bruités (montant inhabituel, pays
étranger, catégorie sensible, nouveau moyen de paiement, nuit, rafale) : un
modèle peut apprendre quelque chose, sans pouvoir être parfait.
"""
import hashlib
import hmac
import os
import random
from datetime import datetime, timezone

SCHEMA_VERSION = 1
CURRENCY_BY_COUNTRY = {
    "FR": "EUR", "DE": "EUR", "GB": "GBP", "US": "USD",
    "CH": "CHF", "JP": "JPY", "CA": "CAD",
}
COUNTRY_WEIGHTS = [30, 15, 15, 20, 7, 6, 7]
# Ordre de grandeur pour passer d'un panier en euros à la devise (pas un cours).
AMOUNT_SCALE = {"EUR": 1.0, "GBP": 0.85, "USD": 1.1, "CHF": 0.95, "JPY": 170.0, "CAD": 1.5}
PAYMENT_METHODS = ["card", "paypal", "bank_transfer", "wallet"]
CATEGORIES = ["grocery", "fashion", "electronics", "travel", "gaming",
              "gift_cards", "home", "beauty"]
RISKY_CATEGORIES = ["gift_cards", "electronics", "gaming", "travel"]

CUSTOMER_COUNT = 2000
PROFILE_SEED = 1234
FRAUD_START_PROBABILITY = 0.015   # avec les rafales, environ 2 à 3 % au total
# Clé publique de démonstration : acceptable uniquement pour des clients inventés.
DEMO_KEY = "demo-key-not-secret"


def pseudonymize(customer_id, key=None):
    """HMAC-SHA256 tronqué : sans la clé, un dictionnaire d'identifiants ne suffit pas."""
    key = key or os.getenv("PSEUDONYM_KEY") or DEMO_KEY
    return hmac.new(key.encode(), customer_id.encode(), hashlib.sha256).hexdigest()[:16]


def format_timestamp(moment):
    return moment.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def build_customers(count=CUSTOMER_COUNT):
    rng = random.Random(PROFILE_SEED)
    countries = list(CURRENCY_BY_COUNTRY)
    customers = []
    for index in range(count):
        customers.append({
            "hash": pseudonymize(f"CUST-{index:05d}"),
            "country": rng.choices(countries, weights=COUNTRY_WEIGHTS)[0],
            "basket_eur": rng.lognormvariate(3.9, 0.5),
            "method": rng.choices(PAYMENT_METHODS, weights=[60, 22, 8, 10])[0],
            "categories": rng.sample(CATEGORIES, 3),
        })
    return customers


class TransactionFactory:
    """Fabrique des transactions ; la même graine donne la même suite."""

    def __init__(self, seed, source_system="simulator", shift_night=False):
        self.rng = random.Random(seed)
        self.customers = build_customers()
        self.source_system = source_system
        # Seul l'historique peut déplacer une fraude la nuit : le flux garde l'heure réelle.
        self.shift_night = shift_night
        self.burst = []

    def create(self, transaction_id, moment):
        rng = self.rng
        if self.burst and rng.random() < 0.5:   # suite d'une rafale frauduleuse
            customer, country, method = self.burst.pop()
            category = rng.choice(RISKY_CATEGORIES)
            amount_eur = customer["basket_eur"] * rng.uniform(1.5, 5)
            return self._event(transaction_id, moment, customer, amount_eur,
                               country, method, category, 1)

        customer = rng.choice(self.customers)
        fraud = rng.random() < FRAUD_START_PROBABILITY
        country, method = customer["country"], customer["method"]
        category = (rng.choice(customer["categories"]) if rng.random() < 0.85
                    else rng.choice(CATEGORIES))
        amount_eur = customer["basket_eur"] * rng.lognormvariate(0, 0.45)

        if fraud:
            if rng.random() < 0.85:   # 15 % de fraudes discrètes, sans signal
                amount_eur *= rng.uniform(2, 8)
                if rng.random() < 0.65:
                    country = rng.choice(
                        [c for c in CURRENCY_BY_COUNTRY if c != customer["country"]])
                if rng.random() < 0.7:
                    category = rng.choice(RISKY_CATEGORIES)
                if rng.random() < 0.5:
                    method = rng.choice(PAYMENT_METHODS)
                if self.shift_night and rng.random() < 0.4:
                    moment = moment.replace(hour=rng.randint(0, 5))
                if rng.random() < 0.5:
                    self.burst += [(customer, country, method)] * rng.randint(1, 3)
        else:
            if rng.random() < 0.03:    # voyage légitime
                country = rng.choice(list(CURRENCY_BY_COUNTRY))
            if rng.random() < 0.02:    # gros achat légitime
                amount_eur *= rng.uniform(2.5, 7)
        return self._event(transaction_id, moment, customer, amount_eur,
                           country, method, category, int(fraud))

    def _event(self, transaction_id, moment, customer, amount_eur,
               country, method, category, fraud):
        currency = CURRENCY_BY_COUNTRY[country]
        amount = max(1.0, amount_eur * AMOUNT_SCALE[currency])
        return {
            "transaction_id": transaction_id,
            "customer_id_hash": customer["hash"],
            "amount": round(amount, 0 if currency == "JPY" else 2),
            "currency": currency,
            "country": country,
            "payment_method": method,
            "merchant_category": category,
            "event_timestamp": format_timestamp(moment),
            "is_fraud_simulated": fraud,
            "schema_version": SCHEMA_VERSION,
            "source_system": self.source_system,
        }
