from datetime import datetime
import hashlib
import json
import random
import time
from kafka import KafkaProducer

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

CURRENCIES = ["USD", "GBP", "MAD", "JPY", "CHF", "CAD"]
COUNTRIES = ["US", "UK", "MA", "JP", "CH", "CA"]

print("🚀 Démarrage du flux de transactions vers Kafka (topic: transactions)...")

for i in range(1, 51):  # Envoie 50 transactions de test
  raw_email = f"client_{random.randint(1, 15)}@exemple.com"
  # Conformité RGPD dès l'ingestion : pseudonymisation SHA-256
  customer_hash = hashlib.sha256(raw_email.encode()).hexdigest()[:16]

  idx = random.randint(0, len(CURRENCIES) - 1)
  tx = {
      "transaction_id": f"TX-{10000 + i}",
      "customer_id_hash": customer_hash,
      "amount": round(random.uniform(15.0, 2500.0), 2),
      "currency": CURRENCIES[idx],
      "country": COUNTRIES[idx],
      "event_timestamp": datetime.utcnow().strftime("%Y-%m-%d %H:%M:%S"),
      "is_fraud_simulated": 1 if random.random() < 0.08 else 0,
  }

  producer.send("transactions", value=tx)
  print(f"Envoyé : {tx['transaction_id']} | {tx['amount']} {tx['currency']}")
  time.sleep(0.1)

producer.flush()
print("✅ 50 transactions envoyées dans Kafka.")
