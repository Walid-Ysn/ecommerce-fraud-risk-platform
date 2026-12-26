# Ingestion et données (membre 1)

## 1. Vue d'ensemble

```text
Mode direct   : producer_transactions.py ───────────────► Kafka (topic transactions)
Mode Connect  : producer (--output) ─► data/inbox/*.jsonl ─► Kafka Connect ─► Kafka
Batch         : ingestion.generate_history ─► data/history/*.csv ─► load_history
Référentiel   : API Frankfurter ─► cache local ─► taux de secours versionnés
```

## 2. Commandes

| Besoin | Commande |
|---|---|
| Kafka, topic et Kafka Connect | `docker compose up -d` |
| Flux continu dans Docker (via Connect) | `docker compose --profile flux up -d --build` |
| Flux continu direct | `python producer_transactions.py --continuous --rate 2` |
| Lot reproductible | `python producer_transactions.py --count 1000 --seed 42` |
| Historique (60 000 lignes, 90 jours) | `python -m ingestion.generate_history` |
| Contrôle du connecteur | ouvrir `http://localhost:8083/connectors/transactions-file-source/status` |
| Vérification complète (Windows) | `verifier_ingestion.bat` |
| Arrêt | `docker compose --profile flux down` |

Arrêtez le flux continu (`docker compose stop producer`) avant de lancer
`pipeline_medallion.py` : ce script lit le topic jusqu'à 3 secondes de silence.

## 3. Topic `transactions`

3 partitions, 1 réplique, rétention 7 jours. Valeur : un objet JSON par message (UTF-8).
Le producteur direct utilise `customer_id_hash` comme clé, ce qui conserve l'ordre
par client. Le connecteur fichier publie sans clé (limite de FileStreamSource).

| Champ | Type | Description |
|---|---|---|
| transaction_id | texte | Identifiant unique ; clé de déduplication |
| customer_id_hash | texte | Pseudonyme HMAC-SHA256 du client fictif |
| amount | nombre | Montant dans la devise d'origine |
| currency | texte | EUR, GBP, USD, CHF, JPY, CAD |
| country | texte | Code ISO : FR, DE, GB, US, CH, JP, CA |
| payment_method | texte | card, paypal, bank_transfer, wallet |
| merchant_category | texte | grocery, fashion, electronics, travel, gaming, gift_cards, home, beauty |
| event_timestamp | texte | ISO 8601 en UTC |
| is_fraud_simulated | 0 ou 1 | Label simulé (le `label_fraud` du sujet). Jamais une variable d'entrée du modèle |
| schema_version | entier | 1 |
| source_system | texte | simulator, history_csv ou synthetic_csv |

`ingestion_ts` est ajouté à l'arrivée (Bronze), sans modifier le message source.

## 4. Sources de données

**Simulateur et historique** (`ingestion/synthetic.py`) : données 100 % inventées,
2 000 clients communs au flux et à l'historique. Environ 2 à 3 % de fraudes, liées de
façon bruitée au montant, au pays, à la catégorie, au moyen de paiement, à la nuit
(historique) et aux rafales ; une partie est volontairement indétectable. En continu,
`--invalid-rate` et `--duplicate-rate` injectent des montants négatifs et des doublons.

**Taux de change** : API publique Frankfurter (`https://api.frankfurter.dev/v1/latest`,
sans clé, base EUR). Limites : taux du dernier jour ouvré et non de la date de chaque
transaction, pas de MAD, disponibilité non garantie. Ordre de repli : API, puis cache
de moins de 7 jours, puis `data/sample/exchange_rates_fallback.json` (valeurs
approximatives, signalées par `source = local-sample-fallback`).

## 5. Limites

- Les résultats d'un modèle refléteront les règles du simulateur, pas la fraude réelle.
- FileStreamSource est un connecteur de démonstration. Si le conteneur Connect est
  recréé, le fichier est relu : les doublons doivent être éliminés en Silver.
- Kafka n'a ni authentification ni volume persistant ; les ports sont limités au PC local.
- La clé de pseudonymisation par défaut est publique : définir `PSEUDONYM_KEY`
  (voir `.env.example`, lu par Docker Compose) pour toute autre utilisation.

## 6. Passage de relais au membre 2

À faire côté Lakehouse, qualité et ML (non réalisé ici) :

1. Lire Kafka en ajoutant les données en Bronze (le pipeline actuel écrase les tables).
2. Charger l'historique avec `load_history_csv` puis `with_ingestion_metadata`,
   vers `bronze.batch_history_raw`.
3. Silver : conserver `payment_method` et `merchant_category` (aujourd'hui ignorés),
   dédupliquer sur `transaction_id`, consigner les rejets, contrôles Great Expectations.
4. Gold : variables par client calculées sur le passé uniquement.
5. Spark MLlib : découpage dans le temps, `is_fraud_simulated` comme cible.
