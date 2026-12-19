# Partie M2 : Lakehouse, qualité, analytics et modèle

## 1. Chaîne de traitement (architecture Lambda, médaillon Bronze / Silver / Gold)

```
historique CSV ──┐
Kafka (flux) ────┼─> Bronze ─> contrôles + Great Expectations ─> Silver ─> Gold ─> modèle, cube
API de change ───┘                      └─> quarantaine
Chemin temps réel : Kafka -> Spark Structured Streaming -> mêmes règles -> score
```

## 2. Lancer

Avec Docker Desktop (Windows) : double-cliquer `lancer_m2.bat`
(`arreter_m2.bat` arrête tous les conteneurs en cas d'interruption).
La lecture Kafka du batch s'arrête aux messages présents à son démarrage ; les
suivants sont pris au passage d'après.

Sans Docker (Python 3.11 et Java 17) :

```bash
pip install -r requirements-m2.txt
python pipeline_medallion.py            # toute la chaîne batch
python -m pipeline.streaming_scoring    # chemin temps réel (Kafka requis)
python -m pipeline.report               # résumé des résultats
python -m unittest discover -s tests
```

Chaque étape se lance aussi seule (utile pour le DAG Airflow de M3) :
`pipeline.bronze_ingestion`, `pipeline.silver_transform`, `pipeline.gold_features`,
`ml.train_model`, `pipeline.scoring`, `pipeline.cube`.

## 3. Tables Delta

| Table | Contenu | Clé |
|---|---|---|
| bronze.batch_history_raw | lignes du CSV historique, telles que reçues | event_key (fichier, ligne, empreinte) |
| bronze.transactions_raw | messages Kafka bruts, même illisibles | event_key (topic-partition-offset) |
| bronze.exchange_rates_raw | taux de l'API, avec date, base et source | rate_date, devises, source |
| silver.transactions_clean | transactions typées, valides, dédupliquées | transaction_id |
| silver.transactions_enriched | + taux, date du taux et montant en EUR | transaction_id |
| silver.transactions_rejected | quarantaine : message et motif du rejet | event_key |
| silver.exchange_rates | un taux par date et devise | rate_date, target_currency |
| gold.transaction_features | variables prédictives par transaction | transaction_id |
| gold.kpi_transactions | volume, montant, alertes par jour, pays, devise, segment, canal | |
| gold.customer_risk_features | profil et score de risque (0 à 100) par client | customer_id_hash |
| gold.cube_transactions | cube Spark SQL (mois, pays, devise, segment) | |
| gold.fraud_scoring | probabilité, niveau de risque, version du modèle | transaction_id |
| gold.reconciliation | par jour : Silver, scorées en batch, scorées en temps réel | day |

Versionnage : chaque écriture crée une version Delta ; `schema_version` suit le
contrat des événements ; le rapport du modèle note la version des données utilisées.

## 4. Qualité des données

- Rejet ligne à ligne avec motif : champ manquant, montant hors plage, devise ou pays
  inconnu, horodatage invalide ou futur, version de schéma inconnue, label invalide,
  doublon de `transaction_id`.
- Porte d'entrée de Silver : la suite Great Expectations valide le lot **avant**
  l'écriture ; en cas d'échec, Silver reste inchangée.
- Rapport : `reports/quality_report.md` (avant nettoyage et à l'entrée de Silver).
- `UK` est normalisé en `GB`. Moyen de paiement ou catégorie absents : `inconnu`.

## 5. Variables prédictives et segments

Toutes calculées avec les seules transactions **antérieures** du client : montant,
heure, jour, nuit, nombre d'achats sur 1 h et 24 h, cumul 24 h, nombre d'achats
passés, panier moyen passé, ratio au panier moyen, délai depuis le précédent,
nouveau pays, nouveau moyen de paiement, plus catégorie, moyen de paiement, pays
et segment. `is_fraud_simulated` est la cible, jamais une variable.

Segment client (déduit du passé, la source n'en fournit pas) : `nouveau` (moins de
3 achats), sinon `gros_panier` (panier moyen d'au moins 120 EUR), sinon `regulier`
(au moins 25 achats), sinon `occasionnel`.

## 6. À transmettre à M3

- Airflow : une tâche par commande de la section 2.
- MLflow : `reports/model_report.json` (paramètres, version des données, métriques,
  chemin de l'artefact sous `models/`).
- Superset / Grafana : tables `gold.kpi_transactions`, `gold.cube_transactions`,
  `gold.customer_risk_features`, `gold.reconciliation`.
