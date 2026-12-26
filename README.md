# 🛡️ Plateforme Décisionnelle Big Data — Détection de Fraude E-Commerce

> **Architecture Lambda & Médaillon (Bronze / Silver / Gold)** sur **Delta Lake**, combinant ingestion temps réel (**Apache Kafka KRaft & Kafka Connect**), contrôle qualité automatisé (**Great Expectations**), analytique distribuée (**Spark SQL Cube**), apprentissage automatique (**Spark MLlib**), orchestration **MLOps** (**Apache Airflow & MLflow**), restitution métier (**Apache Superset**), observabilité temps réel (**Prometheus & Grafana**) et conformité **RGPD** (*by design*).

---

## 👥 Équipe projet (Trinôme)

| Membre | Nom | Rôle principal | Périmètre technique |
| :--- | :--- | :--- | :--- |
| **M1** | **Walid** | Ingestion & Données | Kafka (KRaft), Kafka Connect, générateur synthétique, historique batch CSV, API Frankfurter & cache de repli, contrats de schéma |
| **M2** | **Hiba** | Lakehouse, Qualité, Analytics & ML | Architecture Lambda/Médaillon, 13 tables Delta Lake, règles qualité & Great Expectations, feature engineering anti-fuite, cube Spark SQL, modèles Spark MLlib, chemin Speed (Structured Streaming), réconciliation |
| **M3** | **Aliyaa** | Orchestration, MLOps, Restitution & Gouvernance | 3 DAGs Airflow, MLflow Tracking & Registry, serving PostgreSQL (`mart`), dashboard Superset, monitoring Prometheus/Grafana & exporter, catalogue YAML/lineage, double pseudonymisation, rétention & droit à l'effacement RGPD, Docker Compose `full` |

---

## 📋 Sommaire

1. [Problématique et objectifs](#-problématique-et-objectifs)
2. [Architecture globale (Lambda & Médaillon)](#-architecture-globale-lambda--médaillon)
3. [Stack technique](#-stack-technique)
4. [Prérequis](#-prérequis)
5. [Démarrage rapide (M1, M2, M3)](#-démarrage-rapide)
6. [Interfaces web et accès](#-interfaces-web-et-accès)
7. [Détail des composants](#-détail-des-composants)
8. [Modèle de données : topic Kafka & 13 tables Delta](#-modèle-de-données)
9. [Résultats Machine Learning (Spark MLlib)](#-résultats-machine-learning-spark-mllib)
10. [Gouvernance, sécurité et conformité RGPD](#-gouvernance-sécurité-et-conformité-rgpd)
11. [Tests automatisés et vérification](#-tests-automatisés-et-vérification)
12. [Démonstration en direct (10 minutes)](#-démonstration-en-direct-10-minutes)
13. [Structure complète du dépôt](#-structure-complète-du-dépôt)
14. [Limites connues](#-limites-connues)
15. [Dépannage fréquent (Windows)](#-dépannage-fréquent-windows)
16. [Documentation et livrables](#-documentation-et-livrables)

---

## 🎯 Problématique et objectifs

La fraude au paiement en e-commerce représente un défi décisionnel typiquement Big Data :
* **Déséquilibre extrême des classes** : les fraudes simulées ne représentent que **2 à 3 %** des transactions (~2,75 % sur l'historique de test). L'exactitude (*accuracy*) est donc trompeuse (ne jamais alerter atteindrait déjà ~97 %).
* **Double contrainte temporelle** : scorer les transactions **en temps réel** (faible latence sur le flux Kafka) tout en consolidant et réentraînant le modèle sur un **historique batch** (60 000 transactions sur 90 jours).
* **Multi-devises et qualité des données** : normalisation des montants en euros (API Frankfurter), détection des doublons, montants aberrants et schémas invalides avant toute analyse.
* **Traçabilité et RGPD** : pseudonymisation bout en bout, gouvernance par catalogue, durées de conservation bornées et droit à l'effacement effectif (*art. 17*).

### Couverture du cahier des charges

| Volet | Implémentation |
| :--- | :--- |
| **Ingestion** | Apache Kafka 3.9.1 (KRaft), Kafka Connect (`FileStreamSource`), producteur continu/batch, API REST Frankfurter |
| **Lakehouse & Qualité** | Delta Lake (`delta-rs` 1.7.0), architecture Médaillon (Bronze/Silver/Gold), Great Expectations 1.3.14, table de quarantaine |
| **Analytics** | Cube analytique Spark SQL (`GROUP BY CUBE(month, country, currency, customer_segment)`) |
| **Machine Learning** | Spark MLlib 3.5.5 : comparaison Régression Logistique, Forêt Aléatoire (publiée) et GBT vs 2 baselines |
| **MLOps** | Apache Airflow (3 DAGs, `LocalExecutor`) + MLflow 2.19.0 (Tracking, artefacts, Registry alias `production`) |
| **Restitution** | Apache Superset (12 graphiques métier sur PostgreSQL `mart` RO) + Grafana 11.4.0 / Prometheus v2.55.1 (12 panneaux, 4 alertes) |
| **Gouvernance & RGPD** | Catalogue YAML enrichi automatiquement, lineage, double HMAC-SHA256, RBAC, rétention 7j/90j, effacement + `VACUUM` |

---

## 🏗️ Architecture globale (Lambda & Médaillon)

```text
[Historique CSV (60k tx, 90j)] ──(Batch)──────────┐
[API Frankfurter (taux EUR)]   ──(Batch/Cache)────┼─► [BRONZE] ─► [Contrôles + GX 1.3.14] ─► [SILVER] ─► [GOLD]
[Simulateur] ─► [Kafka Connect] ─► [Kafka 3.9.1] ─┘                     └─► Quarantaine                     │
                                        │                                                                   ├─► Spark MLlib ─► MLflow 2.19
                                        └──(Speed)──► [Spark Structured Streaming] ──► Score temps réel ────┼─► Cube Spark SQL
                                                      (mêmes règles transform/enrich/features)              └─► PostgreSQL (mart, 2e HMAC)
                                                                                                                    └─► Apache Superset (RO)
[exporter :9108 (Kafka, Delta, Airflow, MLflow)] ──► [Prometheus v2.55.1 (4 alertes)] ──► [Grafana 11.4.0 (12 panels)]
[Apache Airflow] : DAG fraud_pipeline (13 tâches, 02:00 UTC) | gouvernance_retention (03:30) | gouvernance_effacement (manuel)
```
[![Architecture diagram of walid-ysn/ecommerce-fraud-risk-platform](https://gitdiagram.com/walid-ysn/ecommerce-fraud-risk-platform/diagram.png)](https://gitdiagram.com/walid-ysn/ecommerce-fraud-risk-platform?utm_source=readme&utm_medium=picture)

### Pourquoi l'architecture Lambda ?
* **Chemin Batch** : traite l'historique complet (60 000 transactions), reconstruit Silver/Gold de manière déterministe, alimente le cube Spark SQL et réentraîne le modèle Spark MLlib.
* **Chemin Speed** : consomme le topic `transactions` via Spark Structured Streaming et réutilise **strictement les mêmes fonctions Python** (`transform`, `enrich`, `build_features`) pour limiter le risque de divergence métier.
* **Réconciliation** : la table `gold.reconciliation` compare quotidiennement les transactions Silver, celles scorées en batch et celles scorées en temps réel (écart moyen absolu mesuré : **0,0**).

---

## 🧰 Stack technique

| Catégorie | Technologies & versions |
| :--- | :--- |
| **Langage & Runtime** | Python 3.11, Java 17 (dans Docker pour Spark), Docker & Docker Compose |
| **Streaming & Ingestion** | Apache Kafka `3.9.1` (mode KRaft sans Zookeeper), Kafka Connect (`FileStreamSource`), `kafka-python-ng 2.2.2`, `requests 2.32.3` |
| **Lakehouse & Qualité** | Delta Lake via `deltalake (delta-rs) 1.7.0`, `pyarrow 19.0.1`, `pandas 2.1.4` (M2/M3) / `2.2.2` (M1), `numpy 1.26.4`, Great Expectations `1.3.14` |
| **Compute & ML** | PySpark `3.5.5` (Spark SQL Cube, Spark MLlib, Spark Structured Streaming) |
| **Orchestration & MLOps** | Apache Airflow (`LocalExecutor`), MLflow `2.19.0` (`mlflow-skinny`) |
| **Base de données & Serving** | PostgreSQL `16.6-alpine` (bases isolées par service + schéma `mart`), `SQLAlchemy 2.0.36`, `psycopg2-binary 2.9.10` |
| **BI & Observabilité** | Apache Superset, Prometheus `v2.55.1`, Grafana `11.4.0`, `prometheus-client 0.21.1` |
| **Gouvernance & Sécurité** | `PyYAML 6.0.2`, HMAC-SHA256 (double pseudonymisation), RBAC (4 rôles), `.env` généré localement |

> **Note sur les versions de `pandas`** : `requirements.txt` (M1) utilise `pandas==2.2.2`, tandis que `requirements-m2.txt` épingle `pandas==2.1.4` car `great-expectations==1.3.14` exige `pandas < 2.2`. `requirements-m3.txt` vient compléter `requirements-m2.txt` dans les images Docker M3.

---

## 📋 Prérequis

* **Docker Desktop** démarré et actif (avec au moins 8 Go de RAM alloués pour la stack `full` : Airflow, Spark, Superset, MLflow, Kafka, PostgreSQL, Prometheus, Grafana).
* **Python 3.11** (recommandé pour les scripts locaux et le lancement des tests unitaires).
* **Aucun Java local requis** si vous exécutez la chaîne via Docker Compose (Java 17 est embarqué dans les images `pipeline`, `speed` et `airflow`). Pour exécuter Spark localement sans Docker, installez Java 17.
* **Connexion Internet** recommandée pour interroger `api.frankfurter.dev` (sinon mode hors-ligne explicite `DEMO_APPROXIMATE_RATES=1`).

---

## ⚙️ Démarrage rapide

### 1️⃣ Plateforme complète M3 (recommandé)

#### Sous Windows (en un clic)
Avec Docker Desktop démarré, double-cliquez sur **`lancer_m3.bat`**. Ce script :
1. génère `.env` via `scripts\preparer_env.py` s'il n'existe pas encore (mots de passe aléatoires & clés HMAC) ;
2. construit les images Docker (`producer`, `speed`, `mlflow`, `airflow-init`, `superset-init`) avec retries automatiques ;
3. démarre la stack complète (`docker compose --profile full up -d --build`) ;
4. exécute la vérification de bout en bout (`monitoring.verify_platform`).

Pour arrêter la plateforme (en conservant les données dans les volumes Docker) : double-cliquez **`arreter_m3.bat`**.

#### En ligne de commande (PowerShell / Bash)
```powershell
# 1. Générer le fichier .env (une seule fois, ne jamais le versionner)
py -3.11 scripts\preparer_env.py

# 2. Démarrer toute la plateforme
docker compose --profile full up -d --build

# 3. Vérifier la santé et le flux de bout en bout
docker compose --profile full --profile verif run --rm --build verification

# 4. Vérifier l'état des conteneurs
docker compose --profile full ps
```

> **Mode démonstration hors réseau** : si `api.frankfurter.dev` est inaccessible et qu'aucun cache frais (≤ 7 jours) n'est présent, ajoutez `DEMO_APPROXIMATE_RATES=1` dans `.env` (utilise `data/sample/exchange_rates_fallback.json` avec traçabilité `source = local-sample-fallback`).

---

### 2️⃣ Mode M2 seul (Lakehouse, qualité, ML & streaming)

```powershell
# Windows : double-cliquer lancer_m2.bat (arrêt : arreter_m2.bat)
# Ou manuellement en local (Python 3.11 + Java 17) :
pip install -r requirements-m2.txt
python pipeline_medallion.py            # chaîne batch complète (Bronze -> Silver -> Gold -> ML -> Cube)
python -m pipeline.streaming_scoring    # chemin temps réel (Kafka requis)
python -m pipeline.report               # synthèse des métriques et contrôles qualité
```

Chaque étape est également exécutable individuellement (exactement comme dans le DAG Airflow) :
`pipeline.bronze_ingestion`, `pipeline.silver_transform`, `pipeline.gold_features`, `pipeline.cube`, `ml.train_model`, `mlops.log_mlflow`, `pipeline.scoring`, `serving.publish`, `governance.catalog`.

---

### 3️⃣ Mode M1 seul (Ingestion Kafka, Connect & historique)

```powershell
# Démarrer Kafka (KRaft) + Kafka Connect + producteur continu (2 tx/s, 1% invalides, 1% doublons)
docker compose --profile flux up -d --build

# Vérifier l'état du connecteur FileStreamSource
curl http://localhost:8083/connectors/transactions-file-source/status

# Vérification automatisée Windows
verifier_ingestion.bat

# Générer un historique batch reproductible (60 000 transactions, 90 jours, graine 7)
python -m ingestion.generate_history --rows 60000 --days 90 --seed 7

# Injecter un lot reproductible directement dans Kafka
python producer_transactions.py --count 1000 --seed 42

# Arrêter le flux
docker compose --profile flux down
```

#### Impact indicatif des volumes (producteur M1, mesures locales hors Kafka/Delta)

| Volume | Ancienne pause fixe (0,1 s/msg) | Génération + sérialisation JSON (actuelle) | Payload JSON brut |
|---:|---:|---:|---:|
| 1 000 tx | 1 min 40 s | ~0,015 s | ~0,25 Mo |
| 10 000 tx | 16 min 40 s | ~0,144 s | ~2,50 Mo |
| 100 000 tx | 2 h 46 min 40 s | ~0,990 s | ~25,05 Mo |

---

## 🌐 Interfaces web et accès

Tous les ports sont liés à `127.0.0.1` et configurables via `.env` (voir `.env.example` en cas de conflit de port).

| Service | Adresse locale | Comptes | Usage |
| :--- | :--- | :--- | :--- |
| **Apache Airflow** | http://localhost:8080 | Utilisateurs : `admin` (Admin) et `analyste` (Viewer). Mots de passe : `AIRFLOW_ADMIN_PASSWORD` et `AIRFLOW_VIEWER_PASSWORD` dans `.env` | Orchestration des 3 DAGs (`fraud_pipeline`, `gouvernance_retention`, `gouvernance_effacement`) |
| **MLflow** | http://localhost:5000 | *(sans auth en local)* | Suivi d'expériences (`fraude-transactions`), artefacts & Model Registry (`fraude_transactions`) |
| **Apache Superset** | http://localhost:8088/superset/dashboard/fraude/ | Utilisateurs : `admin` (Admin) et `analyste` (Analyste). Mots de passe : `SUPERSET_ADMIN_PASSWORD` et `SUPERSET_VIEWER_PASSWORD` dans `.env` | Tableau de bord métier « Pilotage du risque de fraude » (12 graphiques, SQL RO) |
| **Grafana** | http://localhost:3000 | Utilisateur : `admin`. Mot de passe : `GRAFANA_ADMIN_PASSWORD` dans `.env` | Dashboard temps réel (12 panneaux : débit Kafka, lag, DAG, fraîcheur, rejets, modèle) |
| **Prometheus** | http://localhost:9090/alerts | *(sans auth en local)* | Collecte métriques `exporter:9108` & 4 règles d'alerte |
| **Kafka Connect** | http://localhost:8083/connectors | *(REST local)* | Statut du connecteur `transactions-file-source` |

> Les mots de passe générés automatiquement se trouvent dans votre fichier local `.env` (exclu de Git).

---

## 🔍 Détail des composants

### M1 — Ingestion & Sources (`Walid`)
* **Générateur synthétique (`ingestion/synthetic.py`)** : 2 000 clients communs au batch et au flux (graine fixe `1234`), 6 devises compatibles Frankfurter (`EUR`, `GBP`, `USD`, `CHF`, `JPY`, `CAD`), 7 pays (`FR`, `DE`, `GB`, `US`, `CH`, `JP`, `CA`), 4 moyens de paiement, 8 catégories marchands. Environ **2 à 3 % de fraudes bruitées** (dont 15 % discrètes volontairement indétectables et des rafales frauduleuses).
* **Producteur Kafka (`producer_transactions.py`)** : mode lot reproductible (`--count`, `--seed`) ou continu (`--continuous`, `--rate`), avec injection contrôlée d'anomalies (`--invalid-rate`, `--duplicate-rate`) et sortie direct Kafka ou fichier JSONL pour Kafka Connect (`--output`).
* **Historique batch (`ingestion/generate_history.py` & `load_history.py`)** : 60 000 lignes sur 90 jours (`data/history/transactions_history_v1.csv`, préfixe `HIST-v1`), validation stricte des en-têtes/types/timestamps UTC/unicité.
* **API Frankfurter (`ingestion/exchange_rates.py`)** : taux REST base `EUR` sans clé, stratégie de repli **API → cache local ≤ 7 jours → fallback approximatif opt-in**.

### M2 — Lakehouse, Qualité, Analytics & ML (`Hiba`)
* **Couche Bronze** : ingestion incrémentale idempotente (`event_key`), conservation des messages bruts (même corrompus) et des métadonnées (`ingestion_timestamp`, source).
* **Qualité & Silver (`quality/rules.py`, `quality/expectations/validate.py`)** : 14 règles ligne à ligne (champs requis, plage montant `0,01`–`5 000 000`, horodatage valide/non futur, codes devise/pays/paiement/catégorie, `UK → GB`, version de schéma, label) + déduplication sur `transaction_id` + **porte Great Expectations 1.3.14 bloquante** avant écriture Silver. Lignes invalides placées en quarantaine (`silver.transactions_rejected`) avec motif.
* **Feature Engineering Gold (`pipeline/gold_features.py`)** : **14 variables numériques** (`amount_eur`, `log_amount`, `hour`, `day_of_week`, `is_night`, `tx_count_1h`, `tx_count_24h`, `amount_sum_24h`, `prior_tx_count`, `avg_amount_prior`, `amount_ratio`, `seconds_since_prev`, `is_new_country`, `is_new_payment_method`) et **4 catégorielles** (`merchant_category`, `payment_method`, `country`, `customer_segment`), calculées **strictement sur le passé du client** (zéro fuite temporelle).
* **Cube analytique (`pipeline/cube.py`)** : `GROUP BY CUBE(month, country, currency, customer_segment)` exécuté sous Spark SQL → `gold.cube_transactions`.
* **Machine Learning (`ml/train_model.py`, `evaluate_model.py`, `metrics.py`)** : pipeline Spark MLlib (`StringIndexer` → `OneHotEncoder` → `VectorAssembler` → `StandardScaler` → classifieur), classes pondérées, split temporel 70/15/15, sélection du modèle et du seuil sur la validation avec coût asymétrique (**FN = 10**, **FP = 1**).
* **Chemin Speed (`pipeline/streaming_scoring.py`)** : Spark Structured Streaming consommant Kafka (`startingOffsets=earliest`, `maxOffsetsPerTrigger=2000`), appliquant les mêmes fonctions que le batch et mettant à jour `gold.fraud_scoring`.

### M3 — Orchestration, MLOps, Restitution & Gouvernance (`Aliyaa`)
* **DAG principal `fraud_pipeline` (`dags/fraud_pipeline.py`)** : 13 tâches quotidiennes (`0 2 * * *`, `retries=2`, `timeout=30 min`) :
  ```text
  preparer_historique ─► ingerer_historique ─┐
                              ingerer_taux   ├─► appliquer_effacements ─► qualite_et_silver ─► tables_gold ─► cube_spark_sql ─► entrainer_modele ─┬─► suivi_mlflow
                              ingerer_kafka  ┘                                                                                                      └─► scorer_batch ─► publier_restitution ─► mettre_a_jour_catalogue
  ```
* **DAGs de gouvernance (`dags/governance.py`)** : `gouvernance_retention` (`30 3 * * *`) et `gouvernance_effacement` (déclenchement manuel avec validation regex `^[0-9a-f]{16,64}$`).
* **MLflow (`mlops/log_mlflow.py`)** : log idempotent des paramètres, version Delta, empreinte SHA-256 du CSV historique, métriques des runs enfants/baselines, artefacts modèle + rapports, enregistrement dans le Model Registry (`fraude_transactions`, alias `production`).
* **Serving (`serving/publish.py`)** : publication transactionnelle des tables Gold, rejets, résultats qualité et métriques modèle vers PostgreSQL (`mart`), avec **seconde pseudonymisation HMAC-SHA256** (`customer_ref`).
* **Superset (`dashboards/superset/provision.py`)** : provisionnement idempotent de 7 datasets et 12 graphiques (4 KPI Big Numbers, courbes, camembert risque, barres pays/segments, tables clients à risque, transactions suspectes, réconciliation, comparaison modèles, contrôles GX, catalogue).
* **Prometheus & Grafana (`monitoring/exporter.py`, `alerts.yml`, `monitoring.json`)** : collecte toutes les 15s (disponibilité, débit/lag Kafka, lignes/fraîcheur Delta, rejets, DAGs, métriques modèle) et **4 alertes** : `ComposantIndisponible`, `RetardTempsReel` (lag > 500), `DagEnEchec`, `GoldPerimee` (> 26h).

---

## 🗄️ Modèle de données

### Contrat du topic Kafka `transactions` (3 partitions, rétention 7 jours)

| Champ | Type | Description |
| :--- | :--- | :--- |
| `transaction_id` | string | Identifiant unique (clé de déduplication) |
| `customer_id_hash` | string | Pseudonyme HMAC-SHA256 tronqué (16 car. hex) |
| `amount` | float | Montant dans la devise d'origine |
| `currency` | string | `EUR`, `GBP`, `USD`, `CHF`, `JPY`, `CAD` |
| `country` | string | `FR`, `DE`, `GB`, `US`, `CH`, `JP`, `CA` |
| `payment_method` | string | `card`, `paypal`, `bank_transfer`, `wallet` |
| `merchant_category` | string | `grocery`, `fashion`, `electronics`, `travel`, `gaming`, `gift_cards`, `home`, `beauty` |
| `event_timestamp` | string | Date ISO 8601 en UTC |
| `is_fraud_simulated` | int (0/1) | Cible simulée (jamais une variable d'entrée ML) |
| `schema_version` | int | `1` |
| `source_system` | string | `simulator`, `history_csv` ou `synthetic_csv` |

### Inventaire des 13 tables Delta Lake

| Couche | Table | Description | Clé |
| :--- | :--- | :--- | :--- |
| **Bronze** | `bronze.batch_history_raw` | Historique CSV brut + horodatage d'ingestion | `event_key` |
| **Bronze** | `bronze.transactions_raw` | Messages Kafka bruts (même illisibles) | `topic-partition-offset` |
| **Bronze** | `bronze.exchange_rates_raw` | Taux de change bruts Frankfurter / fallback | `rate_date`, devises, source |
| **Silver** | `silver.transactions_clean` | Transactions typées, valides et dédupliquées | `transaction_id` |
| **Silver** | `silver.transactions_enriched` | Transactions converties en EUR | `transaction_id` |
| **Silver** | `silver.transactions_rejected` | Quarantaine avec motif de rejet | `event_key` |
| **Silver** | `silver.exchange_rates` | Un taux unique par date et devise | `rate_date`, `target_currency` |
| **Gold** | `gold.transaction_features` | 14 variables numériques + 4 catégorielles (passé strict) | `transaction_id` |
| **Gold** | `gold.fraud_scoring` | Probabilité, niveau de risque, version du modèle | `transaction_id` |
| **Gold** | `gold.customer_risk_features` | Profil client & score de risque 0–100 sur 30j | `customer_id_hash` |
| **Gold** | `gold.kpi_transactions` | KPI par jour, pays, devise, segment et canal | agrégat |
| **Gold** | `gold.cube_transactions` | Cube Spark SQL (`mois × pays × devise × segment`) | cellule |
| **Gold** | `gold.reconciliation` | Comparaison quotidienne batch vs temps réel | `day` |

---

## 📊 Résultats Machine Learning (Spark MLlib)

**Protocole** : 60 000 transactions synthétiques sur 90 jours (`seed=7`, ~2,75 % de fraude), découpage temporel **70 % / 15 % / 15 %** (42 000 train / 9 000 validation / 9 000 test contenant 260 fraudes), classes pondérées, seuil choisi sur la validation (coût `10 × FN + 1 × FP`).

### Résultats de référence sur le jeu de test (`docs/MODELE_M2.md`)

| Modèle | Précision | Rappel | F1 | PR-AUC | ROC-AUC | Détectées (TP) | Fausses alertes (FP) | Manquées (FN) | Coût |
| :--- |---:|---:|---:|---:|---:|---:|---:|---:|---:|
| Ne jamais alerter (baseline) | 0,000 | 0,000 | 0,000 | 0,029 | 0,500 | 0 | 0 | 260 | 2 600 |
| Règles métier (4 signaux) | 0,471 | 0,662 | 0,550 | 0,439 | 0,881 | 172 | 193 | 88 | 1 073 |
| Régression logistique | 0,422 | 0,869 | 0,568 | 0,775 | 0,944 | 226 | 310 | 34 | 650 |
| **Forêt aléatoire (publiée)** | **0,508** | **0,835** | **0,632** | **0,772** | **0,941** | **217** | **210** | **43** | **640** |
| GBT Classifier | 0,558 | 0,827 | 0,667 | 0,782 | 0,939 | 215 | 170 | 45 | 620 |

* La **Forêt Aléatoire** est publiée car elle obtient la meilleure **PR-AUC de validation** (0,773 vs 0,761 et 0,754).
* Lecture métier : **~84 % des fraudes simulées sont détectées**, et **~1 alerte sur 2 est une vraie fraude**.
* **Reproductibilité inter-machines** (vérification Docker Windows le 15/12/2026) : PR-AUC comprise entre **0,740 et 0,776** selon le modèle ; **309 transactions** scorées en temps réel avec un **écart moyen absolu de 0,0** par rapport au batch et 0 transaction manquante.

> ⚠️ Ces chiffres reflètent des données synthétiques et les règles de `ingestion/synthetic.py` : ils ne préjugent pas des performances sur de vraies fraudes bancaires.

---

## 🔒 Gouvernance, sécurité et conformité RGPD

* **Zéro donnée personnelle directe** : aucun nom, e-mail, téléphone, IP ou numéro de carte n'est généré ni accepté (`FORBIDDEN_FIELDS` dans `common/schema.py`).
* **Double pseudonymisation HMAC-SHA256** :
  1. À la source (M1) avec `PSEUDONYM_KEY` → `customer_id_hash` (dans le Lakehouse).
  2. À la restitution (M3) avec `SERVING_PSEUDONYM_KEY` → `customer_ref` (Superset ne voit jamais l'identifiant du Lakehouse).
* **Catalogue & lignage automatisés (`governance/catalog.yml` & `catalog.py`)** : propriétaire, classification, conservation, lecteurs, sources, schéma, volumes et version Delta exportés vers `reports/catalog.md` et PostgreSQL (`mart.catalog_*`).
* **RBAC & isolation PostgreSQL (`docker/postgres/init.sh`)** : une base et un rôle par service (`airflow`, `mlflow`, `superset`), plus `publisher` (écriture `mart`) et `bi_reader` (lecture seule `mart`).
* **Conservation & Droit à l'effacement (art. 17 RGPD)** :
  * Kafka : rétention **7 jours** (168 h).
  * Bronze flux & quarantaine : purge quotidienne après **90 jours** (`RETENTION_DAYS`, DAG `gouvernance_retention`).
  * Effacement client : DAG manuel `gouvernance_effacement` (mémorisation dans `governance.erasure_requests`, suppression dans 8 tables Delta + **`VACUUM`**, ré-application automatique à chaque run batch, reconstruction de la restitution).

---

## ✅ Tests automatisés et vérification

Le dépôt inclut **13 fichiers de tests** couvrant **71 tests unitaires et d'intégration** (ingestion, contrats, taux de change, Bronze, Silver/GX, Gold, métriques ML, streaming, orchestration/gouvernance M3) :

```powershell
# Lancer tous les tests unitaires
.\.venv\Scripts\python.exe -m unittest discover -s tests -v
```

| Fichier de test | Nb tests | Périmètre |
| :--- |---:| :--- |
| `test_producer_transactions.py` | 16 | Producteur Kafka, seeds, batch, continu, erreurs |
| `test_m3.py` | 10 | Serving, pseudonymisation, MLflow, rétention, effacement, catalogue, exporter |
| `test_exchange_rates.py` | 8 | API Frankfurter, cache 7j, fallback, couverture |
| `test_ingestion_flux.py` | 8 | Mode flux, doublons, anomalies injectées |
| `test_load_history.py` | 5 | Validation CSV historique & schéma |
| `test_pipeline_medallion.py` | 5 | Chaîne MVP Bronze/Silver/Gold |
| `test_bronze.py`, `test_gold.py` | 8 | Ingestion incrémentale, features sans fuite, KPI |
| `test_generate_history.py`, `test_ml_metrics.py`, `test_silver_quality.py` | 9 | Génération CSV, PR-AUC/seuils, règles qualité & GX |
| `test_ingestion_contract.py`, `test_streaming.py` | 2 | Contrat inter-sources & micro-batch Speed |

Vérification de bout en bout de la plateforme Docker :
```powershell
docker compose --profile full --profile verif run --rm --build verification
```

---

## 🎬 Démonstration en direct (10 minutes)

| # | Étape | Interface / Commande | Intervenant |
|---:| :--- | :--- | :--- |
| 1 | Services démarrés & sains | `docker compose --profile full ps` | **Aliyaa (M3)** |
| 2 | Flux Kafka continu & historique batch | Grafana « Débit Kafka » / Kafka Connect `:8083` | **Walid (M1)** |
| 3 | Lancement & statut du DAG principal | Airflow `fraud_pipeline` (`:8080`) | **Aliyaa (M3)** |
| 4 | Rejets qualité & motifs de quarantaine | Superset « Contrôles qualité » & Grafana « Rejets » | **Hiba (M2)** |
| 5 | Métriques, comparaison & artefact ML | MLflow `fraude-transactions` (`:5000`) | **Hiba (M2)** |
| 6 | KPI métier & réconciliation batch/speed | Superset dashboard `fraude` (`:8088`) | **Aliyaa (M3)** |
| 7 | Monitoring temps réel & alertes | Grafana (`:3000`) & Prometheus (`:9090/alerts`) | **Aliyaa (M3)** |
| 8 | Droit à l'effacement RGPD d'un client | Airflow `gouvernance_effacement` | **Aliyaa (M3)** |

---

## 📂 Structure complète du dépôt

```text
ecommerce-fraud-risk-platform-M3-v2/
├── docker-compose.yml              # Stack complète (profils : flux, m2, full, verif)
├── .env.example                    # Modèle des secrets et ports configurables
├── lancer_m2.bat / arreter_m2.bat  # Lancement / arrêt rapide M2 (Windows)
├── lancer_m3.bat / arreter_m3.bat  # Lancement / arrêt complet M3 (Windows)
├── verifier_ingestion.bat          # Vérification automatisée Kafka & Connect
├── requirements*.txt               # Dépendances épinglées (M1, M2, M3)
├── producer_transactions.py        # Producteur Kafka synthétique (batch / continu)
├── pipeline_medallion.py           # Point d'entrée de la chaîne batch complète
├── common/                         # config.py, lake.py (delta-rs + lock), schema.py
├── ingestion/                      # synthetic.py, generate_history.py, load_history.py,
│                                   # exchange_rates.py, connect/*.properties
├── pipeline/                       # bronze_ingestion, silver_transform, gold_features,
│                                   # cube, scoring, streaming_scoring, report
├── quality/                        # rules.py & expectations/validate.py (Great Expectations)
├── ml/                             # spark.py, features.py, metrics.py, evaluate_model.py, train_model.py
├── mlops/                          # log_mlflow.py (Tracking & Model Registry)
├── serving/                        # publish.py (Delta Gold -> PostgreSQL mart + 2e HMAC)
├── dags/                           # fraud_pipeline.py (13 tâches) & governance.py (2 DAGs RGPD)
├── governance/                     # catalog.yml, catalog.py, retention.py, erase.py
├── monitoring/                     # exporter.py (:9108), verify_platform.py, prometheus/*.yml
├── dashboards/                     # superset/ (provision, config) & grafana/ (provisioning, json)
├── docker/                         # Dockerfiles (airflow, mlflow, pipeline, producer, superset) & postgres/init.sh
├── scripts/                        # preparer_env.py (génération sécurisée du .env)
├── data/                           # sample/ (CSV & fallback JSON), inbox/ (Connect), history/, cache/
├── lakehouse/                      # Tables Delta Lake (bronze / silver / gold)
├── tests/                          # 13 fichiers, 71 tests unitaires et d'intégration
└── docs/                           # Documentation détaillée M1/M2/M3/RGPD + livrables finaux
    ├── INGESTION_M1.md
    ├── LAKEHOUSE_M2.md
    ├── MODELE_M2.md
    ├── PLATEFORME_M3.md
    ├── GOUVERNANCE_RGPD.md
    ├── RAPPORT_SOUTENANCE.md
    └── livrables/                  # Rapport Word, Présentation PowerPoint, Fiche contributions
```

---

## ⚠️ Limites connues

* **Données 100 % synthétiques** : le modèle réapprend les règles bruitées du simulateur ; il ne mesure pas la performance sur de vraies fraudes.
* **Infrastructure mono-machine** : un seul broker Kafka (1 réplique), volumes de quelques dizaines de milliers de lignes ; `pandas` traite les tables Silver/Gold tandis que Spark gère le ML, le cube et le streaming.
* **Taux de change non historiques** : l'API Frankfurter retourne le dernier jour ouvré et ne couvre pas le `MAD`.
* **Labels immédiats & absence de MLOps avancé** : pas de délai de chargeback simulé, pas de validation glissante/optimisation d'hyperparamètres, pas de suivi de dérive (*drift*) ni de réentraînement adaptatif.
* **Sécurité & RGPD hors périmètre démo** : pas de TLS ni d'authentification Kafka/MLflow/Prometheus, pas de chiffrement au repos, l'effacement ne réécrit pas le topic Kafka (expiré après 7j) ni le CSV source. En production, il faudrait une base légale, une AIPD/DPIA, et un recours humain systématique (**RGPD art. 22**).

---

## 🛠️ Dépannage fréquent (Windows)

* **`port is already allocated`** : un port est déjà utilisé ; ajoutez par exemple `GRAFANA_PORT=3001` ou `AIRFLOW_PORT=8081` dans `.env` et relancez.
* **Erreur `.env` manquant** : lancez `py -3.11 scripts\preparer_env.py` avant `docker compose`.
* **`ModuleNotFoundError` en local** : utilisez `.venv` avec `pip install -r requirements.txt` (M1) ou `requirements-m2.txt` (M2).
* **API Frankfurter inaccessible** : ajoutez `DEMO_APPROXIMATE_RATES=1` dans `.env` pour une démo hors ligne.
* **Réinitialisation complète des conteneurs** : `docker compose --profile full down -v` *(attention : supprime les volumes persistants)*.

---

## 📚 Documentation et livrables

* **Ingestion (M1)** : [docs/INGESTION_M1.md](docs/INGESTION_M1.md)
* **Lakehouse & Qualité (M2)** : [docs/LAKEHOUSE_M2.md](docs/LAKEHOUSE_M2.md)
* **Modèle ML & Limites (M2)** : [docs/MODELE_M2.md](docs/MODELE_M2.md)
* **Plateforme M3 & Démo** : [docs/PLATEFORME_M3.md](docs/PLATEFORME_M3.md)
* **Gouvernance & RGPD** : [docs/GOUVERNANCE_RGPD.md](docs/GOUVERNANCE_RGPD.md)
* **Rapport technique (Word, 15–20 pages)** : [docs/livrables/Rapport_Technique_Detection_Fraude.docx](docs/livrables/Rapport_Technique_Detection_Fraude.docx)
* **Support de soutenance (PowerPoint, 15 diapositives)** : [docs/livrables/Soutenance_Detection_Fraude.pptx](docs/livrables/Soutenance_Detection_Fraude.pptx)
* **Fiche de contribution individuelle** : [docs/livrables/Fiche_Contribution_Individuelle.docx](docs/livrables/Fiche_Contribution_Individuelle.docx) ([version Markdown](docs/livrables/Fiche_Contribution_Individuelle.md))
