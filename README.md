# 🚀 MVP — Plateforme Décisionnelle Big Data (Architecture Lambda & Médaillon)

Ce prototype (MVP) valide la faisabilité technique d'une chaîne décisionnelle de bout en bout croisant un **flux temps réel de transactions** (Apache Kafka) et un **référentiel externe de taux de change** (API Frankfurter), avec stockage Lakehouse en **Delta Lake** selon une architecture **Médaillon (Bronze, Silver, Gold)**.

---

## Partie M3 : plateforme complète (Airflow, MLflow, Superset, Grafana, RGPD)

Docker Desktop démarré, double-cliquer `lancer_m3.bat`. Détails :
[docs/PLATEFORME_M3.md](docs/PLATEFORME_M3.md),
[docs/GOUVERNANCE_RGPD.md](docs/GOUVERNANCE_RGPD.md),
[docs/RAPPORT_SOUTENANCE.md](docs/RAPPORT_SOUTENANCE.md).

## Partie M2 : Lakehouse, qualité et modèle

Double-cliquer `lancer_m2.bat` (Docker Desktop démarré). Détails :
[docs/LAKEHOUSE_M2.md](docs/LAKEHOUSE_M2.md) (tables, qualité, lancement) et
[docs/MODELE_M2.md](docs/MODELE_M2.md) (métriques et limites).

## 🏗️ Architecture du MVP

```text
[Simulateur Transactions] ──(Temps Réel)──► [Apache Kafka] ──┐
                                                             ├──► [Python + pandas] ──► [Bronze] ──► [Silver] ──► [Gold]
[API Frankfurter (REST)]  ────(Batch)─────► [Python ETL]  ───┘                     (Delta Lake via delta-rs)
```

* **Bronze :** Ingestion brute et horodatée des taux de change (`api.frankfurter.dev`) et des événements Kafka (`transactions`).
* **Silver :** Contrôles qualité (montants positifs, champs non nuls), pseudonymisation RGPD (SHA-256) et conversion des devises en **EUR**.
* **Gold :** Agrégation métier par pays et devise (Chiffre d'Affaires, panier moyen, alertes fraude).

---

## 📥 Ingestion (membre 1)

Kafka Connect, flux continu, historique batch, schéma des événements et passage de
relais sont décrits dans [docs/INGESTION_M1.md](docs/INGESTION_M1.md).

```bash
docker compose --profile flux up -d --build   # Kafka, Connect et flux continu
python -m ingestion.generate_history          # historique de 60 000 transactions
```

---

## 📋 Prérequis

Avant de lancer le projet, assurez-vous d'avoir installé :
* **Docker Desktop** (démarré et actif)
* **Python 3.11** (recommandé pour les versions de dépendances épinglées)
* **Aucune installation de Java requise** : le pipeline utilise Python et delta-rs, sans Spark/JVM.

---

## ⚙️ Installation et Démarrage Rapide

### 1. Démarrer l'infrastructure Kafka
Dans le dossier racine du projet, lancez le conteneur Kafka (mode KRaft sans Zookeeper) :

```bash
docker compose up -d
```

Le conteneur possède un healthcheck qui vérifie que le broker répond aux commandes Kafka. Vérifiez son état (il peut apparaître `starting` quelques secondes au premier démarrage) :
```bash
docker compose ps
```
Le producteur attend jusqu’à 60 secondes la disponibilité des métadonnées du topic `transactions` avant le premier envoi. Si Kafka ne devient pas prêt, il s’arrête avec des commandes de diagnostic au lieu de commencer à publier.

Pour consulter les logs et l’état du broker :
```bash
docker compose logs --tail=100 kafka
docker compose ps kafka
```
Ces commandes de contrôle sont identiques sous PowerShell, Linux et macOS. Pour suivre les logs en direct, utilisez `docker compose logs -f kafka` et interrompez avec `Ctrl+C`.

Si le service est `unhealthy` ou ne démarre pas, consultez d’abord les logs; ne relancez pas le producteur tant que le broker n’est pas opérationnel.

### 2. Créer et configurer l'environnement virtuel (`venv`)

#### 🪟 Sur Windows (PowerShell)
```powershell
# Créer l'environnement virtuel avec Python 3.11
py -3.11 -m venv .venv

# Mettre à jour pip et installer les dépendances dans le venv
.\.venv\Scripts\python.exe -m pip install --upgrade pip
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```
Si `.venv` existe déjà et a été créé avec une autre version de Python, supprimez-le avant de le recréer : un environnement virtuel conserve la version de Python utilisée à sa création.

#### 🐧 Sur Linux / macOS
```bash
# Créer et activer l'environnement virtuel
python3.11 -m venv .venv
source .venv/bin/activate

# Installer les dépendances
pip install --upgrade pip
pip install -r requirements.txt
```

---

## ▶️ Exécution du Pipeline

### Étape 1 : Générer des transactions synthétiques vers Kafka
Le producteur publie par défaut 50 transactions pour un test rapide. `--count` permet de choisir le volume et `--seed` fixe les données produites. Le topic `transactions` et les champs attendus par le pipeline sont conservés; `schema_version` et `source_system` sont ajoutés.

* **Windows :**
  ```powershell
  # Test rapide (50 transactions par défaut)
  .\.venv\Scripts\python.exe producer_transactions.py

  # Volumes progressifs; utilisez un seed différent pour un nouveau lot distinct
  .\.venv\Scripts\python.exe producer_transactions.py --count 1000 --seed 42
  .\.venv\Scripts\python.exe producer_transactions.py --count 10000 --seed 42
  .\.venv\Scripts\python.exe producer_transactions.py --count 100000 --seed 42
  ```
* **Linux / macOS :**
  ```bash
  # Test rapide (50 transactions par défaut)
  python producer_transactions.py

  # Volumes progressifs
  python producer_transactions.py --count 1000 --seed 42
  python producer_transactions.py --count 10000 --seed 42
  python producer_transactions.py --count 100000 --seed 42
  ```

Le même nombre et la même graine reproduisent exactement le même lot, horodatages compris; les identifiants sont uniques dans le lot et stables lors de son rejeu. Changez la graine pour obtenir un lot distinct. L’envoi se fait sans pause artificielle, par lots bornés, et attend les accusés de livraison; le producteur est fermé même en cas d’erreur ou d’interruption avec `Ctrl+C`.

Pour un flux continu directement vers le topic Kafka existant, utilisez `--continuous`. Le débit est limité par `--rate` (transactions/seconde); `--count` peut borner une démonstration. Les messages conservent le schéma `TX-v2` consommé actuellement, ont un horodatage UTC à l’émission et des identifiants distincts par exécution. Le producteur attend chaque accusé et se ferme proprement sur `Ctrl+C` ou `SIGTERM`.

* **Windows :**
  ```powershell
  # Démonstration bornée
  .\.venv\Scripts\python.exe producer_transactions.py --continuous --rate 2 --count 10

  # Flux continu jusqu'à Ctrl+C
  .\.venv\Scripts\python.exe producer_transactions.py --continuous --rate 2
  ```
* **Linux / macOS :**
  ```bash
  python producer_transactions.py --continuous --rate 2 --count 10
  python producer_transactions.py --continuous --rate 2
  ```

#### Impact indicatif des volumes

| Transactions | Temps minimum avec l’ancienne pause de 0,1 s/message | Génération + sérialisation JSON mesurée localement | Payload JSON brut mesuré |
|---:|---:|---:|---:|
| 1 000 | 1 min 40 s | ~0,015 s | ~0,25 Mo |
| 10 000 | 16 min 40 s | ~0,144 s | ~2,50 Mo |
| 100 000 | 2 h 46 min 40 s | ~0,990 s | ~25,05 Mo |

Les mesures locales ci-dessus couvrent uniquement la génération et la sérialisation JSON, sans Kafka ni écriture Delta; elles varient selon la machine. Les anciennes durées sont le temps perdu dans la pause fixe et non le débit garanti du producteur actuel. L’envoi par lots supprime cette attente artificielle, mais le temps réel dépend du broker, de Docker, du disque et de la compression. Le payload mesuré est non compressé : Kafka ajoute ses métadonnées et index, les tables Delta ajoutent leur propre stockage, et la compression configurée peut réduire la taille sur disque. Mesurez le temps de bout en bout sur votre machine avec `Measure-Command { .\.venv\Scripts\python.exe producer_transactions.py --count 10000 --seed 42 }` sous PowerShell ou `time python producer_transactions.py --count 10000 --seed 42` sous Linux/macOS.

### Étape 2 : Exécuter le traitement Lakehouse (Bronze → Silver → Gold)
Ce script interroge l'API Frankfurter, consomme le topic Kafka et génère les tables Delta Lake dans `./lakehouse/` :

* **Windows :**
  ```powershell
  .\.venv\Scripts\python.exe pipeline_medallion.py
  ```
* **Linux / macOS :**
  ```bash
  python pipeline_medallion.py
  ```

#### Taux de change : cache et limites
Le pipeline demande les taux Frankfurter avec EUR comme devise de base. Il conserve la date du taux et sa devise de base dans Bronze. Si l’API est indisponible ou renvoie une réponse invalide/incomplète, le client utilise `data/cache/exchange_rates_latest.json` seulement si ce cache est valide et âgé de 7 jours calendaires au maximum. La provenance indique alors `api.frankfurter.dev-cache`. Sans cache valide, le pipeline s’arrête par défaut; les taux approximatifs versionnés dans `data/sample/exchange_rates_fallback.json` ne sont utilisés qu’avec l’option explicite de démonstration décrite ci-dessous. Si une devise manque partout, il s’arrête avec une erreur explicite plutôt que de perdre silencieusement des lignes à la jointure.

Le cache est créé automatiquement, ignoré par Git et peut être supprimé sans affecter le code; il ne contient que des taux publics et leur date de récupération. Frankfurter renvoie le dernier jour ouvré, pas nécessairement la date de chaque transaction historique : la conversion utilise donc un taux récent et ne constitue pas un recalcul historique exact.

Par défaut, si l’API et le cache frais sont indisponibles, le pipeline s’arrête. Pour une démonstration explicitement hors réseau seulement, vous pouvez autoriser le fichier de taux approximatifs fourni :

```powershell
.\.venv\Scripts\python.exe pipeline_medallion.py --demo-approximate-rates
```

Le même argument fonctionne sous Linux/macOS (`python pipeline_medallion.py --demo-approximate-rates`). La provenance `local-sample-fallback` et un avertissement identifient ces lignes; ne vous servez pas des résultats pour une décision métier. Cette option ne remplace jamais l’API ni un cache valide et n’est pas activée par défaut.

Frankfurter ne fournit pas le taux MAD. Pour éviter des conversions manquantes, le générateur synthétique utilise uniquement des devises proposées par cette API. Les lots sont identifiés par le préfixe `TX-v3-` afin que le même seed ne réutilise pas les identifiants des anciens payloads. Les anciens messages Kafka en MAD ne sont pas supprimés; s’ils sont relus, le contrôle de couverture des taux les signalera et arrêtera le pipeline. Ils doivent être traités explicitement avant un retraitement complet.

### Charger l’historique batch (interface d’ingestion)
Le dépôt fournit un petit CSV **entièrement synthétique** dans `data/sample/transactions_history.csv`. Il ne contient pas de données personnelles réelles et sert à vérifier le contrat batch. Le lecteur valide les en-têtes, types, timestamps UTC et unicité de `transaction_id`, puis retourne des événements Python compatibles avec les champs utilisés par Silver.

* **Windows :**
  ```powershell
  .\.venv\Scripts\python.exe ingestion\load_history.py
  # Pour un autre fichier conforme au même schéma
  .\.venv\Scripts\python.exe ingestion\load_history.py chemin\vers\historique.csv
  ```
* **Linux / macOS :**
  ```bash
  python ingestion/load_history.py
  # Pour un autre fichier conforme au même schéma
  python ingestion/load_history.py chemin/vers/historique.csv
  ```

Le CSV doit inclure `transaction_id`, `customer_id_hash`, `amount`, `currency`, `country`, `event_timestamp` (ISO 8601 avec fuseau UTC) et `is_fraud_simulated` (0 ou 1). `schema_version` et `source_system` sont facultatifs; le lecteur fournit des valeurs par défaut s’ils sont absents. Les colonnes supplémentaires sont conservées. Pour le rejouer, relancez la même commande : le lecteur renvoie les mêmes événements dans le même ordre.

Un historique synthétique reproductible de 60 000 transactions peut être généré sans l’ajouter au dépôt :

* **Windows :** `.\.venv\Scripts\python.exe -m ingestion.generate_history --rows 60000 --days 90 --seed 7`
* **Linux / macOS :** `python -m ingestion.generate_history --rows 60000 --days 90 --seed 7`

Le fichier est écrit dans `data/history/transactions_history_v1.csv` (ignoré par Git). Réutiliser les mêmes paramètres produit le même CSV; `--output` permet d’indiquer un autre chemin. Le générateur utilise le schéma synthétique actuel et des identifiants batch `HIST-v1`.

`with_ingestion_metadata` ajoute `ingestion_ts` à une copie de chaque événement sans modifier la source.

Le pipeline Bronze charge l’historique et le flux de façon incrémentale; Silver, Gold et les scores sont ensuite recalculés à partir des données ingérées ([docs/LAKEHOUSE_M2.md](docs/LAKEHOUSE_M2.md)).

### Vérifier les contrats et l’ingestion
Pour vérifier les transformations et les contrats sans écrire dans le Lakehouse, exécutez les tests :

* **Windows :**
  ```powershell
  .\.venv\Scripts\python.exe -m unittest discover -s tests -v
  ```
* **Linux / macOS :**
  ```bash
  python -m unittest discover -s tests -v
  ```

Le test d’intégration vérifie que les événements synthétiques du producteur et ceux du CSV partagent les champs requis par Silver, et qu’ils peuvent traverser la même transformation avec des taux couvrants. Pour un essai Kafka réel, démarrez le broker, vérifiez `docker compose ps`, puis lancez le producteur avec un seed distinct pour créer un nouveau lot. Le producteur attend le broker et confirme la livraison; les tests unitaires couvrent également le timeout et les erreurs réseau simulées.

Ce scénario valide les interfaces. La chaîne complète (CSV historique et flux Kafka) se lance avec `pipeline_medallion.py` : Bronze est alimentée de façon incrémentale, Silver et Gold sont reconstruites.

---

## 📂 Structure du Dépôt

```text
mvp-bigdata/
├── docker-compose.yml          # Déploiement Apache Kafka (KRaft)
├── requirements.txt            # Dépendances Python (pandas, PyArrow, delta-rs, Kafka, Requests)
├── producer_transactions.py    # Générateur Kafka synthétique, volume et seed configurables
├── ingestion/
│   ├── exchange_rates.py       # Taux Frankfurter avec cache local borné
│   ├── generate_history.py     # Génération reproductible du CSV batch
│   └── load_history.py         # Validation et chargement du CSV historique en mémoire
├── pipeline_medallion.py       # Pipeline Python ETL (API Frankfurter + Kafka -> Delta Lake)
├── README.md                   # Documentation d'installation et d'exécution
├── tests/
│   ├── test_exchange_rates.py
│   ├── test_generate_history.py
│   ├── test_ingestion_contract.py
│   ├── test_load_history.py
│   ├── test_pipeline_medallion.py
│   └── test_producer_transactions.py
├── data/sample/
│   ├── transactions_history.csv # Exemple synthétique de données batch
│   └── exchange_rates_fallback.json # Taux approximatifs opt-in pour démo hors réseau
├── data/history/                # CSV générés, ignorés par Git
├── data/cache/                 # Cache local des taux, ignoré par Git
└── lakehouse/                  # (Généré automatiquement) Tables Delta Bronze / Silver / Gold
```

---

## 🛠️ Résolution des problèmes fréquents (Windows)

* **`ModuleNotFoundError` pour `kafka`, `deltalake` ou `pandas` :** Installez les dépendances dans `.venv` avec `.\.venv\Scripts\python.exe -m pip install -r requirements.txt`.
* **Erreur `JAVA_HOME is not set` :** Le pipeline actuel n'utilise ni Spark ni Java. Vérifiez que vous exécutez bien le `pipeline_medallion.py` de ce dépôt et que les changements sont enregistrés. Java n'est pas nécessaire sur Windows ; Kafka est lancé dans Docker.

---

## 🧹 Arrêt et Nettoyage

Pour arrêter le conteneur Kafka après vos tests :
```bash
docker compose down
```
