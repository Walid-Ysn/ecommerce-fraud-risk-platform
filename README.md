# 🚀 MVP — Plateforme Décisionnelle Big Data (Architecture Lambda & Médaillon)

Ce prototype (MVP) valide la faisabilité technique d'une chaîne décisionnelle de bout en bout croisant un **flux temps réel de transactions** (Apache Kafka) et un **référentiel externe de taux de change** (API Frankfurter), avec stockage Lakehouse en **Delta Lake** selon une architecture **Médaillon (Bronze, Silver, Gold)**.

---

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

Vérifiez que le conteneur `mvp-kafka` est bien actif :
```bash
docker ps
```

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

---

## 📂 Structure du Dépôt

```text
mvp-bigdata/
├── docker-compose.yml          # Déploiement Apache Kafka (KRaft)
├── requirements.txt            # Dépendances Python (pandas, PyArrow, delta-rs, Kafka, Requests)
├── producer_transactions.py    # Générateur Kafka synthétique, volume et seed configurables
├── pipeline_medallion.py       # Pipeline Python ETL (API Frankfurter + Kafka -> Delta Lake)
├── README.md                   # Documentation d'installation et d'exécution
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
