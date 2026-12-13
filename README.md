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

### Étape 1 : Générer le flux temps réel vers Kafka
Ce script simule 50 transactions internationales multi-devises avec anonymisation RGPD des identifiants clients :

* **Windows :**
  ```powershell
  .\.venv\Scripts\python.exe producer_transactions.py
  ```
* **Linux / macOS :**
  ```bash
  python producer_transactions.py
  ```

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
├── producer_transactions.py    # Générateur de flux temps réel + hashage RGPD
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
