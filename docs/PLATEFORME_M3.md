# Partie M3 : orchestration, suivi, restitution

## 1. Lancer toute la plateforme (Windows, Docker Desktop démarré)

Double-cliquer `lancer_m3.bat`, ou en PowerShell à la racine du projet :

```powershell
py -3.11 scripts\preparer_env.py          # une seule fois : crée .env
docker compose --profile full up -d --build
docker compose --profile full --profile verif run --rm --build verification
docker compose --profile full ps
```

Arrêter : `arreter_m3.bat` (les données restent dans les volumes Docker).

Hors réseau uniquement : mettre `DEMO_APPROXIMATE_RATES=1` dans `.env`.

## 2. Interfaces

| Adresse | Outil | Compte |
|---|---|---|
| http://localhost:8080 | Airflow | admin ou analyste |
| http://localhost:5000 | MLflow | - |
| http://localhost:8088/superset/dashboard/fraude/ | Superset (métier) | admin ou analyste |
| http://localhost:3000 | Grafana (temps réel) | admin |
| http://localhost:9090/alerts | Prometheus (alertes) | - |

Les mots de passe sont dans le fichier `.env`. Si un port est déjà pris
(`port is already allocated`), ajouter par exemple `GRAFANA_PORT=3001` dans `.env`
(voir `.env.example`) et adapter l'adresse.

## 3. Composants

```
Airflow ──> ingestion ─> Silver ─> Gold ─> modèle ─> scores ─> PostgreSQL (mart) ─> Superset
                                              └──> MLflow
exporter (Kafka, Delta, DAG, modèle) ─> Prometheus ─> Grafana
```

- `dags/fraud_pipeline.py` : 13 tâches, chaque nuit à 02:00, et une fois au
  premier démarrage. Chaque tâche appelle un module de M1 ou M2.
- `mlops/log_mlflow.py` : paramètres, version des données, métriques, artefact et
  registre (`fraude_transactions`, alias `production`).
- `serving/publish.py` : copie des tables Gold vers PostgreSQL.
- `dashboards/` : tableau de bord Superset et monitoring Grafana, créés
  automatiquement.
- `monitoring/` : exporter, règles d'alerte, contrôle de bout en bout.

## 4. Démonstration finale (10 minutes)

| # | Montrer | Où | Qui |
|---|---|---|---|
| 1 | Services démarrés | `docker compose --profile full ps` | Aliaa |
| 2 | Flux Kafka et historique | Grafana « Débit Kafka », `docs/INGESTION_M1.md` | Walid |
| 3 | Lancer le DAG et lire son statut | Airflow `fraud_pipeline` | Aliaa |
| 4 | Rejets et contrôles qualité avec leur motif | Superset, table « Contrôles qualité » ; Grafana « Rejets » | Hiba |
| 5 | Métriques et artefact du modèle | MLflow `fraude-transactions` | Hiba |
| 6 | KPI métier et réconciliation batch / temps réel | Superset | Aliaa |
| 7 | Monitoring temps réel | Grafana | Aliaa |
| 8 | Effacement d'un client | Airflow `gouvernance_effacement` | Aliaa |

Préparer la plateforme au moins 30 minutes avant (le premier run est long).

## 5. Limites à annoncer

Données synthétiques, une seule machine, un seul broker Kafka, volume de quelques
dizaines de milliers de lignes, labels connus immédiatement, pas de TLS. Ce n'est
pas un système prêt pour la production.
