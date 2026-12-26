# Cahier des charges – Projet Processus Decisionnel BigData

## 1. Contexte et objectifs

Vous construisez une plateforme décisionnelle de bout en bout, de l'ingestion des données à leur restitution, sur un cas métier que vous choisissez.

Vous devez couvrir les volets suivants:

- **Ingestion** : alimenter votre plateforme en flux avec Kafka Connect, Debezium ou NiFi.
- **Lakehouse et qualité** : stocker vos données en Delta Lake (ou Iceberg) et contrôler leur qualité avec Great Expectations.
- **Analytics** : exposer un cube analytique avec Spark SQL ou équivalent.
- **Machine Learning** : entraîner et évaluer au moins un modèle Spark MLlib, avec du feature engineering sur votre cas métier.
- **MLOps** : orchestrer toute la chaîne dans un DAG Airflow, avec suivi MLflow.
- **Restitution** : présenter un dashboard métier (Superset ou équivalent) et un monitoring temps réel (Grafana).
- **Gouvernance** : mettre en place un catalogue de métadonnées, la sécurité et la conformité RGPD.

## 2. Trinômes et choix du sujet

Vous choisissez librement votre sujet, mais il doit être validé avant que vous commenciez le développement.

**Trinômes** : vous travaillez à trois et vous vous répartissez explicitement les rôles : ingestion, lakehouse et qualité ; analytics et ML ; orchestration, visualisation et gouvernance.

**Fiche de proposition (1 page) à remettre pour validation :**

1. Titre et problème métier à résoudre (ex. churn, détection de fraude, maintenance prédictive, recommandation, suivi IoT).
2. Sources de données : nature, volumétrie estimée, mode d'accès (fichiers, base relationnelle, API, flux). Vous devez avoir au moins une source en flux ou en CDC.
3. Votre choix d'architecture, **Lambda ou Kappa**, justifié par le cas métier.
4. La question prédictive ou analytique et les indicateurs de décision visés.
5. Les données personnelles éventuelles et les mesures RGPD prévues.
6. La répartition des rôles et la stack envisagée.

**Pour être validé, votre sujet doit remplir ces critères :**

- des données réelles ou réalistes, d'un volume qui justifie un traitement distribué ;
- une dimension batch et une dimension temps réel ;
- un cas ML exploitable avec Spark MLlib ;
- une faisabilité sur vos ressources (Docker Compose en local) ;
- un sujet distinct de celui des autres groupes : pas de doublon sans accord préalable.

## 3. Architecture imposée : Lambda ou Kappa, organisée en médaillon

Vous choisissez **Lambda ou Kappa** et vous justifiez ce choix. Dans les deux cas, vos données doivent traverser les trois couches du médaillon (Bronze, Silver, Gold) sur un lakehouse Delta Lake ou Iceberg.

|                             | Lambda                                                                                  | Kappa                                                                   |
| --------------------------- | --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------- |
| Principe                    | Deux chemins : batch (historique) et speed (temps réel), fusionnés en couche de service | Un seul chemin, tout est flux ; le retraitement rejoue le journal Kafka |
| Ce que vous devez démontrer | Les deux chemins et leur réconciliation dans Gold                                       | Le rejeu (reprocessing) depuis Kafka après changement de logique        |
| Adapté quand                | Gros historique + besoin de faible latence                                              | Données nativement événementielles, logique unique batch/stream         |
| Risque à traiter            | Dupliquer la logique métier dans deux codes                                             | Durée de rétention et coût du rejeu                                     |

**Les couches du médaillon :**

- **Bronze** : vos données brutes, telles que reçues (Kafka, CDC, fichiers), sans perte, avec horodatage d'ingestion et source.
- **Silver** : des données nettoyées, dédupliquées, typées et conformes ; vos contrôles Great Expectations s'appliquent à l'entrée de cette couche.
- **Gold** : des tables agrégées orientées métier (cube, features ML, indicateurs), consommées par le SQL, le ML et le dashboard.

Votre rapport doit contenir un schéma d'architecture (composants, flux, couches) et la justification de votre choix Lambda ou Kappa, avec ses limites.

## 4Livrables finaux

1. Un dépôt Git avec README, docker-compose et jeu de données ou script de génération.
2. Un rapport technique (15 à 20 pages) : problématique, architecture et justification, choix techniques, résultats ML, gouvernance et RGPD, limites.
3. Un support de soutenance (10 à 15 diapositives).
4. Une démonstration en direct de la chaîne complète, de l'ingestion au dashboard.
5. Une fiche de contribution individuelle (qui a fait quoi).