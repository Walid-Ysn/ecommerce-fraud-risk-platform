# Gouvernance, sécurité et RGPD

## 1. Nature des données

| Donnée | Nature | Personnelle ? |
|---|---|---|
| Transactions (historique et flux) | **synthétiques**, générées par l'équipe | non en réalité ; traitées comme si elles l'étaient |
| Taux de change | publiques (API Frankfurter) | non |
| `customer_id_hash` | pseudonyme HMAC-SHA256 tronqué | oui, dans un cas réel (une pseudonymisation n'est pas une anonymisation) |

Aucun nom, e-mail ou numéro de carte n'est généré, publié dans Kafka ou stocké.

## 2. Catalogue et provenance

`governance/catalog.yml` décrit chaque table (responsable, classification,
conservation, lecteurs, sources). La tâche `mettre_a_jour_catalogue` y ajoute le
schéma, le volume, la version Delta et la date lus dans les tables, puis publie
`reports/catalog.md` et `mart.catalog_tables / catalog_columns / catalog_lineage`.
MLflow garde pour chaque modèle la version Delta des données et l'empreinte de
l'historique.

## 3. Pseudonymisation

1. À la source : le producteur publie un pseudonyme (clé `PSEUDONYM_KEY`).
2. À la restitution : un second HMAC avec `SERVING_PSEUDONYM_KEY` produit
   `customer_ref`. Superset et Grafana ne voient jamais l'identifiant du lakehouse.

Limite : qui détient la clé et les identifiants d'origine peut refaire le lien.

## 4. Accès par rôle (démonstration)

| Rôle | Accès |
|---|---|
| `admin` | Airflow, Superset, Grafana : administration |
| `analyste` | Airflow en lecture, tableau de bord Superset |
| `publisher` (technique) | écrit la base `serving` |
| `bi_reader` (technique) | lit la base `serving`, ne peut rien modifier |

Chaque service a sa propre base et son propre mot de passe. Les secrets sont dans
`.env`, généré localement et jamais versionné. Les ports sont liés à `127.0.0.1`.

## 5. Conservation et suppression

| Données | Durée | Mécanisme |
|---|---|---|
| Kafka | 7 jours | rétention du broker |
| Bronze du flux et quarantaine | 90 jours (`RETENTION_DAYS`) | DAG `gouvernance_retention`, chaque nuit |
| Silver, Gold | reconstruites | recalculées depuis Bronze |
| Taux publics | illimitée | - |

**Droit à l'effacement** : dans Airflow, lancer `gouvernance_effacement` avec le
`customer_id_hash`. Les lignes sont retirées des tables Delta (puis VACUUM), la
demande est mémorisée et ré-appliquée à chaque exécution, et la restitution est
reconstruite.

## 6. Ce qui n'est PAS couvert

- L'effacement ne réécrit ni les messages Kafka (supprimés après 7 jours), ni
  `data/inbox/transactions.jsonl`, ni le CSV historique, ni les sauvegardes.
- Pas de TLS ni d'authentification Kafka ; pas de chiffrement des fichiers.
- Prometheus (port 9090), MLflow et l'exporter n'ont pas d'authentification.
- Les accès aux fichiers Delta dépendent des droits de la machine.
- En production, il faudrait aussi : base légale, registre des traitements,
  analyse d'impact (scoring de personnes), et un recours humain contre une
  décision automatisée (RGPD art. 22).
