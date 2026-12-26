# Modèle de détection de fraude : métriques et limites

## Protocole

- Données : historique synthétique de 60 000 transactions sur 90 jours (graine 7),
  environ 2,75 % de fraudes simulées.
- Découpage temporel 70 / 15 / 15 : entraînement 42 000, validation 9 000, test 9 000.
- Classes pondérées (la fraude est rare).
- Trois modèles Spark MLlib comparés à deux références.
- Modèle et seuil choisis sur la validation. Coût supposé : une fraude manquée = 10,
  une fausse alerte = 1.

## Résultats sur le test (seuils fixés sur la validation)

| Modèle | Précision | Rappel | F1 | PR-AUC | ROC-AUC | Détectées | Fausses alertes | Manquées |
|---|---|---|---|---|---|---|---|---|
| Ne jamais alerter | 0,000 | 0,000 | 0,000 | 0,029 | 0,500 | 0 | 0 | 260 |
| Règles métier (4 signaux) | 0,471 | 0,662 | 0,550 | 0,439 | 0,881 | 172 | 193 | 88 |
| Régression logistique | 0,422 | 0,869 | 0,568 | 0,775 | 0,944 | 226 | 310 | 34 |
| **Forêt aléatoire (publiée)** | 0,508 | 0,835 | 0,632 | 0,772 | 0,941 | 217 | 210 | 43 |
| GBT | 0,558 | 0,827 | 0,667 | 0,782 | 0,939 | 215 | 170 | 45 |

La forêt aléatoire est publiée car elle a la meilleure PR-AUC de **validation**
(0,773 contre 0,761 et 0,754). Le GBT fait un peu mieux sur le test, mais choisir
sur le test fausserait l'estimation. Les écarts entre les trois sont faibles.

Lecture : environ 84 % des fraudes simulées sont détectées, et une alerte sur deux
est une vraie fraude. L'exactitude (accuracy) n'est pas utilisée : ne jamais
alerter donnerait déjà 97 %.

## Vérification avec Docker sur Windows (15/12/2026)

Même protocole, autre machine (chaîne complète via `lancer_m2.bat`) :

| Modèle | Précision | Rappel | F1 | PR-AUC | ROC-AUC |
|---|---|---|---|---|---|
| Règles métier | 0,471 | 0,662 | 0,550 | 0,439 | 0,881 |
| Régression logistique | 0,592 | 0,808 | 0,683 | 0,776 | 0,944 |
| Forêt aléatoire (publiée, seuil 0,473) | 0,419 | 0,854 | 0,562 | 0,764 | 0,941 |
| GBT | 0,461 | 0,838 | 0,595 | 0,740 | 0,937 |

Les règles donnent exactement les mêmes chiffres, mais ceux des modèles changent
d'une machine à l'autre (cause probable, non vérifiée : la répartition Spark selon
le nombre de cœurs). La précision et le F1 dépendent beaucoup du seuil choisi sur
la validation. Aucun des trois modèles n'est nettement meilleur : annoncer une
PR-AUC d'environ 0,74 à 0,78, et non un chiffre unique.

Chemin temps réel sur la même exécution : 309 transactions scorées, écart moyen
avec le batch 0,0, aucune transaction manquante dans le batch.

## Limites

- **Données synthétiques** : les fraudes suivent des règles écrites par l'équipe
  (`ingestion/synthetic.py`). Le modèle retrouve ces règles ; ces chiffres ne
  disent rien de ses performances sur de vraies fraudes.
- Le label est connu immédiatement ; en réalité il arrive des semaines plus tard.
- Les taux de change de l'historique sont ceux disponibles à l'exécution, pas ceux
  du jour de la transaction (seul le dernier cours est demandé à l'API).
- Un seul découpage temporel, pas de validation glissante ni d'intervalle de confiance.
- Les hyperparamètres n'ont pas été optimisés.
- Le modèle n'est pas réentraîné automatiquement et la dérive n'est pas suivie.
- Pas d'analyse d'équité (par pays ou segment).
- Une alerte doit mener à une vérification humaine, pas à un refus automatique.
- Les tables sont traitées avec pandas (volume du projet) ; Spark sert au modèle,
  au cube et au flux. À grande échelle, Silver et Gold devraient passer à Spark.
