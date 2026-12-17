# Guide Phase 4 : features, MLlib (2 modèles + baseline), MLflow

> Pour : Chouaib (features + modèle 1), Rim (modèle 2 + comparaison), Haitam (MLflow + Model Registry) et tout le trinôme.
> Réalisé par : Haitam avec un assistant de code (tâches prévues pour Chouaib et Rim).

## 1. L'idée en une phrase

Pour chaque machine et chaque heure, on résume ce que disent les capteurs **jusqu'à cette heure** (moyennes, écarts-types,
tendances), et on apprend à répondre à la question : **« cette machine va-t-elle tomber en panne dans les 24 prochaines heures ? »**
Le meilleur modèle est rangé dans MLflow avec l'étiquette `champion`, puis il note chaque machine dans une table Gold que Superset
affichera.

## 2. Le chemin des données

```mermaid
flowchart LR
    MH[gold/mesures_horaires<br/>1 ligne = machine × heure] --> F[ml/features.py<br/>fenêtres sur le passé]
    FI[gold/fait_interventions<br/>pannes correctives] --> F
    DM[gold/dim_machine] --> F
    F --> FM[(gold/features_ml<br/>1,08 M lignes, 3 % positifs)]
    FM --> E[ml/entrainement.py<br/>train / validation / test]
    E -->|baseline, LR, GBT| ML[(MLflow<br/>params, métriques,<br/>matrice, importances)]
    ML -->|meilleur F1 validation| R[Model Registry<br/>predimaint_panne_24h@champion]
    R --> S[ml/scoring.py]
    FM --> S
    S --> P[(gold/predictions<br/>probabilité, alerte oui/non)]
    P --> SUP[Superset — Phase 6]
```

## 3. Les features, et pourquoi elles ne trichent pas

Exemple pour la machine M-042 à 14 h (vibration en mm/s) :

| Heure | 08 h | 09 h | 10 h | 11 h | 12 h | 13 h | **14 h** | 15 h |
|---|---|---|---|---|---|---|---|---|
| Vibration moyenne | 2,0 | 2,1 | 2,0 | 2,3 | 2,6 | 2,9 | **3,3** | *4,1* |

- `vibration_mm_s_moy_6h` à 14 h = moyenne de 09 h à 14 h = (2,1 + 2,0 + 2,3 + 2,6 + 2,9 + 3,3) / 6 = **2,53**.
- `vibration_mm_s_lag1` = valeur de 13 h = 2,9. `vibration_mm_s_tendance_6h` = 3,3 − 2,53 = **+0,77** (ça monte).
- `vibration_mm_s_z_168h` = (3,3 − moyenne des 7 derniers jours) / écart-type des 7 derniers jours : « combien d'écarts-types au-dessus
  de la normale **de cette machine** ».
- La valeur de 15 h (4,1) n'entre **jamais** dans les features de 14 h : toutes les fenêtres sont `rowsBetween(-(n-1), 0)`
  (l'heure courante et le passé). Le test `make verif-ml` le prouve : il recalcule les features en coupant les données à une date, et
  vérifie qu'elles sont identiques à celles calculées avec tout l'historique.

Autres règles :
- **Étiquette** : 1 si une panne corrective commence dans les 24 h après la fin de l'heure.
- **Heures exclues** : celles où la machine est déjà en panne ou en réparation (prédire « panne » pendant une panne est trivial et
  inutile), et la première semaine de chaque machine (fenêtres incomplètes).

## 4. Le déséquilibre des classes, et pourquoi pas l'accuracy

Sur 100 heures-machine, **3 seulement** précèdent une panne. Prenons 10 000 heures, dont 300 positives :

| Modèle | Ce qu'il fait | Accuracy | Pannes détectées (rappel) |
|---|---|---|---|
| « Jamais de panne » | répond toujours non | **97 %** | 0 / 300 = **0 %** |
| Notre GBT (≈ test) | alerte 278 fois, dont 224 vraies | ≈ 98,7 % | 224 / 300 = **75 %** |

L'accuracy de 97 % du modèle idiot paraît excellente, alors qu'il ne sert à rien. On mesure donc :
- **Rappel** = pannes détectées / pannes réelles (on veut en rater peu) ;
- **Précision** = vraies alertes / alertes émises (on ne veut pas déranger les techniciens pour rien) ;
- **F1** = moyenne harmonique des deux (un seul chiffre, qui s'écroule si l'un des deux est mauvais) ;
- **AUC ROC** : probabilité qu'une heure « avant panne » ait un score plus élevé qu'une heure normale (0,5 = hasard, 1 = parfait).
  Elle ne dépend pas du seuil.

Pour que le modèle ne prenne pas l'habitude de dire « non », on rééquilibre **seulement le train** : on garde 30 % des négatifs et on
donne un poids plus fort aux positifs. La validation et le test gardent la vraie proportion de 3 %.

## 5. Le découpage temporel

```
 sept. 2025 ──────── mai 2026 │1 j│ juin ── août 2026 │1 j│ sept. ── nov. 2026
          TRAIN               │   │   VALIDATION       │   │      TEST
   le modèle apprend          │   │ on choisit le seuil│   │ on mesure, une seule fois
```

- **Pourquoi pas un tirage au hasard ?** L'heure 14 h et l'heure 15 h d'une même machine se ressemblent presque parfaitement. Si l'une
  va en train et l'autre en test, le modèle « reconnaît » le test et le score est trop beau. En production, on prédit toujours le
  futur avec le passé : on fait pareil.
- **Pourquoi un jour d'écart ?** L'étiquette de la dernière heure de mai regarde 24 h dans juin. Sans ce trou, le train contiendrait
  une information sur la validation.

## 6. Le choix du seuil

Le modèle donne une probabilité ; l'alerte est « oui » si la probabilité dépasse un **seuil**. Exemple sur la validation :

| Seuil | Alertes | Vraies alertes | Précision | Rappel | F1 |
|---|---|---|---|---|---|
| 0,50 | beaucoup | presque toutes les pannes | faible | élevé | moyen |
| **0,958** | juste ce qu'il faut | ≈ 3 sur 4 | ≈ 0,80 | ≈ 0,75 | **maximal** |
| 0,999 | très peu | quelques-unes | élevée | faible | moyen |

- Le seuil est choisi **sur la validation** (celui qui maximise le F1), puis **figé**. Le test sert seulement à vérifier qu'il tient
  sur une période jamais vue. Choisir le seuil sur le test serait tricher : on ajusterait le modèle à l'examen.
- Le seuil du GBT est haut (0,958) parce que les poids de classe gonflent les probabilités : seul l'ordre des scores compte.
- En entreprise, on pourrait choisir autrement (par exemple « rappel ≥ 90 % », si une panne coûte beaucoup plus cher qu'une fausse
  alerte). Le seuil est un choix métier, stocké dans le registre avec le modèle (tag `seuil`).

## 7. Résultats (période de test)

| Modèle | AUC ROC | F1 | Précision | Rappel |
|---|---|---|---|---|
| Baseline : alerte si vibration ≥ 2,71 écarts-types au-dessus de sa normale (7 j) | 0,838 | 0,607 | 0,660 | 0,562 |
| Régression logistique | 0,926 | 0,764 | 0,817 | 0,717 |
| **GBT (champion)** | **0,929** | **0,777** | 0,807 | 0,748 |

- Les deux modèles MLlib battent la règle simple de 16 à 17 points de F1 : ils combinent les 4 capteurs et l'historique de la machine.
- Les données sont **synthétiques** : ces scores sont plus élevés que ce qu'on obtiendrait en usine (voir `docs/notes_rapport.md`,
  Phase 4 §5).

## 8. MLflow

- Interface : http://localhost:5000. Expérience `predimaint_panne_24h` : 3 runs par entraînement (baseline, lr, gbt).
- Dans chaque run : paramètres, `seuil`, `validation_*` et `test_*`, artefact `matrice_confusion.json` ; pour le GBT,
  `importance_variables.csv`.
- Onglet **Models** : `predimaint_panne_24h`, la version gagnante porte l'alias **champion**. Le scoring charge
  `models:/predimaint_panne_24h@champion` : pour changer de modèle en production, on déplace l'alias, sans toucher au code.
- Sécurité : seul le serveur MLflow parle à MinIO, avec un compte `mlflow_rw` limité au bucket `mlflow`.

## 9. Lancer

```bash
make up && make streaming        # Gold doit être à jour (mesures_horaires, fait_interventions)
make mlflow                      # serveur MLflow (port 5000)
make ml                          # = ml-features (≈ 4 min) + ml-train (≈ 15 min) + ml-score (≈ 2 min)
make verif-ml                    # anti-fuite, taux de positifs, découpage, alias champion, table predictions
```

## 10. Démontrer (5 minutes)

1. Ouvrir `spark_jobs/ml/features.py` : montrer `_fenetre()` et `rowsBetween(-(n-1), 0)`. Lancer `make verif-ml` : la ligne
   « aucune feature ne dépend du futur : 0 différence ».
2. Dans MLflow, comparer les 3 runs (colonnes `test_f1`, `test_auc_roc`) : la baseline est nettement en dessous.
3. Ouvrir le run GBT : matrice de confusion et importance des variables (z-scores de vibration et de pression en tête).
4. Onglet Models : version 1, alias `champion`, tag `seuil`.
5. `make ml-score` : le tableau des 10 machines les plus à risque s'affiche ; c'est la table `gold/predictions` que Superset lira.

## 11. Questions probables du jury

**1. Pourquoi ne pas utiliser l'accuracy ?**
Avec 3 % de positifs, un modèle qui ne prédit jamais de panne a 97 % d'accuracy et ne sert à rien. On utilise l'AUC (qualité du
classement), le rappel (pannes attrapées), la précision (fausses alertes) et le F1 qui combine les deux.

**2. Comment êtes-vous sûrs qu'il n'y a pas de fuite de données ?**
Toutes les fenêtres ne regardent que le passé (`rowsBetween(-(n-1), 0)`, `lag` et jamais `lead`). Le découpage est temporel avec un
jour d'embargo. Et un test automatique recalcule les features avec des données coupées à une date : le résultat est identique, donc
aucune feature n'utilise le futur.

**3. Pourquoi le seuil n'est-il pas 0,5 ?**
0,5 n'a rien de spécial, surtout avec des poids de classe qui déplacent les probabilités. On choisit le seuil qui maximise le F1 sur la
validation, puis on le fige et on le vérifie sur le test. Le métier pourrait préférer un autre compromis (plus de rappel).

**4. Pourquoi le GBT plutôt que la régression logistique, alors qu'ils sont proches ?**
Il a le meilleur F1 en validation, qui est notre critère décidé à l'avance. Le test confirme le choix (0,777 contre 0,764). La
régression logistique reste un bon second : plus simple à expliquer, presque aussi bonne. Les deux sont dans MLflow.

**5. Vos scores seraient-ils les mêmes sur de vraies machines ?**
Non, probablement plus bas : nos données sont générées, avec des dégradations régulières avant la plupart des pannes. Ce que le projet
démontre, c'est la chaîne complète et rigoureuse (features sans fuite, découpage temporel, baseline, registre, scoring). Sur de vraies
données, on garderait la méthode et on réentraînerait.
