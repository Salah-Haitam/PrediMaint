# Guide Phase 3 : Gold (cube, KPI) et rejeu Kappa

> Pour : Chouaib (Gold : cube et KPI), Rim (démo du rejeu) et tout le trinôme.
> Réalisé par : Haitam avec un assistant de code (tâches prévues pour Chouaib et Rim).

## 1. L'idée en une phrase

Gold transforme les données propres de Silver en **chiffres de pilotage** : combien de pannes, combien de temps pour réparer (MTTR),
combien de temps entre deux pannes (MTBF), disponibilité, coûts. On peut les découper par site, ligne, type de machine, type de
panne et mois grâce à un **cube**. Et si on change une règle, on **rejoue** tout le journal Kafka pour reconstruire Silver et Gold.

## 2. Les tables Gold

| Table | Une ligne = | Sert à |
|---|---|---|
| `dim_machine`, `dim_technicien`, `dim_piece`, `dim_temps` | une machine, un technicien (pseudonymisé), une pièce, un jour | axes d'analyse |
| `fait_interventions` | une intervention (durée, coûts, `est_panne`) | table de faits du cube |
| `kpi_machine` | une machine : MTBF, MTTR, disponibilité, pannes par mois, coûts | classement des machines |
| `kpi_rollup` | un niveau du `ROLLUP(site, ligne, machine)` | tableau de bord par site |
| `cube_pannes` | une combinaison du `CUBE(site, type_machine, type_panne, mois)` | analyses croisées |
| `mesures_horaires` | une machine pendant une heure : moyenne, écart-type, min, max de chaque capteur | courbes, features ML |

**Exemple de calcul (machine M-042, 15 mois observés ≈ 10 900 h).**

| Donnée ou KPI | Calcul | Résultat |
|---|---|---|
| Pannes | — | 14 |
| Temps d'arrêt total | — | 44 h |
| MTTR | 44 / 14 | 3,1 h |
| MTBF | (10 900 − 44) / 14 | 775 h, soit environ 32 jours |
| Disponibilité | (10 900 − 44) / 10 900 | 99,6 % |

Dans le ROLLUP, le MTTR d'un site est calculé avec la **somme** des arrêts divisée par la **somme** des pannes. On ne fait jamais la
moyenne des MTTR des machines, car ce serait faux si les machines n'ont pas le même nombre de pannes.

## 3. Le watermark, et seulement ici

- Le flux **live** est agrégé par heure avec un watermark de 10 minutes. Spark garde l'heure « ouverte » en mémoire et ne l'écrit
  qu'une fois close. Un relevé qui arrive plus de 10 minutes après la fin de son heure est ignoré.
- L'**historique** n'utilise pas de watermark. Il est rejoué machine par machine : la machine M-090 de 2025 arrive après la machine
  M-001 de 2026. Un watermark le jetterait presque entièrement comme « en retard ». Pour l'historique, on additionne donc des
  sommes partielles par MERGE. Le résultat est exact quel que soit l'ordre d'arrivée, et c'est la même fonction d'agrégation que
  pour le live.

## 4. Schéma

```mermaid
flowchart LR
  K[["Kafka (journal)"]] --> S[("Silver")]
  S -- "historique : MERGE de sommes<br/>(sans watermark)" --> MH[("gold/mesures_horaires")]
  S -- "live : fenêtre 1 h<br/>watermark 10 min" --> MH
  S -- "à chaque changement<br/>de la base maintenance" --> SQL["Spark SQL<br/>étoile + KPI<br/>CUBE / ROLLUP"]
  SQL --> G[("gold/dim_*, fait_interventions,<br/>kpi_machine, kpi_rollup, cube_pannes")]
  G --> SUP["Superset (Phase 6)"]
  MH --> ML["MLlib (Phase 4)"]
```

## 5. Le rejeu Kappa (`make replay`)

**La règle changée (version 1 → version 2), dans `quality/suites.py` :**

| Version | Relevé avec un capteur muet (`null`) |
|---|---|
| v1 | part en quarantaine |
| v2 | est **conservé** (le capteur reste à `null`, les 3 autres mesures sont utiles) ; à partir de 2 capteurs muets, il part en quarantaine |

**Ce qui se passe quand on lance `make replay` :**
1. `spark_jobs/LOGIC_VERSION` passe de 1 à 2.
2. L'application streaming redémarre. Ses checkpoints Silver et Gold s'appellent maintenant `.../v2/` et sont vides.
3. Chaque requête Silver et Gold relit donc Kafka depuis l'**offset 0** : 6,5 millions de messages.
4. Les nouvelles lignes portent `logic_version = 2`. Celles de la v1 restent, pour la comparaison.

**Résultat attendu (`make replay-rapport`) :**

| Version | Silver (historique) | Quarantaine |
|---|---|---|
| 1 | 6 444 864 | 12 909, dont 3 230 `valeur_manquante` |
| 2 | 6 448 094 (+3 230) | 9 679 (aucune `valeur_manquante`) |

Les agrégats horaires Gold comptent aussi 3 230 relevés de plus.

## 6. Lancer

```bash
make streaming          # Bronze + Silver + Gold (une seule application)
make gold-cube          # même calcul du cube en batch (ce que fera Airflow)
make verif-gold         # tests du cube, du ROLLUP, des KPI et des agrégats horaires
make replay             # rejeu : LOGIC_VERSION + 1
make replay-rapport     # comparaison des versions
make replay V=1         # retour à la version 1 (elle reprend où elle en était)
```

## 7. Démontrer (3 minutes)

1. `make replay-rapport` : une seule version, avec 12 909 lignes en quarantaine. Montrer les KPI par site.
2. Ouvrir `quality/suites.py` et montrer le bloc « v2 » : la règle est **déjà écrite et versionnée**.
3. `make replay`, puis `make logs S=spark-streaming` : les lots `[SILVER capteurs] lot 0 : 300000 messages` repartent de zéro.
   Ouvrir l'interface Spark (http://localhost:4040, onglet *Structured Streaming*) : les requêtes Silver et Gold ont de nouveaux
   identifiants.
4. Après environ 15 minutes, `make replay-rapport` affiche les deux versions côte à côte, avec 3 230 relevés récupérés.

## 8. Questions probables du jury

**1. Pourquoi rejouer depuis Kafka et pas depuis Bronze ?**
C'est le cœur de Kappa : le journal Kafka (rétention infinie sur les capteurs) est la source de vérité, et il n'y a qu'un seul code
de traitement, en streaming. En Lambda, il faudrait une deuxième chaîne batch pour retraiter l'historique, avec le risque que les
deux codes divergent.

**2. Que deviennent les données de l'ancienne version ?**
Elles restent dans les tables avec `logic_version = 1`. Les lecteurs filtrent sur la version courante. On peut comparer les
versions, et revenir en arrière avec `make replay V=1`, car le checkpoint v1 existe toujours. Delta garde aussi l'historique des
fichiers (time travel).

**3. Pourquoi le watermark seulement dans Gold ?**
Un watermark sert à fermer des fenêtres de temps, donc il jette les retardataires. Silver doit être complet : pas de watermark.
Gold agrège par heure et a besoin de savoir quand une heure est finie, mais seulement pour le flux live, qui arrive dans l'ordre.

**4. Comment fonctionne le cube ?**
`GROUP BY CUBE(site, type_machine, type_panne, mois)` calcule en une seule requête les 16 combinaisons possibles (2⁴), depuis
« tout » jusqu'au détail le plus fin. `grouping_id()` indique le niveau d'agrégation. `ROLLUP(site, ligne, machine)` ne calcule
que la hiérarchie (total → site → ligne → machine). On s'en sert pour le tableau de bord.

**5. Le cube est-il recalculé à chaque relevé capteur ?**
Non. Il ne dépend que des interventions, qui sont quelques milliers. Il est recalculé entièrement, en quelques secondes, à chaque
micro-batch CDC qui contient un changement. Le job batch `gold/cube_job.py` (Airflow) appelle exactement la même fonction.
