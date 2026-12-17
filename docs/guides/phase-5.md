# Guide Phase 5 : DAG Airflow de bout en bout

> Pour : tout le trinôme (tâche « DAG Airflow » : Haitam, relue par Rim).
> Réalisé par : Haitam avec un assistant de code.

## 1. L'idée en une phrase

Le **streaming** tourne tout seul, en continu : Bronze, Silver et les agrégats horaires de Gold. **Airflow** lance chaque nuit le
**batch** qui s'appuie dessus :
1. contrôler la qualité ;
2. recalculer le cube ;
3. recalculer les features ;
4. réentraîner ;
5. évaluer ;
6. enregistrer le modèle dans MLflow ;
7. noter les machines.

Le tout dans le bon ordre, avec des reprises automatiques en cas d'erreur.

## 2. Le DAG `predimaint_pipeline`

```mermaid
flowchart LR
    Q[controles_qualite<br/>Great Expectations] --> C[gold_cube<br/>étoile, KPI, CUBE/ROLLUP]
    C --> F[features<br/>gold/features_ml]
    F --> E[entrainement<br/>baseline, LR, GBT -> MLflow]
    E --> V[evaluation<br/>meilleur F1 validation,<br/>contrôles]
    V -->|décision JSON<br/>XCom| R[enregistrement<br/>Model Registry,<br/>alias champion]
    R --> S[scoring<br/>gold/predictions]
    subgraph hors Airflow
      ST[spark-streaming<br/>Bronze, Silver, Gold mesures]
    end
    ST -.->|tables Delta| Q
```

| Tâche | Ce qu'elle fait | Si elle échoue |
|---|---|---|
| `controles_qualite` | Great Expectations sur Silver et Gold : `event_id` unique, colonnes obligatoires, moyennes plausibles, quarantaine ≤ 1 %, dernière écriture Silver < 6 h | 1 seule reprise : une donnée douteuse ne se corrige pas en réessayant. Le reste du DAG ne tourne pas |
| `gold_cube` | `gold/cube_job.py` : même code que le streaming | 2 reprises, 3 min d'écart |
| `features` | `ml/features.py` (fenêtres sur le passé uniquement) | 2 reprises |
| `entrainement` | baseline + LR + GBT, journalisés dans MLflow avec le tag `lot = run_id` | 2 reprises, 60 min maximum |
| `evaluation` | choisit le meilleur modèle du lot et décide s'il peut devenir champion | 2 reprises |
| `enregistrement` | nouvelle version dans le Model Registry ; alias `champion` seulement si la décision le permet | 2 reprises |
| `scoring` | prédictions des 7 derniers jours → `gold/predictions` | 2 reprises |

## 3. Comment Airflow lance Spark (option A)

L'image Airflow contient Java 17, `pyspark==3.5.10` et **les mêmes jars** que l'image Spark (Delta, S3A, Kafka). Toutes les versions
viennent de `docker/versions.env`.

Une tâche exécute simplement :

```bash
spark-submit --conf spark.driver.host=$(hostname -i) /opt/spark_jobs/gold/cube_job.py
```

- Le **driver** tourne dans le conteneur Airflow, les **executors** sur le worker Spark.
- Les dépendances des jobs (pyspark, Great Expectations, MLflow) sont dans un **environnement Python séparé** (`/opt/venv-spark`) :
  elles ne peuvent pas entrer en conflit avec celles d'Airflow.
- Option B écartée : monter le socket Docker dans Airflow pour lancer des conteneurs reviendrait à lui donner un accès root à la
  machine.

## 4. Exemple concret : la décision de promotion

La tâche `evaluation` affiche sur sa dernière ligne une décision en JSON, qu'Airflow transmet à la tâche suivante (**XCom**) :

```json
{"lot": "scheduled__2026-12-17T03:00:00+00:00", "algorithme": "gbt", "seuil": 0.957,
 "validation_f1": 0.772, "test_f1": 0.777, "test_auc": 0.929, "baseline_test_f1": 0.607,
 "champion_actuel": "1", "promouvoir": true, "raisons": ["contrôles réussis"]}
```

Le modèle devient champion seulement s'il respecte trois règles :
1. AUC de test ≥ 0,80 ;
2. F1 de test meilleur que celui de la baseline ;
3. F1 de validation au moins égal à celui du champion actuel (à 0,01 près).

Sinon, la version est quand même enregistrée, pour garder la trace, avec le tag `statut=non_promu`. Le champion ne change pas, et le
scoring continue d'utiliser l'ancien modèle : une mauvaise nuit ne casse pas la production.

## 5. Lancer

```bash
make up && make streaming      # socle + application streaming (hors Airflow)
make airflow                   # MLflow + Airflow (http://localhost:8080, compte admin)
make airflow-run               # active le DAG et lance une exécution (≈ 25 min)
make airflow-status            # état des exécutions
```

- Mot de passe de l'interface : `AIRFLOW_ADMIN_PASSWORD` dans `.env`.
- Chaque tâche peut aussi être lancée seule, sans Airflow : `make qualite`, `make gold-cube`, `make ml-features`, `make ml-train`,
  `make ml-score`.

## 6. Démontrer (5 minutes)

1. Interface Airflow → DAG `predimaint_pipeline` → vue **Graph** : les 7 tâches en vert.
2. Ouvrir le log de `controles_qualite` : la liste des règles `[OK]`.
3. Ouvrir l'onglet **XCom** de `evaluation` : la décision JSON.
4. Aller dans MLflow (port 5000) : un nouveau lot de 3 runs, et une nouvelle version de `predimaint_panne_24h` avec l'alias `champion`.
5. Montrer une **reprise** : arrêter le worker Spark pendant `gold_cube` (`docker compose stop spark-worker`), puis le relancer. La
   tâche passe en `up_for_retry` (jaune), puis réussit à la tentative suivante. Exemple réel du 17/12 : Docker s'est arrêté
   en plein entraînement ; au redémarrage, Airflow a relancé la tâche seul et l'exécution a fini en succès (onglet « Task
   Tries » de `entrainement`).

## 7. Questions probables du jury

**1. Pourquoi le streaming n'est-il pas dans Airflow ?**
Airflow orchestre des tâches qui **se terminent**. Une application streaming tourne en permanence : la mettre dans une tâche Airflow
bloquerait un emplacement d'exécution à vie. Elle est gérée par Docker (redémarrage automatique, healthcheck). Airflow s'occupe de
ce qui est périodique : cube, features, réentraînement, scoring.

**2. Pourquoi les tâches sont-elles en série ?**
Le worker a 4 cœurs : 2 pour le streaming, 2 pour le batch. Deux jobs batch en parallèle se partageraient ces 2 cœurs et la mémoire,
sans aller plus vite. De plus, chaque étape a besoin du résultat de la précédente : on ne peut pas entraîner sur des features pas
encore calculées.

**3. Que se passe-t-il si une tâche échoue ?**
Elle est réessayée 2 fois, à 3 minutes d'intervalle, pour absorber les incidents passagers (redémarrage d'un service, réseau). Si
elle échoue encore, les tâches suivantes ne tournent pas. Le champion reste celui de la veille, et les prédictions de la veille
restent dans Gold.

**4. Pourquoi séparer entraînement, évaluation et enregistrement ?**
Pour que chaque étape soit visible et relançable seule. Si l'enregistrement échoue (par exemple MLflow indisponible), on le relance
sans refaire 15 minutes d'entraînement. Et la décision de promotion est **explicite** : elle est lisible dans l'XCom.

**5. Comment éviter que le DAG tourne deux fois ?**
`max_active_runs=1` et `catchup=False`. En plus, `make airflow-run` ne déclenche pas d'exécution manuelle si le scheduler vient d'en
créer une en réactivant le DAG. Les écritures sont idempotentes : le cube est réécrit entièrement, les prédictions sont fusionnées
par MERGE sur (machine, heure, version du modèle). Une exécution rejouée ne crée donc pas de doublons.
