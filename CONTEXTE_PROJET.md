# CONTEXTE_PROJET.md — Projet Processus Décisionnel Big Data (EMSI)

> Fichier de contexte relu à chaque session. À mettre à jour à la fin de chaque phase
> (cases cochées, décisions, problèmes, responsable).

## 1. Sujet

- **Titre** : Maintenance prédictive de machines industrielles
- **Problème métier** : prédire les pannes à partir de capteurs (température, vibration, pression, vitesse).
- **Question prédictive** : la machine va-t-elle tomber en panne dans les prochaines 24 h ? (classification binaire)
- **KPI** : taux de pannes, MTBF, MTTR, disponibilité par machine, site et ligne, coût des interventions.
- **Données personnelles** : techniciens (nom, email, matricule), pseudonymisés dès Silver.

## 2. Sources de données

1. PostgreSQL, base `maintenance` (machines, interventions, pièces, techniciens), capturée en **CDC avec Debezium**
   vers les topics `maintenance.public.*`.
2. Flux IoT simulé par un générateur Python, vers le topic `iot.sensors.raw`.
3. Historique CSV/Parquet généré par script (au moins quelques millions de lignes), **rejoué dans Kafka** sur le topic
   `iot.sensors.history`, pour rester fidèle à Kappa : tout passe par le journal.

## 3. Architecture : KAPPA

- Un seul chemin : tout est flux. **Une seule logique** de traitement en Spark Structured Streaming.
- **Une seule application streaming** (un driver de 1,5 Go) qui porte plusieurs requêtes : Bronze, Silver et Gold.
- **Cœurs** :

  - le worker Spark a 4 cœurs (`SPARK_WORKER_CORES=4`) ;
  - l'application streaming est plafonnée à `spark.cores.max=2` ;
  - il reste donc 2 cœurs aux jobs batch lancés par Airflow, qui ne restent jamais en attente.
  - Le calcul est détaillé dans `docs/architecture.md`.
- **Mémoire Spark** (dans `docker/spark/spark-defaults.conf` et les variables d'environnement Compose) :

  - Worker : `SPARK_WORKER_MEMORY=2g` (2 executors × 1g), `SPARK_DAEMON_MEMORY=256m`, `mem_limit` à 3 Go.
  - Master : `SPARK_DAEMON_MEMORY=256m`, `mem_limit` à 0,35 Go.
  - `spark.executor.memory=1g`, pour l'application streaming comme pour chaque job batch.
  - `spark.driver.memory=512m` pour les jobs batch lancés depuis Airflow. Le driver streaming tourne dans son propre conteneur de **1,5 Go** (heap 640m).
  - Calcul de la RAM réelle du worker :


    | Poste                                                 | Mémoire                                    |
    | ----------------------------------------------------- | ------------------------------------------- |
    | Heap des 2 executors                                  | 2 × 1 Go                                   |
    | Hors heap des 2 executors (métaspace, Netty, Python) | ≈ 2 × 300 Mo                              |
    | JVM du worker                                         | ≈ 200 Mo                                   |
    | **Total**                                             | **≈ 2,8 Go**, d'où le `mem_limit` à 3 Go |

    Ce calcul est expliqué dans `docs/notes_rapport.md`.
- **Versionnement** : chaque job porte une constante `LOGIC_VERSION`, et les sorties ont une colonne `logic_version`.
- **Rejeu** (`make replay`) : on change la logique et on incrémente `LOGIC_VERSION`. L'application relit Kafka depuis l'offset 0
  et reconstruit Silver et Gold.
- **Checkpoints** : `s3a://checkpoints/<job>/v<LOGIC_VERSION>/`. Une nouvelle version utilise un checkpoint vide, donc le job repart
  vraiment de `startingOffsets=earliest`.
- **Watermark uniquement dans Gold**, pour les fenêtres temporelles. Bronze et Silver n'en ont pas, donc ne perdent rien.
  L'historique (`iot.sensors.history`) est rejoué **avant** le flux live, ou traité par une requête séparée, pour ne pas être écarté
  comme donnée en retard. Ce choix est justifié dans `docs/notes_rapport.md`.
- **Rétention Kafka** (explicite, appliquée par `scripts/init.sh`) :


  | Topic                                                            | Partitions | Configuration               |
  | ---------------------------------------------------------------- | ---------- | --------------------------- |
  | `iot.sensors.raw`                                                | 3          | `retention.ms=-1` (infinie) |
  | `iot.sensors.history`                                            | 3          | `retention.ms=-1` (infinie) |
  | `maintenance.public.{machines,interventions,pieces,techniciens}` | 1          | `cleanup.policy=compact`    |
  | Topics internes de Kafka Connect                                 | —         | compactés                  |


  - Les topics capteurs sont le journal de référence du rejeu. Ils ne contiennent pas de données personnelles, seulement `machine_id`.
  - Les topics CDC gardent le dernier état par clé, ce qui suffit à reconstruire les dimensions. Leurs tombstones servent au droit à l'oubli.
- **Réglages de compaction CDC, démo et production** :


  | Paramètre                  | Démo (pour voir la compaction en direct) | Production typique |
  | --------------------------- | ----------------------------------------- | ------------------ |
  | `segment.ms`                | 60000 (1 min)                             | 604800000 (7 j)    |
  | `min.cleanable.dirty.ratio` | 0.01                                      | 0.5                |
  | `delete.retention.ms`       | 60000 (1 min)                             | 86400000 (24 h)    |

  Les valeurs de démo provoquent une compaction fréquente qui charge le CPU et le disque ; elles ne sont pas faites pour la production.
- **Limites à documenter** :

  - coût disque d'une rétention infinie ;
  - un topic compacté ne rejoue que le dernier état, pas l'historique complet des modifications.

## 4. Stack imposée


| Volet       | Outil                                                                                                                                                                           |
| ----------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Ingestion   | Kafka 3.8 (KRaft, sans Zookeeper), Kafka Connect, Debezium                                                                                                                      |
| Lakehouse   | Delta Lake sur MinIO (S3A, image fork`pgsty/minio` : les images officielles ne sont plus publiées) ; buckets `bronze`, `silver`, `gold`, `quarantine`, `checkpoints`, `mlflow` |
| Qualité    | Great Expectations à l'entrée de Silver                                                                                                                                       |
| Traitement  | Spark 3.5.10 (Structured Streaming et Spark SQL), PySpark, Python 3.10                                                                                                          |
| Analytics   | Cube en Spark SQL : tables Gold de faits et de dimensions,`CUBE` / `ROLLUP`                                                                                                     |
| ML          | Spark MLlib, au moins 2 modèles comparés ; features en fenêtres glissantes, moyennes mobiles, écarts-types, lags ; AUC, F1, matrice de confusion                            |
| MLOps       | Airflow 2.10 (Python 3.10, LocalExecutor), MLflow (paramètres, métriques, Model Registry)                                                                                     |
| Restitution | Superset (dashboard métier sur Gold), Grafana et Prometheus (débit Kafka, lag des consumers, métriques capteurs)                                                             |
| Gouvernance | OpenMetadata (profil séparé), sécurité, RGPD                                                                                                                                |

## 5. Médaillon

- **Bronze** : données brutes sans perte, plus `ingestion_ts` et `source`.
  Contient des données personnelles en clair, donc accessible uniquement à `spark_rw`.
- **Silver** : nettoyé, dédupliqué, typé, conforme.
  - **Great Expectations est exécuté dans `foreachBatch`**, à l'entrée de Silver : les lignes valides vont dans Silver, les invalides
    dans `s3a://quarantine/...`, avec la raison du rejet.
  - Le matricule est remplacé par un hash salé (`PII_SALT`) et l'email est supprimé.
- **Gold** : faits et dimensions du cube, KPI, features ML. Consommé par Spark SQL, MLlib et Superset. Le watermark est appliqué ici.

## 6. Catalogue : OpenMetadata

- Profil Compose `governance`, **exclu de `full`** : il ne tourne jamais en même temps que Spark streaming et Superset.
- Version allégée :
  - OpenSearch avec `-Xms512m -Xmx512m` ;
  - ingestion lancée à la demande ;
  - base de métadonnées dans **notre Postgres** (base `openmetadata`, utilisateur dédié).
- Budget : `governance` + Postgres + MinIO < 6 Go.
- **Connecteur à tester en priorité : Delta Lake natif.** Le connecteur Datalake/S3 risque de lire les Parquet bruts et le `_delta_log` ;
  on ne le garde qu'en repli.
- Démo :
  - tags PII (matricule, email, nom) ;
  - glossaire (MTBF, MTTR, disponibilité…) ;
  - descriptions et propriétaires des tables ;
  - lignage Bronze → Silver → Gold, par l'API REST (OpenLineage en bonus).
- Cibles : `make governance`, `make demo-governance`.
- **Plan B** : Unity Catalog OSS, avec registre RGPD et lignage en markdown/Mermaid dans `governance/`.

## 7. RGPD et sécurité

- Registre des traitements dans `governance/registre_rgpd.md`.
- Pseudonymisation dès Silver (hash salé du matricule, email supprimé).
- Droit à l'oubli (`governance/droit_oubli.py`) :
  - `DELETE` sur Bronze, Silver et Gold ;
  - `VACUUM`, en tenant compte du time travel qui conserve les anciennes versions (rétention réduite de façon contrôlée) ;
  - tombstone Kafka sur le topic CDC compacté.
- **Accès MinIO** (politiques créées par `scripts/init.sh`) :
  - `spark_rw` : lecture et écriture sur tous les buckets. **C'est le seul utilisateur qui accède à `bronze`**, qui contient des données
    personnelles en clair.
  - `bi_ro` : **lecture seule sur `gold` uniquement**. Utilisé par Superset et les outils de BI.
  - L'utilisateur root MinIO sert uniquement à l'administration et à l'init.
- **PostgreSQL** : une base et un utilisateur par service (`maintenance_app`, `debezium` en réplication, `airflow`, `mlflow`, `superset`,
  `openmetadata`).
- **Superset** : des rôles distincts (Admin, Analyste en lecture).
- Secrets uniquement dans `.env` (non versionné). `.env.example` est versionné. Aucun mot de passe en dur.

## 8. Docker Compose : règles

- Versions d'images **figées** (jamais `latest`).
- **`docker/versions.env`** est la source unique des versions : Spark, Delta, hadoop-aws, aws-sdk, Kafka, Python, Airflow.
  Il est lu par les Dockerfiles Spark et Airflow (build args) et par le Makefile.
- Spark depuis Airflow : **option A**. L'image Airflow (Python 3.10) embarque Java 17, `pyspark==3.5.10` et les mêmes jars que
  l'image Spark, et lance les jobs avec `spark-submit` vers `spark://spark-master:7077`.
- Profils : `ingestion`, `processing`, `orchestration`, `viz`, `governance`, `full` (`full` exclut `governance`).
  Les services de base (postgres, kafka, minio) n'ont pas de profil et démarrent toujours.
- Une seule instance PostgreSQL 16 (`wal_level=logical`) avec les bases `maintenance`, `airflow`, `mlflow`, `superset` et
  `openmetadata`, chacune avec son utilisateur.
- `mem_limit` sur chaque service ; **total ≤ 11 Go en `full`** (tableau dans `docs/architecture.md`, ≈ 10,98 Go).
  Le passage du driver streaming de 1 à 1,5 Go (Phase 2) est compensé par kafka 1 → 0,8 Go, iot-simulator 128 → 64 Mo,
  intervention-writer 96 → 64 Mo, prometheus 0,3 → 0,25 Go et airflow 1,8 → 1,6 Go.
  Phase 5 : airflow 1,6 → 2,1 Go (driver d'entraînement ≈ 1,2 Go mesuré), compensé par postgres 0,6 → 0,4 Go,
  kafka 0,8 → 0,7 Go, superset 1 → 0,9 Go, grafana 0,25 → 0,2 Go et kafka-exporter 0,1 → 0,05 Go (total inchangé).
  WSL2 est configuré à `memory=12GB` et `swap=8GB` (`.wslconfig`).
- Réglages pour économiser la RAM :
  - `AIRFLOW__WEBSERVER__WORKERS=1` ;
  - Superset lancé avec **2 workers gunicorn**.
- `healthcheck` partout, avec `depends_on: condition: service_healthy`. Volumes nommés.
- Conteneurs `init-kafka` et `init-minio` (sans profil : relancés à chaque `up`, idempotents) ; `make init` les relance.
  Plus tard : connecteur Debezium, initialisation d'Airflow et de Superset. Détail des tâches d'init : topics Kafka (avec leur rétention), buckets et politiques MinIO, connecteur Debezium, initialisation d'Airflow et de Superset.
- `Makefile` avec `SHELL := bash` (Git Bash sous Windows), sans aucune commande propre à cmd ou PowerShell.
  Cibles : `up`, `up-full`, `init`, `generate-data`, `demo`, `replay`, `down`, `clean`, `governance`, `demo-governance`
  (plus `generate-history`, `load-history`, `simulator`, `simulator-stop`, `kafka-offsets`, `kafka-sample`, `check`, `smoke`,
  `droit-oubli`, `verif-acces`, `verif-roles`, `verif-governance`, `demo-panne`, `demo-score`, `freeze-demo`, `unfreeze-demo`).
- `.gitattributes` : `*.sh text eol=lf`.

## 9. Structure du dépôt

```
.
├── README.md, CONTEXTE_PROJET.md, docker-compose.yml, .env.example, Makefile
├── docker/            # versions.env, Dockerfiles (spark, airflow), init postgres
├── scripts/           # init.sh (topics, buckets, politiques, connecteurs)
├── data_generator/    # modele.py, historique Parquet, simulateur IoT (la base maintenance relève de Chouaib)
├── data/              # NON versionné : sorties des générateurs (make generate-data)
├── ingestion/         # config des connecteurs Debezium/Kafka Connect
├── spark_jobs/{ingestion,bronze,silver,gold,ml}/   # ingestion = historique Parquet -> Kafka
├── quality/           # suites Great Expectations
├── airflow/dags/
├── monitoring/        # prometheus.yml, dashboards Grafana provisionnés
├── superset/          # export du dashboard
├── governance/        # catalogue, registre RGPD, droit à l'oubli
├── docs/              # architecture.md (Mermaid), notes_rapport.md, contrats_donnees.md, rapport/, captures/, guides/
└── outils/livrables/  # captures (Playwright), schéma (mermaid-cli), rapport (pandoc), diapositives (Marp)
```

## 10. Répartition des rôles du trinôme

### Rôles principaux (cahier des charges)


| Membre              | Compte GitHub  | Responsable du volet                        |
| ------------------- | -------------- | ------------------------------------------- |
| Rim ZAKI            | `Rimzaky19`    | Ingestion, lakehouse et qualité            |
| Chouaib IKTACHE     | `shovelbovel`  | Analytics et ML                             |
| Haitam SALAH-EDDINE | `Salah-Haitam` | Orchestration, visualisation et gouvernance |

Dépôt : https://github.com/Salah-Haitam/PrediMaint. Pour désigner un relecteur : `gh pr create --reviewer <compte GitHub>`.

### Tâches par phase


| Phase | Tâche                                     | Fait par | Relu par |
| ----- | ------------------------------------------ | -------- | -------- |
| 0     | Squelette, Docker Compose                  | Haitam   | —       |
| 1     | Générateur d'historique + simulateur IoT | Haitam   | Rim      |
| 1     | Schéma Postgres + connecteur Debezium     | Chouaib  | Rim      |
| 1     | Bronze en streaming                        | Rim      | Haitam   |
| 2     | Silver + Great Expectations + quarantaine  | Rim      | Chouaib  |
| 2     | Pseudonymisation                           | Haitam   | Rim      |
| 3     | Gold : cube et KPI                         | Chouaib  | Haitam   |
| 3     | Démo du rejeu Kappa                       | Rim      | Chouaib  |
| 4     | Features + modèle 1                       | Chouaib  | Rim      |
| 4     | Modèle 2 + comparaison                    | Rim      | Chouaib  |
| 4     | MLflow + Model Registry                    | Haitam   | Chouaib  |
| 5     | DAG Airflow                                | Haitam   | Rim      |
| 6     | Dashboard Superset                         | Rim      | Haitam   |
| 6     | Grafana + Prometheus                       | Chouaib  | Haitam   |
| 7     | OpenMetadata                               | Haitam   | Chouaib  |
| 7     | Droit à l'oubli                           | Rim      | Haitam   |
| 7     | Rôles et accès                           | Chouaib  | Haitam   |
| 8     | README, make demo, intégration            | Haitam   | tous     |
| 8     | Rapport et slides (chacun ses tâches)     | tous     | tous     |

### Règles de contribution

- Dans le journal (section 14), chaque phase liste ses tâches avec « Fait par » et « Relu par » (à la place de « Responsable »).
- Chaque tâche se fait sur une branche `phase-N-<tâche>` (ex. `phase-1-bronze-streaming`) et passe par une **pull request**
  relue par la personne indiquée. Chacun committe avec **son propre compte Git**.
- Avant d'ouvrir une PR, faire `git pull` sur `main` et rebaser sa branche dessus.
- Tout fichier de code créé pour une tâche porte, dans son commentaire d'en-tête, la ligne : `Responsable : <nom>`.

## 11. Plan en phases

- [X]  Phase 0 : architecture (Mermaid), squelette du dépôt, docker-compose minimal (Postgres, Kafka, MinIO, Spark)
- [X]  Phase 1 : générateurs de données, CDC Debezium, Bronze
- [X]  Phase 2 : Silver avec Great Expectations, quarantaine, pseudonymisation
- [X]  Phase 3 : Gold (cube et KPI), démo du rejeu Kappa
- [X]  Phase 4 : features, MLlib (2 modèles), MLflow
- [X]  Phase 5 : DAG Airflow de bout en bout
- [X]  Phase 6 : Superset, Grafana et Prometheus
- [X]  Phase 7 : gouvernance (OpenMetadata), RGPD, sécurité
- [X]  Phase 8 : README, `make demo`, notes pour le rapport et les slides
- [X]  Phase 9 : finalisation des livrables (captures, rapport PDF/Word, diapositives PDF/PPTX, oral, checklist)
- [X]  Phase 10 : correction de la démo — prédiction visible en direct (`make demo-panne`, Top 10 Superset)
- [X]  Phase 11 : Grafana corrigé (activité idle, capture complète) et mode soutenance (`make freeze-demo` / `unfreeze-demo`)

## 12. Règles de travail

1. **Une phase à la fois.** Ne jamais coder la phase suivante sans le « go » de l'utilisateur.
2. Fin de phase :
   - lancer les tests (`docker compose ps`, logs sans erreur, commandes de test) ;
   - vérifier qu'aucun secret n'est versionné ;
   - montrer `git status` ;
   - committer au format `phase N: <résumé>` ;
   - cocher la phase ici, compléter le journal (tâches, fait par, relu par) et inclure ce fichier dans le commit ;
   - travail par tâche sur une branche `phase-N-<tâche>`, avec une PR relue (cf. section 10) ;
   - rappeler l'objectif de la phase suivante et attendre « go ».
3. Code **commenté en français**, simple et lisible : il doit pouvoir être expliqué à l'oral.
4. Noter les choix, leurs justifications et leurs limites dans `docs/notes_rapport.md` au fil de l'eau.
5. Choix ambigu : **poser la question**, ne pas deviner.
6. Chaque membre travaille **sur sa propre machine**, avec son propre assistant, à partir de ce fichier. On ne prépare pas de code
   pour un autre membre sur sa machine.
   **Solution de repli** : si un membre ne peut pas exécuter l'environnement, le code est livré sous forme de fichier `.patch`.
   Le membre l'applique (`git apply`), le relit, le teste et le committe lui-même. La fiche de contribution indique alors
   **honnêtement qui a écrit quoi**.
7. Ne jamais ajouter de Co-Authored-By ni de mention "Generated with Claude Code" dans les commits ou les pull requests.
8. **Code gelé à v1.0. Toute modification avant la soutenance doit être une correction de bug bloquant, validée par le trinôme.**

## 13. Décisions

### Décisions prises

- Architecture Kappa.
- Catalogue OpenMetadata, dans un profil séparé ; plan B Unity Catalog OSS.
- **Spark depuis Airflow : option A** (`spark-submit` depuis l'image Airflow en Python 3.10, avec Java 17, pyspark et les mêmes jars ;
  versions centralisées dans `docker/versions.env`). L'option B est écartée parce que monter le socket Docker donne un accès root à l'hôte.
- **Historique rejoué dans Kafka** (`iot.sensors.history`), et non chargé directement en Bronze.
- Une seule application streaming (`spark.cores.max=2`, worker à 4 cœurs).
- Watermark uniquement dans Gold ; l'historique est rejoué avant le live.
- GE dans `foreachBatch`, avec quarantaine.
- MinIO : `spark_rw` est le seul sur bronze ; `bi_ro` a la lecture seule sur gold.
- Compaction CDC réglée en mode démo (valeurs de production documentées).
- **Code gelé à v1.0** (tag annoté `v1.0` sur `main`, release GitHub v1.0 avec le rapport et les diapositives en PDF).
- v1.1 : tag annoté `v1.1` (fiche de contribution et rapport corrigés) ; release GitHub v1.1 avec le rapport, les diapositives et la
  fiche de contribution en PDF.
- v1.2 : tag annoté `v1.2` (fiche de contribution finale, aucune relecture non enregistrée) ; release GitHub v1.2 avec le rapport,
  les diapositives et la fiche de contribution en PDF.
- v1.3 : tag annoté `v1.3` (fiche validée par le trinôme) ; release GitHub v1.3 avec le rapport, les diapositives et la fiche de
  contribution en PDF.
- v1.4 : tag annoté `v1.4` (fichier de contexte renommé `CONTEXTE_PROJET.md`) ; release GitHub v1.4 avec le rapport, les
  diapositives et la fiche de contribution en PDF.
- **Version rendue : v1.5** (tag annoté `v1.5` : « Version rendue — chiffres harmonisés, rapport final » ; release GitHub v1.5,
  marquée « latest », avec le rapport, les diapositives et la fiche de contribution en PDF). v1.0 à v1.4 restent inchangées.

### Décisions en attente

- (aucune)

## 14. Journal (décisions, problèmes, tâches : fait par / relu par)

### Phase 0

- Fait :

  - squelette du dépôt ; `docker-compose.yml` (postgres, kafka KRaft, minio, init-kafka, init-minio, spark-master, spark-worker,
    spark-client en profil `tools`) ;
  - image Spark personnalisée (Delta 3.3.3, hadoop-aws 3.3.4, spark-sql-kafka 3.5.10) ;
  - `docker/versions.env` ; `scripts/init.sh` (topics et buckets) ; politiques MinIO ;
  - `Makefile`, `scripts/compose.sh`, `scripts/check_phase0.sh` ;
  - `docs/architecture.md`, `docs/notes_rapport.md`, `README.md`.
- Décisions :

  - MinIO : fork `pgsty/minio:RELEASE.2026-08-04T00-00-00Z` et `pgsty/mc:RELEASE.2026-12-16T00-00-00Z`, car `minio/minio` renvoie 404.
  - Super-utilisateur Postgres `postgres_admin` (le préfixe `pg_` est réservé).
  - Les conteneurs d'init n'ont pas de profil (toujours lancés, idempotents).
  - `spark-client` (profil `tools`, 1 Go) sert au `spark-submit` à la demande et ne compte pas dans le budget `full`.
  - Topics internes de Connect : `connect.configs`, `connect.offsets`, `connect.status`, à reprendre en Phase 1.
  - Identifiants S3A passés par des variables d'environnement (`AWS_ACCESS_KEY_ID`, compte `spark_rw`).
  - Ports liés à `127.0.0.1` ; UI du Spark master sur 8180, du worker sur 8181 (8080 est réservé à Airflow).
- Vérifié :

  - tous les services sont `healthy` ;
  - 5 bases avec leurs propriétaires ; `debezium` a le rôle de réplication ; `wal_level=logical` ;
  - topics configurés comme prévu ;
  - 6 buckets ; `bi_ro` est refusé sur bronze ;
  - Python 3.10.12 ;
  - smoke test Delta réussi (1000/1000 lignes) ;
  - RAM au repos ≈ 1,1 Go.
- Problèmes :

  - `make.exe` est bloqué par une politique Windows dans la session de Claude (les commandes équivalentes ont été lancées à la main) ;
  - `spark-submit` n'est pas dans le PATH (on utilise `/opt/spark/bin/spark-submit`) ;
  - conversion des chemins par Git Bash (`MSYS_NO_PATHCONV=1`) ;
  - `spark-master` a été recréé une fois après le build ; le worker s'est reconnecté seul ;
  - `.wslconfig` n'est pas encore appliqué (Docker dispose de 8 Go).
- Tâches :


  | Tâche                    | Fait par            | Relu par |
  | ------------------------- | ------------------- | -------- |
  | Squelette, Docker Compose | Haitam SALAH-EDDINE | —       |

### Phase 1 (terminée)

- Tâches :


  | Tâche                                                       | Branche               | Fait par                                            | Relu par               | État             |
  | ------------------------------------------------------------ | --------------------- | --------------------------------------------------- | ---------------------- | ----------------- |
  | Générateur d'historique + simulateur IoT                   | `phase-1-generateurs` | Haitam SALAH-EDDINE                                 | Rim ZAKI               | fusionné (PR #1) |
  | Schéma Postgres + connecteur Debezium + service pannes live | `phase-1-cdc-bronze`  | Haitam (avec assistant) — prévu : Chouaib IKTACHE | Rim ZAKI (après coup) | fusionné         |
  | Bronze en streaming                                          | `phase-1-cdc-bronze`  | Haitam (avec assistant) — prévu : Rim ZAKI        | Haitam SALAH-EDDINE    | fusionné         |
- Fait (générateurs) :

  - `data_generator/` : `modele.py` (partagé), `generer_historique.py`, `simulateur_iot.py`, Dockerfile ;
  - `spark_jobs/ingestion/history_to_kafka.py` ;
  - services `iot-simulator` (profil `ingestion`) et `generator` (profil `tools`) ;
  - `docs/contrats_donnees.md`.
- Décisions :

  - le format JSON est commun aux deux topics capteurs (champs null conservés, `event_id = <machine_id>-<epoch_ms>`) ;
  - clé Kafka = `machine_id` ;
  - `./data` est monté en lecture seule sur `/data` dans Spark ;
  - seed 42 et fin d'historique au 2026-12-01 (fixes, pour la reproductibilité) ;
  - `machines.parquet` et `pannes.parquet` sont le contrat avec Chouaib ;
  - les pannes live vont dans `data/live/pannes_live.jsonl` ;
  - **décidé** : pendant la démo, chaque panne live crée une intervention corrective dans Postgres, pour que le CDC Debezium
    soit visible en direct (tâche de Chouaib, cf. `docs/contrats_donnees.md` §4).
- Vérifié :

  - 6 457 773 relevés et 1 370 pannes, avec 3,05 % de positifs ;
  - génération déterministe (md5 identiques) ;
  - 6 457 773 messages dans `iot.sensors.history` en 12 s, lz4, 323 Mo ;
  - le garde-fou anti-doublon refuse un second chargement ;
  - simulateur `healthy` (20 Mo), cycle dégradation → panne → arrêt → redémarrage testé ;
  - JSON identique entre l'historique et le live.
- Problèmes : voir `docs/notes_rapport.md` (Phase 1).
- Fait (CDC et Bronze) :

  - schéma `maintenance` et chargeur idempotent (`data_generator/charger_maintenance.py`) ;
  - Kafka Connect/Debezium (profil `ingestion`), slot `predimaint_slot`, `make cdc-reset` / `cdc-register` / `cdc-status` ;
  - service `intervention-writer` (panne live → INSERT `en_cours` → UPDATE `terminee`) ;
  - application `spark-streaming` (Bronze : 2 requêtes, 6 tables Delta, exactly-once) ; `make verif-bronze`.
- Décisions :

  - Silver et Gold relisent **Kafka directement** (pas Bronze), pour que le rejeu parte vraiment de l'offset 0 ;
  - Bronze est l'archive brute, en version fixe, jamais rejouée ;
  - `LOGIC_VERSION` est stockée dans `spark_jobs/LOGIC_VERSION` (versionné) ;
  - JSON Debezium sans schéma ; `decimal.handling.mode=double`.
- Vérifié :

  - Bronze = Kafka (historique : 6 457 773 = 6 457 773 ; CDC identique ; 0 doublon, 0 manquant) ;
  - cycle reset → snapshot → slot recréé ;
  - pannes live → `c` puis `u` dans le CDC.
- Guide : `docs/guides/phase-1.md`.

### Phase 2 (terminée)

- Tâches :


  | Tâche                                    | Branche          | Fait par                                     | Relu par                      | État     |
  | ----------------------------------------- | ---------------- | -------------------------------------------- | ----------------------------- | --------- |
  | Silver + Great Expectations + quarantaine | `phase-2-silver` | Haitam (avec assistant) — prévu : Rim ZAKI | Chouaib IKTACHE (après coup) | fusionné |
  | Pseudonymisation                          | `phase-2-silver` | Haitam (avec assistant)                      | Rim ZAKI (après coup)        | fusionné |
- Fait :

  - `quality/suites.py` (règles GE) ; `spark_jobs/silver/validation.py` (GE dans `foreachBatch`, moteur Spark,
    `unexpected_index_list` → `raison_rejet`) ;
  - `silver/capteurs.py` (typage, déduplication, GE, quarantaine) ; `silver/cdc.py` (dernier état par clé, MERGE, GE interventions) ;
  - `silver/pseudonymisation.py` (HMAC-SHA256 avec `PII_SALT` ; email, nom, prénom supprimés) ;
  - `common/flux.py` (lecture Kafka commune, référentiel machines lu dans le topic CDC) ;
  - `make test-silver`, `make verif-silver` ; guide `docs/guides/phase-2.md`.
- Décisions :

  - GE 1.25.0 (+ numpy 1.26.4, pandas 2.2.3) dans `docker/spark/requirements.txt`, réutilisé par l'image Airflow ;
  - les doublons d'`event_id` vont en quarantaine (raison `doublon`) ; déduplication entre lots par anti-jointure sur Silver
    (partitions `mois` du lot), sans état streaming ni watermark ;
  - tables Silver à chemin fixe (`silver/<table>`) avec colonne `logic_version` ; la dédup ne regarde que la version courante ;
  - `nom` et `prenom` sont supprimés aussi (pas seulement l'email) ; `technicien_id` est gardé comme clé technique ;
  - driver streaming à **1,5 Go** (plafonds JVM hors heap + `MALLOC_ARENA_MAX=2`) ; compensé par kafka 0,8 Go,
    simulateur et writer 64 Mo, prometheus 0,25 Go, airflow 1,6 Go (total ≈ 10,98 Go) ;
  - `CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS=10000` (sinon connecteur `UNASSIGNED` 5 min après un redémarrage de Kafka).
- Vérifié (`make verif-silver`) :

  - historique : Silver 6 444 864 + quarantaine 12 909 = 6 457 773 messages Kafka ;
  - quarantaine 0,200 %, chaque type égal aux anomalies injectées (3 230 / 3 230 / 3 226 / 3 223) ;
  - 0 doublon ; aucune des 74 valeurs personnelles de Bronze trouvée en Silver ;
  - dimensions = clés vivantes Kafka ;
  - `verif-bronze` toujours OK ; driver ≈ 1,07 Go sur 1,5 Go, 0 OOM.

### Phase 3 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | Gold : cube et KPI | `phase-3-gold-rejeu` | Haitam (avec assistant) — prévu : Chouaib IKTACHE | Haitam SALAH-EDDINE | fusionné |
  | Démo du rejeu Kappa | `phase-3-gold-rejeu` | Haitam (avec assistant) — prévu : Rim ZAKI | Chouaib IKTACHE (après coup) | fusionné |
- Fait :

  - `gold/cube.py` : étoile (`dim_machine`, `dim_technicien`, `dim_piece`, `dim_temps`, `fait_interventions`), `kpi_machine`,
    `kpi_rollup` (ROLLUP site/ligne/machine), `cube_pannes` (CUBE site/type_machine/type_panne/mois) ; recalcul à chaque lot
    `silver_cdc` ; même fonction en batch (`gold/cube_job.py`, `make gold-cube`) ;
  - `gold/mesures.py` : agrégats horaires par machine ; live = fenêtre 1 h + **watermark 10 min** (seul watermark) ;
    historique = MERGE de sommes additives, sans watermark, idempotent (`spark.databricks.delta.write.txnAppId/txnVersion`) ;
  - `make replay` (`scripts/replay.sh`, `V=n` pour revenir), `make replay-rapport`, `make verif-gold` ;
  - règle v2 (`quality/suites.py`) : un seul capteur muet → relevé conservé (`nb_capteurs_manquants`, ajouté par `mergeSchema`) ;
  - robustesse : métaspace 384 Mo, healthcheck sur les executors (`common/sante_streaming.py`), chien de garde dans `streaming_app.py`.
- Décisions :

  - `LOGIC_VERSION` = **2** (committée) ; les lignes v1 restent dans les tables, les lecteurs filtrent sur la version courante ;
  - `txnAppId` = identifiant aléatoire stocké dans le dossier du checkpoint (`config.id_idempotence`) : un checkpoint neuf
    (rejeu ou suppression) donne un nouvel identifiant, sinon Delta ignore les écritures dont les batchId sont déjà « vus » ;
  - driver streaming : tas 640 Mo + rétention réduite de l'interface Spark (`spark.ui.retained*`).
  - tables Gold du cube réécrites entièrement (petites) ; `mesures_horaires` partitionnée par `source`.
- Problèmes : métaspace saturée (driver bloqué mais healthcheck vert) ; premier rejeu v2 sans aucune écriture (txnAppId sans
  version) — détails dans `docs/notes_rapport.md`.
- Guide : `docs/guides/phase-3.md`.

### Phase 4 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | Features + modèle 1 | `phase-4-ml` | Haitam (avec assistant) — prévu : Chouaib IKTACHE | Rim ZAKI (après coup) | fusionné |
  | Modèle 2 + comparaison | `phase-4-ml` | Haitam (avec assistant) — prévu : Rim ZAKI | Chouaib IKTACHE (après coup) | fusionné |
  | MLflow + Model Registry | `phase-4-ml` | Haitam (avec assistant) | Chouaib IKTACHE (après coup) | fusionné |
- Fait :

  - `ml/features.py` → `gold/features_ml` (1 077 323 lignes, 3,05 % de positifs) : fenêtres `rowsBetween(-(n-1), 0)` uniquement,
    moyennes mobiles, écarts-types, lags, tendance, z-score 7 j ; label = panne corrective dans ]t0, t0 + 24 h] ; `en_arret` exclu ;
  - `ml/entrainement.py` : baseline (z-score d'un capteur), régression logistique, GBT ; split temporel train / validation / test
    avec 1 jour d'embargo ; sous-échantillonnage + poids de classe ; seuil = F1 max sur la validation ; MLflow (params, métriques,
    matrice de confusion, importances) ; Model Registry `predimaint_panne_24h`, alias `champion` (tag `seuil`) ;
  - `ml/scoring.py` → `gold/predictions` (MERGE sur machine, heure, version du modèle) ;
  - service `mlflow` (2.22.5, Postgres + artefacts MinIO via proxy, compte MinIO `mlflow_rw`) ; `scripts/env_update.sh` ;
  - `make mlflow`, `ml-features`, `ml-train`, `ml-score`, `ml`, `verif-ml` ; guide `docs/guides/phase-4.md`.
- Résultats (test) : baseline F1 0,607 / AUC 0,838 ; LR 0,764 / 0,926 ; **GBT champion 0,777 / 0,929**. AUC < 0,97 : pas de cas
  difficiles ajoutés au générateur (effet des données synthétiques documenté dans `notes_rapport.md`).
- Décisions :

  - executors batch à **768 Mo** (`spark-defaults.conf`), streaming à 1 Go ; plafonds hors tas des executors et `MALLOC_ARENA_MAX=2`
    (un executor de 1 Go occupait ≈ 1,5 Go, OOM-kill du worker pendant l'entraînement) ;
  - spark-client à 1,5 Go (profil `tools`) ; le driver d'entraînement monte à ≈ 1,48 Go → **à surveiller dans Airflow (1,6 Go) en Phase 5** ;
  - choix du champion sur le F1 de **validation** ; scoring des 7 derniers jours.
- Problèmes : `Wrong FS` à l'enregistrement du modèle (`fs.defaultFS=s3a://mlflow`), `load_model` en échec sur S3A (chargement
  en 3 étapes) — détails dans `docs/notes_rapport.md`.
- Vérifié (`verif-ml`) : 0 différence au test anti-fuite, positifs 3,05 %, périodes disjointes, champion avec seuil, 390 prédictions.
- Guide : `docs/guides/phase-4.md`.

### Phase 5 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | DAG Airflow | `phase-5-airflow` | Haitam SALAH-EDDINE (avec assistant) | Rim ZAKI (après coup) | fusionné |
- Fait :

  - image `docker/airflow/Dockerfile` (option A : Airflow 2.10.5 Python 3.10, Java 17, venv `/opt/venv-spark` avec pyspark 3.5.10,
    delta, requirements Spark, mêmes jars, même `spark-defaults.conf`) ; `docker/airflow/demarrer.sh` (migration, admin,
    scheduler `--skip-serve-logs` + webserver dans un conteneur, LocalExecutor, `PARALLELISM=1`) ; service `airflow` (2,1 Go) ;
  - `.env.example` : `AIRFLOW_ADMIN_PASSWORD`, `AIRFLOW_WEBSERVER_SECRET`, `AIRFLOW_FERNET_SECRET` (clé Fernet dérivée) ;
  - DAG `airflow/dags/predimaint_pipeline.py` : controles_qualite → gold_cube → features → entrainement → evaluation →
    enregistrement → scoring (03:00 UTC, `CronTriggerTimetable`, catchup off, retries 2, une tâche à la fois, décision par XCom) ;
  - `spark_jobs/qualite/controles_lot.py` + suites batch (`quality/suites.py`) ; `spark_jobs/ml/registre.py`
    (évaluer / enregistrer / tout : AUC ≥ 0,80, F1 > baseline, F1 validation ≥ champion − 0,01) ; `entrainement.py` tague `lot` ;
  - Makefile : `qualite`, `airflow`, `airflow-run` (`scripts/airflow_run.sh`), `airflow-status` ; `--no-deps` sur les `run` de spark-client ;
  - guide `docs/guides/phase-5.md`.
- Décisions :

  - budget : airflow 1,6 → 2,1 Go (Airflow ≈ 650 Mo + driver d'entraînement ≈ 1,2 Go, OOM à 1,6 Go), compensé par postgres 0,4,
    kafka 0,7, superset 0,9, grafana 0,2, kafka-exporter 0,05 Go (total `full` ≈ 10,98 Go inchangé) ;
  - `.wslconfig` créé le 17/12 (`memory=12GB`, `swap=8GB`, PC de 15,6 Go) : Docker voit **11,68 GiB**, 32 CPU ;
  - `make airflow` construit seulement l'image Airflow (un `up --build` recréait spark-master).
- Vérifié :

  - 2 exécutions complètes en succès (v2 puis v3 champion ; la 2e a survécu à un arrêt de Docker en plein entraînement) ;
  - pic mémoire Airflow ≈ 1,76 Go / 2,1 Go, 0 OOM ; `verif-ml`, `verif-bronze`, `verif-silver`, `verif-gold` OK après redémarrage.
- Limites : `make ml-train` complet non rejoué (seul `registre.py evaluer` testé depuis l'image Spark) ; superset, grafana,
  kafka-exporter à mesurer en Phase 6 (profil `full` complet).
- Guide : `docs/guides/phase-5.md`.

### Phase 6 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | Dashboard Superset | `phase-6-visualisation` | Haitam (avec assistant) — prévu : Rim ZAKI | Haitam SALAH-EDDINE | fusionné |
  | Grafana + Prometheus | `phase-6-visualisation` | Haitam (avec assistant) — prévu : Chouaib IKTACHE | Haitam SALAH-EDDINE | fusionné |
- Fait :

  - image `docker/superset/` (Superset 4.1.3 + psycopg2 + **DuckDB 1.1.3 / duckdb-engine**, extensions `httpfs` et `delta`
    téléchargées à la construction) ; `superset_config.py` (métadonnées Postgres, SimpleCache, identifiants `bi_ro` injectés
    à chaque connexion DuckDB depuis l'environnement) ; `demarrer.sh` (migration, admin, init, **import du ZIP**, gunicorn 2 workers) ;
  - `superset/creer_dashboard.py` (API REST : connexion, 4 jeux de données virtuels sur la dernière `logic_version`, 11 graphiques,
    tableau de bord `predimaint`) et `superset/dashboard_predimaint.zip` (export versionné, sans secret) ;
  - `kafka-exporter`, `prometheus` (rétention 2 j), `grafana` provisionné (source + tableau de bord en 3 lignes : Kafka,
    Spark streaming, capteurs) ; JSON généré par `monitoring/generer_dashboard_grafana.py` ;
  - métriques : `common/metriques.py` (exporteur stdlib) ; listener `SuiviPrometheus` dans `streaming_app.py` (lag
    `maxOffsetsBehindLatest`, débit, durée des lots, executors) ; simulateur instrumenté (400 séries capteurs, état des machines) ;
  - Makefile : `viz`, `superset-dashboard`, `superset-export`, `grafana-dashboard`, `metriques` ; `.env.example` :
    `SUPERSET_SECRET_KEY`, `SUPERSET_ADMIN_PASSWORD`, `GRAFANA_ADMIN_PASSWORD`.
- Décisions :

  - Superset lit Gold avec **DuckDB** embarqué (pas de Spark Thrift ni Trino : budget RAM/cœurs) ; compte `bi_ro` uniquement ;
  - lag des consommateurs mesuré par Spark (listener), car Spark ne valide pas ses offsets dans un groupe Kafka ;
  - exporteur Prometheus en bibliothèque standard (pas de reconstruction des images Spark/Airflow).
- Vérifié :

  - les 4 jeux de données répondent via l'API Superset (113 / 100 / 540 / 100 lignes ; pannes par site 475 / 474 / 457) ;
  - import automatique testé sur une base `superset` vidée ; aucun secret dans le ZIP ;
  - Prometheus : 4 cibles `up`, 400 séries capteurs, débit live ≈ 18 msg/s, lag des requêtes = 0 ; Grafana : tableau de bord
    provisionné, source Prometheus OK ;
  - profil `full` complet (15 conteneurs) au repos : **≈ 5,85 Go** (pire cas pendant le DAG ≈ 8,2 Go) ; superset 343 Mo,
    grafana 74 Mo, prometheus 31 Mo, kafka-exporter 9 Mo.
- Limite : rendu visuel des graphiques Superset non vérifié dans un navigateur par l'assistant (requêtes vérifiées par l'API).
- Guide : `docs/guides/phase-6.md`.

### Phase 7 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | OpenMetadata | `phase-7-gouvernance` | Haitam SALAH-EDDINE (avec assistant) | Chouaib IKTACHE (après coup) | fusionné |
  | Droit à l'oubli | `phase-7-gouvernance` | Haitam (avec assistant) — prévu : Rim ZAKI | Haitam SALAH-EDDINE | fusionné |
  | Rôles et accès | `phase-7-gouvernance` | Haitam (avec assistant) — prévu : Chouaib IKTACHE | Haitam SALAH-EDDINE | fusionné |
- Fait :

  - droit à l'oubli : registre `droits_oubli` (base `maintenance`, hors CDC, respecté par `charger_maintenance.py` et
    `service_pannes_live.py`) ; `scripts/droit_oubli.sh` (Postgres → CDC → arrêt du streaming → `governance/droit_oubli.py`
    attendre / effacer / verifier → redémarrage → tombstone et compaction Kafka) ; `make droit-oubli T=<id>` ;
  - `superset/roles.py` (rôle Analyste en lecture seule, sans SQL Lab, utilisateur `analyste`) ; `scripts/verif_superset_roles.py`
    (`make verif-roles`) ; `scripts/verif_acces_minio.sh` (`make verif-acces`, 18 cas) ; `governance/registre_rgpd.md` ;
  - OpenMetadata 1.6.8 (profil `governance` : opensearch, openmetadata-migrate, openmetadata-server ; `om-ingestion` en `tools`,
    image allégée `docker/openmetadata/`) ; `governance/demo_openmetadata.py`, `governance/verif_openmetadata.py` ;
    `scripts/governance.sh` ; cibles `governance`, `demo-governance`, `verif-governance` ; `up-full` arrête OpenMetadata ;
  - `.env.example` : `SUPERSET_ANALYSTE_PASSWORD`, `OPENMETADATA_FERNET_KEY`, `OPENMETADATA_ADMIN_PASSWORD`
    (`env_update.sh` sait générer une clé Fernet et un mot de passe « complexe ») ; guide `docs/guides/phase-7.md`.
- Décisions :

  - **connecteur Delta Lake natif retenu** (configuration storage S3, delta-rs) ; plan B non nécessaire ; colonnes lues dans le
    schéma Delta (le client d'origine lisait toute la table) ; base source cataloguée par le connecteur PostgreSQL ;
  - lignage, tags, glossaire, descriptions et équipes propriétaires par l'API REST (idempotent) ; topics Kafka non catalogués ;
  - opensearch 1 → 1,25 Go (saturé) ; budget governance 4,65 Go (mesuré ≈ 2,6 Go) ;
  - Bronze garde les tombstones (clé seule) pour rester une copie exacte des offsets Kafka.
- Problèmes : tombstone effacé de Bronze (réingéré, job corrigé) ; dépendances `keyring`/`jaraco` et `pandas` de l'ingestion
  OpenMetadata ; dernier bloc de `roles.py` non exécuté par `superset shell` — détails dans `docs/notes_rapport.md`.
- Vérifié :

  - `make droit-oubli T=7` : 0 valeur personnelle (email, matricule, hash) dans Bronze/Silver/Gold, time travel impossible,
    compaction Kafka (2 tombstones restants), chargeur « 23 techniciens (1 effacé) » ; contrôle positif sur le no 8 ;
  - `verif-bronze`, `verif-silver`, `verif-gold` OK après effacement ; `verif-roles` 6/6 ; `verif-acces` 18/18 ;
  - `verif-governance` OK (23 tables Delta, 5 Postgres, tags PII, glossaire, propriétaires, lignage) ; démo relancée 2 fois ;
  - retour au profil `full` : 15 services `healthy`, streaming reparti des checkpoints.
- Limite : interface web d'OpenMetadata non vérifiée dans un navigateur par l'assistant (contrôles par l'API).
- Guide : `docs/guides/phase-7.md`.

### Phase 8 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | README, `make demo`, intégration | `phase-8-livrables` | Haitam SALAH-EDDINE (avec assistant) | tous (à confirmer) | fusionné |
  | Rapport et diapositives (brouillons) | `phase-8-livrables` | Haitam (avec assistant) — chacun complète ses parties | tous (à faire) | fusionné |
- Fait :

  - `scripts/demo.sh` (`make demo`, idempotent : images, `full` + ingestion, healthchecks, historique, lag, champion ou DAG,
    contrôles d'accès, bilan) ;
  - `docs/rapport/rapport.md` (≈ 5 000 mots, 11 sections + 2 annexes, phrase de méthodologie sur l'assistant de code) et
    `docs/rapport/README.md` (conversion pandoc) ; `docs/soutenance.md` (13 diapositives Marp, qui présente quoi) ;
    `docs/demo_script.md` (12 min, préparation, plan B) ; `docs/fiche_contribution.md` ; `docs/fiche_proposition.md` ;
  - README (état, démonstration, livrables) ; schéma d'architecture corrigé (Silver et Gold relisent Kafka) ; guide
    `docs/guides/phase-8.md` ; `preuves/` ignoré par Git.
- Décisions :

  - fiche de contribution fondée sur l'historique Git : tous les commits et PR viennent du compte de Haitam, aucune relecture
    enregistrée sur GitHub ; les relectures « après coup » sont marquées « à confirmer » ; chaque membre complète sa section ;
  - le droit à l'oubli (≈ 8 min) et OpenMetadata (arrêt de `full`) sont montrés par des journaux et captures préparés la veille,
    avec une option en direct.
- Vérifié : `make demo` en 40 s sur la plateforme démarrée (15 services healthy, 6 457 773 messages d'historique, lag 0,
  champion v3, droits MinIO et rôle Analyste conformes, 4/4 cibles Prometheus).
- Reste à faire par le trinôme : relectures, sections personnelles du rapport et de la fiche de contribution, image
  `architecture.png` pour la diapositive 4, mise en page Word/PDF, répétition, vidéo de secours.
- Guide : `docs/guides/phase-8.md`.

### Phase 9 (terminée)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | Captures des interfaces, schéma, rapport et diapositives exportés | `phase-9-finalisation` | Haitam SALAH-EDDINE (avec assistant) | tous (à faire) | fusionné |
  | Conformité au cahier des charges, questions du jury, checklist finale | `phase-9-finalisation` | Haitam SALAH-EDDINE (avec assistant) | tous (à faire) | fusionné |
- Fait :

  - `outils/livrables/` (versionné sans `node_modules/`, `.venv/`, `build/`) : `package.json` (Playwright 1.49.1,
    mermaid-cli 11.4.2, Marp 4.0.3), `requirements.txt` (pypandoc-binary 1.15, pypdf 5.1.0) ; `captures.mjs` (connexion réelle,
    échec si erreur, « No data » ou page de connexion) ; `construire_rapport.py`, `modele_rapport.html`, `rapport.css`,
    `imprimer_pdf.mjs` ; `construire_slides.sh` ; cibles `livrables-outils`, `captures`, `captures-governance`, `schema`,
    `rapport`, `slides`, `livrables` ;
  - `docs/captures/` : 15 captures (Superset en Analyste, Grafana, MLflow, Airflow, Spark, OpenMetadata tags/lignage/glossaire)
    + `architecture.png` (mermaid-cli, fond blanc, 4 752 px) ;
  - rapport : figures intégrées (architecture, MLflow, Airflow, Superset, Grafana, OpenMetadata) ; page de titre (PrediMaint,
    module, EMSI, 3 membres) ; `rapport.pdf` **21 pages** (titre, sommaire numéroté, 18 pages de contenu, annexes ; corps
    11 pt ; numéros de page) et `rapport.docx` (11 pt, A4, pied de page numéroté, table des matières en champ Word) ;
    `docs/rapport/conformite_cdc.md` ;
  - diapositives : 14 (architecture en diapositive 4, nouvelle diapositive « MLOps en images », Superset et lignage) →
    `docs/soutenance.pdf`, `docs/soutenance.pptx` ;
  - `docs/questions_jury.md` (30 questions), `docs/checklist_finale.md`, guide `docs/guides/phase-9.md`, README (livrables).
- Corrigé grâce à la vérification visuelle (détails dans `docs/notes_rapport.md`) :

  - mise en page du tableau de bord Superset cassée par le réimport (cases reliées par uuid absent) : `creer_dashboard.py`
    écrit `uuid` et `sliceName`, ZIP réexporté, graphique renommé « Pannes par site et type de machine » ;
  - 7 runs MLflow « RUNNING » orphelins (arrêts brutaux de la Phase 5) passés à `KILLED` avec un tag `note` ;
  - connexion Grafana par formulaire ; fenêtre de présentation du registre MLflow fermée ; panneau du lignage fermé.
- Décisions :

  - PDF sans LaTeX : pandoc → HTML → Chromium, table des matières numérotée en deux passages (pypdf) ;
  - sauts de page forcés retirés à la conversion (27 → 21 pages) pour respecter les 15 à 20 pages ; `rapport.md` reste la source ;
  - `rapport.pdf` et `soutenance.pdf` versionnés par exception à `*.pdf` (le cahier des charges reste hors du dépôt).
- Limites : nombre de pages du Word non mesuré (ni Word ni LibreOffice sur le poste) ; PPTX Marp en images (non modifiable) ;
  Marp utilise le Chrome du poste (le Chromium de Playwright dépasse le délai) ; `make` bloqué dans la session de l'assistant,
  commandes équivalentes lancées à la main.
- Vérifié : 15 captures relues à l'œil ; retour au profil `full` et contrôles de `make demo` (voir le commit).
- Reste à faire par le trinôme : `docs/checklist_finale.md` (relectures GitHub, sections personnelles de la fiche de
  contribution, test d'installation sur un autre PC, répétition, vidéo de secours, accès du professeur).
- Guide : `docs/guides/phase-9.md`.

### Phase 10 (terminée) : prédiction visible en direct

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | Panne de démonstration + scoring de démonstration + Top 10 Superset | `phase-10-demo-panne` | Haitam SALAH-EDDINE (avec assistant) | Chouaib IKTACHE (à faire) | fusionné |
- Fait :

  - `data_generator/demo_panne.py` + lecture des commandes dans `simulateur_iot.py` (dégradation forcée, même signature,
    accélérée : 600 s par défaut) ; `spark_jobs/ml/scoring_demo.py` (toutes les 30 s, heure en cours estimée sur 3 min de Silver,
    mêmes features, champion et seuil, MERGE dans `gold/predictions`) ; `scoring.py` découpé (`champion`, `predire`, `ecrire`),
    `features.mesures_par_heure` ; cibles `demo-panne` (`M`, `TYPE`, `DUREE`) et `demo-score` ;
  - Superset : « Top 10 des machines par risque » (seuil en ligne), cache de 30 s sur les prédictions, rafraîchissement 60 s,
    12 graphiques ; ZIP réexporté ;
  - `docs/demo_script.md` (lancement à 3:00, alerte à 8:30, plan B), rapport § 7.1 (seuil 0,955 et poids de classes, mode démo),
    `docs/questions_jury.md` (Q19 seuil, Q31 panne de démo), notes, guide `docs/guides/phase-10.md`, README, checklist ;
    captures Superset (alerte visible), MLflow (champion v4), Airflow et Spark refaites ; rapport et diapositives régénérés.
- Décisions : mode **de démonstration** seulement (le scoring normal reste nocturne) ; M-042 + roulement par défaut (sonde :
  probabilité qui sature vers 0,97, sensibilité variable selon les machines) ; fenêtre de 3 min, cycle de 30 s.
- Vérifié : alerte écrite dans Gold **4,8 min** (puis 4,7) après la commande sur M-042 avec le champion v3 (seuil 0,956), et
  **6,5 min** sur M-061 avec le champion v4 (seuil 0,955, promu par l'exécution nocturne du 18/12), avant la panne à 10 min ;
  visible dans Superset ≤ 8 min (commande lancée à 0:30 dans le script de démo) ; mise en page intacte après redémarrage de Superset (réimport du ZIP).
- Limites : seuil non calibré (≈ 40 % de probabilité réelle) ; heures live à 720 relevés contre 6 dans l'historique ;
  une machine ne se réutilise pas dans l'heure de sa panne.
- Guide : `docs/guides/phase-10.md`.

### Phase 11 (terminée) : Grafana corrigé, mode soutenance (gel)

- Tâches :

  | Tâche | Branche | Fait par | Relu par | État |
  | --- | --- | --- | --- | --- |
  | Grafana : diagnostic et correction du tableau de bord temps réel | `phase-11-grafana-gel` | Haitam (avec assistant) — volet prévu : Chouaib IKTACHE | Chouaib IKTACHE (à faire) | fusionné |
  | Mode soutenance : `make freeze-demo` / `unfreeze-demo` | `phase-11-grafana-gel` | Haitam SALAH-EDDINE (avec assistant) | Rim ZAKI (à faire) | fusionné |
- Diagnostic Grafana : les 4 cibles Prometheus sont `up` et toutes les expressions renvoient des séries. Les vraies causes :
  - panneau rouge : faux positif, les requêtes sans nouvelle donnée n'émettent que `onQueryIdle` (ignoré), et un lot
    `silver_cdc` (recalcul du cube) dure de 2 à 3 min ;
  - moitié basse vide : chargement paresseux de Grafana dans la capture ;
  - fenêtre d'1 h trop large après un redémarrage.
- Fait :
  - métrique `predimaint_streaming_actif_ts` (micro-batch ou idle) ; panneau « dernière activité » orange > 4 min, rouge > 10 min ;
  - fenêtre par défaut de 15 min ;
  - `captures.mjs grafana` (fenêtre de 2 200 px, garde « 3 sources up depuis 5 min », refus si « No data ») ;
  - `scripts/gel_demo.sh` (gel / degel / etat) : DAG en pause et alias MLflow `demo` lu par `scoring_demo.py` ; chargement du
    modèle par numéro de version ; état du gel affiché par `make demo` ;
  - `docs/demo_script.md`, `docs/checklist_finale.md` (« la veille : make freeze-demo, puis mesurer M-042, M-061, M-010 »),
    rapport § 7.1 et § 7.2, README, notes, guide `docs/guides/phase-11.md`.
- Vérifié :
  - Grafana redémarré : tableau de bord provisionné à l'identique ;
  - 5 min de surveillance : âge maximal de l'activité ≈ 175 s (vert) ;
  - capture prise après plus de 15 min de fonctionnement : 22 panneaux avec données ;
  - gel / dégel / regel testés ;
  - plateforme gelée sur la v4 (seuil 0,955) : M-010 + 5,5 min, M-061 + 6,5 min, M-042 + 8,1 min (machine tombée 1 h avant).
- État laissé : **plateforme gelée** (v4).

### Version v1.5 (20/12/2026) : chiffres harmonisés, rapport final

- Demande de Haitam, après une vérification complète des livrables.
- Chiffres harmonisés dans tous les documents (rapport, soutenance, README, `demo_script.md`, guides, `questions_jury.md`) :
  **12 phases** (0 à 11), délai d'alerte de `make demo-panne` **5 à 8 min**, seuil **0,955**.
- `make rapport` produit désormais le logo EMSI et les tables des matières remplies (PDF et Word) : rien n'est plus ajouté à la
  main. Schéma détaillé en **annexe C**, page A4 paysage (texte ≈ 1,5 fois plus grand) ; rapport toujours à 21 pages
  (tableaux sécables, captures ≤ 100 mm). Numéros de page de `conformite_cdc.md` mis à jour.
- Démonstration : machine **M-010** (mesures du 20/12, plateforme gelée v4 : M-010 5,3 min, M-061 6,1 min, M-042 5,2 min ;
  M-010 retenue pour sa régularité). Journaux de preuve produits dans `preuves/` (non versionné) : `verifs.log` (7 contrôles OK),
  `droit_oubli.log` (technicien 15 effacé, KPI identiques avant / après), `replay-rapport.log` (v1 / v2 conformes au rapport).
- Mots de passe des interfaces web passés à « admin123 » dans le `.env` local (OpenMetadata : « Admin123@ », sa politique refuse
  « admin123 ») ; mots de passe internes inchangés. Rien de cela n'est versionné.

### Règle de travail modifiée (16/12/2026, validée par Haitam)

- Les phases s'enchaînent **sans attendre de « go »** entre elles. Les autres règles restent valables.
- Une branche par phase, avec une PR fusionnée après les tests ; les relecteurs prévus relisent après coup.
- Les tâches prévues pour Rim ou Chouaib et réalisées par Haitam avec un assistant sont notées
  « Fait par : Haitam (avec assistant) — prévu : <nom> ».
- Un guide `docs/guides/phase-N.md` est écrit à la fin de chaque phase.
- **Reprise après interruption** : regarder la dernière phase cochée en section 11 et la dernière entrée de ce journal.
