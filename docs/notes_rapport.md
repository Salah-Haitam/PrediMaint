# Notes pour le rapport (choix, justifications, limites)

> Notes complétées au fil des phases. Elles servent de matière première au rapport de 15 à 20 pages et aux slides.

---

## Phase 0 : socle technique

### 1. Architecture Kappa plutôt que Lambda
- **Choix** : Kappa. Un seul chemin de traitement (Spark Structured Streaming) ; le retraitement se fait en rejouant le journal Kafka.
- **Justification** :
  - Les capteurs IoT sont des données nativement événementielles.
  - Le CDC Debezium produit lui aussi un flux d'événements.
  - Une seule logique métier évite le risque principal de Lambda : écrire la même logique deux fois, en batch et en streaming, et
    obtenir des résultats divergents.
  - Même l'historique (fichiers CSV/Parquet) est **rejoué dans Kafka** (`iot.sensors.history`) : tout passe par le journal.
- **Ce qu'on démontre** : le rejeu (`make replay`). On change la logique, on incrémente `LOGIC_VERSION` et on reconstruit Silver et Gold
  depuis l'offset 0.
- **Limites** :
  - coût du rejeu (temps de recalcul proportionnel à l'historique) ;
  - coût disque de la rétention infinie ;
  - les tables compactées ne rejouent que le dernier état (voir la section 4).

### 2. Kafka en mode KRaft
- Pas de Zookeeper : un seul conteneur joue à la fois le rôle de broker et de contrôleur. On économise un service et environ 0,5 Go de RAM.
  C'est aussi le mode standard depuis Kafka 3.3, et le seul mode possible dans Kafka 4.
- `auto.create.topics.enable=false` : tous les topics sont créés par `scripts/init.sh` avec une configuration **explicite et documentée**.
- **Limite** : un seul broker, donc un facteur de réplication de 1 et aucune tolérance aux pannes. C'est acceptable en local, mais il faudrait au moins 3 brokers en production.

### 3. Rétention des topics capteurs : infinie
| Topic | Partitions | Configuration |
|---|---|---|
| `iot.sensors.raw` | 3 | `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1` |
| `iot.sensors.history` | 3 | `cleanup.policy=delete`, `retention.ms=-1`, `retention.bytes=-1` |

- **Pourquoi** : en Kappa, Kafka **est** la source de vérité. Si un message est supprimé par la rétention, on ne peut plus le rejouer,
  et Silver et Gold reconstruits seraient incomplets.
- **RGPD** : ces topics ne contiennent **aucune donnée personnelle** (seulement `machine_id` et les mesures). Une rétention infinie ne pose
  donc pas de problème de minimisation.
- **Limite et alternative en production** : le disque grossit sans limite. En production, on utiliserait le *tiered storage* de Kafka
  (segments anciens déplacés sur S3), ou une rétention bornée (par exemple 1 an) complétée par un snapshot Bronze servant de point de départ du rejeu.

### 4. Topics CDC : compaction
| Topic | Configuration |
|---|---|
| `maintenance.public.{machines,interventions,pieces,techniciens}` | `cleanup.policy=compact` |

- **Pourquoi** : Kafka garde le **dernier état** de chaque ligne (clé = clé primaire). C'est suffisant pour reconstruire les dimensions.
- **Droit à l'oubli** : un *tombstone* (message de valeur nulle) sur la clé d'un technicien fait disparaître toutes ses versions après compaction.
- **Réglages démo et production** :

  | Paramètre | Démo | Production typique | Effet |
  |---|---|---|---|
  | `segment.ms` | 60000 (1 min) | 604800000 (7 j) | Seul un segment fermé peut être compacté |
  | `min.cleanable.dirty.ratio` | 0.01 | 0.5 | Proportion de « sale » qui déclenche le nettoyage |
  | `delete.retention.ms` | 60000 (1 min) | 86400000 (24 h) | Durée de vie d'un tombstone |

  Les valeurs de démo rendent la compaction visible en quelques minutes pendant la soutenance. En production, elles provoqueraient
  un nettoyage permanent (charge CPU et disque inutile).
- **Limite** : un topic compacté ne conserve pas l'historique des modifications d'une ligne. Si l'on voulait l'historique complet
  (SCD de type 2), il faudrait le construire dans Silver au fil de l'eau, ou garder un topic non compacté.

### 5. Lakehouse : Delta Lake sur MinIO
- **Delta Lake** apporte :
  - transactions ACID sur du stockage objet ;
  - time travel (historique des versions) ;
  - `MERGE` pour le CDC ;
  - `DELETE` et `VACUUM` pour le droit à l'oubli.
- **MinIO** (API S3) remplace un vrai S3 en local. Spark y accède avec S3A (`hadoop-aws` 3.3.4, la même version que le Hadoop embarqué
  dans Spark 3.5).
- **Image MinIO** : MinIO a cessé de publier ses images officielles (`minio/minio` renvoie 404 sur Docker Hub en décembre 2026).
  Nous utilisons le fork communautaire **`pgsty/minio`** (même binaire, mêmes commandes `mc`).
  - Limite : ce n'est pas une image officielle.
  - Alternatives : RustFS, SeaweedFS, ou compiler MinIO depuis les sources.
- **Buckets** : `bronze`, `silver`, `gold`, `quarantine`, `checkpoints`, `mlflow`.

### 6. Checkpoints versionnés
- Chemin : `s3a://checkpoints/<job>/v<LOGIC_VERSION>/`.
- **Pourquoi** : un checkpoint mémorise les offsets Kafka déjà traités. Avec le même checkpoint, `startingOffsets=earliest` serait
  **ignoré** : Spark reprendrait là où il s'était arrêté. Changer de répertoire à chaque version garantit un vrai rejeu depuis l'offset 0.
- Effet de bord utile : les anciens checkpoints sont conservés, ce qui permet de revenir à la version précédente.

### 7. Sécurité dès la Phase 0
- **PostgreSQL** :
  - une seule instance pour économiser la RAM, mais **une base et un utilisateur par service** ;
  - `REVOKE ALL ... FROM PUBLIC` sur chaque base ;
  - `debezium` a le rôle de réplication et seulement `SELECT` sur la base `maintenance`.
  - Le super-utilisateur s'appelle `postgres_admin`, car PostgreSQL interdit les noms de rôle commençant par `pg_`.
- **MinIO** : trois comptes aux droits différents.

  | Compte | Droits | Usage |
  |---|---|---|
  | root | tout | administration et init uniquement |
  | `spark_rw` | lecture et écriture sur tous les buckets | seul accès à `bronze`, qui contient des données personnelles en clair |
  | `bi_ro` | lecture seule sur `gold` | Superset et BI |

  Test automatique (`make check`) : `bi_ro` est bien refusé sur `bronze`.
- **Secrets** :
  - ils sont uniquement dans `.env`, qui n'est pas versionné ;
  - `make env` génère des mots de passe aléatoires (`openssl rand`) ;
  - Spark lit les identifiants MinIO dans des variables d'environnement (`EnvironmentVariableCredentialsProvider`), jamais dans un fichier de configuration.
- Les ports ne sont exposés que sur `127.0.0.1` : rien n'est accessible depuis le réseau local.

### 8. Ressources Spark (point à expliquer à l'oral)
- **Cœurs** : le worker a 4 cœurs. Le streaming est plafonné à `spark.cores.max=2` et chaque batch à 2 cœurs, donc un batch n'attend jamais.
- **Mémoire** : `SPARK_WORKER_MEMORY=2g` ne compte que le **heap** des executors (2 × 1g). Le conteneur doit en plus contenir :
  - la mémoire **hors heap** de chaque executor (métaspace, buffers réseau Netty, processus Python de PySpark), environ 300 Mo chacun ;
  - la **JVM du worker** lui-même (`SPARK_DAEMON_MEMORY=256m`, environ 200 Mo réels).

  Calcul :

  | Poste | Mémoire |
  |---|---|
  | Heap des 2 executors | 2 × 1 Go |
  | Hors heap des 2 executors | 2 × 0,3 Go |
  | JVM du worker | 0,2 Go |
  | **Total** | **≈ 2,8 Go**, d'où `mem_limit=3g` |

  Avec 2,5 Go, Docker tuerait le conteneur (OOM-kill) sous charge.
- Pour rester sous 11 Go au total, les 0,5 Go supplémentaires ont été repris sur les services légers : spark-master 0,35 Go,
  Kafka Connect 0,6 Go et MLflow 0,3 Go. Airflow garde 1,8 Go, car il porte le driver des jobs batch.

### 9. Lancement de Spark depuis Airflow : option A
- `spark-submit` est lancé depuis l'image Airflow, qui embarque Python 3.10, Java 17, `pyspark==3.5.10` et les mêmes jars.
  Les versions sont centralisées dans `docker/versions.env`.
- L'option B (`docker exec` ou DockerOperator) a été **rejetée**, car monter `/var/run/docker.sock` donne un accès root à la machine hôte.
- Version de Python vérifiée : l'image `apache/spark:3.5.10-scala2.12-java17-python3-ubuntu` contient **Python 3.10.12** (Ubuntu 22.04).
  L'image Airflow sera donc `apache/airflow:2.10.5-python3.10`.

### 10. Choix prévus pour les phases suivantes (rappel)
- **Watermark uniquement dans Gold** : Bronze et Silver ne doivent rien perdre. L'historique est rejoué **avant** le flux live ;
  sinon le watermark, poussé en avant par les événements récents, ferait écarter l'historique comme « données en retard ».
- **Une seule application streaming** (un driver de 1 Go) avec plusieurs requêtes (Bronze, Silver, Gold), plutôt que trois applications
  de 1 Go chacune.
- **Great Expectations dans `foreachBatch`** : on valide chaque micro-batch, puis on aiguille les lignes valides vers Silver et les invalides
  vers la quarantaine.
- **OpenMetadata** dans un profil séparé, avec le connecteur Delta Lake natif testé en priorité. Plan B : Unity Catalog OSS.

### Problèmes rencontrés en Phase 0
| Problème | Cause | Solution |
|---|---|---|
| `minio/minio` introuvable | MinIO ne publie plus d'images | Fork `pgsty/minio` |
| `initdb: superuser name "pg_admin" is disallowed` | Préfixe `pg_` réservé par PostgreSQL | Renommé en `postgres_admin` |
| `spark-submit: command not found` | Pas dans le PATH de l'image officielle | Chemin complet `/opt/spark/bin/spark-submit` |
| `make.exe` bloqué sur le poste de développement | Politique de contrôle des applications Windows | Commandes équivalentes lancées directement ; `scripts/compose.sh` en secours |
| Chemins `/opt/...` déformés sous Git Bash | Conversion automatique des chemins par MSYS | `MSYS_NO_PATHCONV=1` dans le Makefile et les scripts |

---

## Phase 1 : générateurs de données (tâche de Haitam, relue par Rim)

### 1. Pourquoi des données synthétiques ?
- Il n'existe pas de jeu public qui réunisse à la fois des capteurs haute fréquence, une GMAO (interventions, pièces, techniciens)
  et des pannes datées sur les mêmes machines.
- Un générateur **paramétrable et déterministe** (seed fixe) permet à chaque membre de reproduire exactement les mêmes données
  (vérifié par md5), de monter en volume (`--nb-machines`, `--jours`) et de connaître la vérité terrain.
- **Limite à assumer à l'oral** : le modèle ML apprendra les signatures que nous avons nous-mêmes programmées. Ses performances
  mesurent donc la qualité du pipeline, pas une capacité à prédire de vraies pannes.

### 2. Volume et réalisme
| Élément | Valeur |
|---|---|
| Parc | 100 machines, 4 types, 3 sites, 9 lignes |
| Fréquence | un relevé toutes les 10 min, avec ±30 s de gigue |
| Profondeur | 450 jours |
| Volume | **6 457 773 relevés**, 140 Mo de Parquet, 323 Mo dans Kafka (lz4) |
| Pannes | **1 370** (Weibull de forme 1,5) |

- Le **MTBF** dépend du type de machine et de son âge : `MTBF_type / (1 + 0,04 × âge)`.
- La réparation suit une loi log-normale. La machine n'émet aucun relevé pendant l'arrêt, ce qui est cohérent avec le MTTR.
- **Signatures de dégradation** : une dérive quadratique (lente puis rapide) sur 24 à 72 h. Un capteur principal est touché selon le
  type de panne, et des capteurs secondaires plus légèrement, pour que le modèle ne soit pas trivial. 15 % des pannes sont « soudaines »
  (1 à 6 h de signes seulement) : ce sont des faux négatifs attendus.
- **Classes déséquilibrées** : 3,05 % de positifs (relevés situés dans les 24 h avant une panne). Il faudra en tenir compte en Phase 4
  (pondération des classes, AUC-PR, F1 plutôt que l'exactitude).
- **Anomalies volontaires** (0,2 %) : valeurs manquantes, hors plage, doublons, machine inconnue. Elles alimentent la démonstration
  de Great Expectations et de la quarantaine en Phase 2.

### 3. L'historique passe par Kafka (Kappa)
- Le Parquet n'est **pas** lu directement par Bronze. Un job Spark batch (`spark_jobs/ingestion/history_to_kafka.py`) le rejoue dans
  `iot.sensors.history`. Bronze n'a donc qu'une source, Kafka, et le rejeu traite l'historique comme n'importe quel flux.
- **Ordre garanti par machine** : la clé Kafka est `machine_id` (une machine = une partition), et le job utilise
  `repartition(machine_id)` puis `sortWithinPartitions(event_ts)`.
- **Performance** : 6,46 M messages en **12 s** (environ 540 000 msg/s), avec lz4, `linger.ms=50` et des lots de 256 Ko.
- **Garde-fou** : le job refuse d'écrire si le topic n'est pas vide, car le recharger dupliquerait tout l'historique.
  `--force` est réservé aux tests.
- Les champs `null` sont conservés dans le JSON (`ignoreNullFields=false`), comme dans le simulateur : **un seul format** pour les
  deux topics.

### 4. Simulateur temps réel
- Il utilise le **même module `modele.py`** que l'historique : mêmes profils, mêmes signatures. Un modèle entraîné sur l'historique
  reste donc valable sur le live.
- Il envoie un relevé par machine toutes les 5 s (100 machines, soit 20 msg/s) et provoque environ 6 pannes par heure, avec des
  dégradations de 5 min et des arrêts de 2 min. Ces durées sont raccourcies pour être visibles pendant la démo.
- Producteur Kafka **idempotent** (`enable.idempotence`) avec compression lz4. Il consomme 20 Mo de RAM pour une limite de 200 Mo.
- Healthcheck : un fichier « battement de cœur » est mis à jour à chaque tick.

### Problèmes rencontrés (Phase 1, générateurs)
| Problème | Solution |
|---|---|
| `depends_on` de `spark-client` (profil `tools`) vers `spark-master` (profil `processing`) : projet invalide avec `--profile tools` seul | `required: false` |
| Taux de positifs affiché à 0 % | Erreur d'unité (pandas en nanosecondes, pas en millisecondes) : calcul via `total_seconds()` |
| JSON du simulateur avec espaces, différent de celui de Spark | `json.dumps(separators=(",", ":"))` |

---

## Phase 1 (suite) : base maintenance, CDC Debezium, Bronze

> Fait par Haitam avec un assistant de code. Tâches prévues pour Chouaib (schéma Postgres et Debezium) et Rim (Bronze).

### 1. Base métier `maintenance` (GMAO simplifiée)
- **4 tables** : `machines`, `techniciens` (données personnelles), `pieces`, `interventions`.
- **Volume** : 1 370 interventions correctives (une par panne de `pannes.parquet`) et 1 511 préventives (environ tous les 30 jours
  par machine).
- **Coûts** :
  - main d'œuvre : 250 MAD par heure ;
  - pièces : selon un catalogue de 10 références liées au type de panne.
- `code_intervention UNIQUE` (`P-…`, `PL-…`, `PV-…`), avec `INSERT … ON CONFLICT DO NOTHING` : le chargement et le service live
  sont **idempotents**.
- `technicien_id … ON DELETE SET NULL` prépare le droit à l'oubli : effacer un technicien ne supprime pas l'historique des interventions.
- La publication `dbz_publication` est créée par le propriétaire des tables. Le compte `debezium` n'a donc besoin que de
  `REPLICATION` et `SELECT` (moindre privilège, `publication.autocreate.mode=disabled`).

### 2. CDC Debezium
- Kafka Connect 3.7 (image Debezium 2.7.4) avec le plugin `pgoutput` natif de Postgres. Aucune extension n'est à installer.
- **Slot nommé** `predimaint_slot`.
- **Snapshot initial** (`op = r`), puis flux continu des modifications (`op = c`, `u`, `d`).
- **Mot de passe hors configuration** : la configuration versionnée contient `${env:DEBEZIUM_DB_PASSWORD}`, résolu par
  l'`EnvVarConfigProvider` de Kafka (KIP-887).
- Format JSON **sans schéma** (`schemas.enable=false`) : l'enveloppe Debezium (`before`, `after`, `source`, `op`, `ts_ms`) est
  conservée telle quelle en Bronze. `decimal.handling.mode=double`.
- **`make cdc-reset`** suit 4 étapes :
  1. `PUT /stop` ;
  2. `DELETE /offsets` (KIP-875) ;
  3. `DELETE` du connecteur ;
  4. `pg_drop_replication_slot`.

  Sans la suppression des offsets, un connecteur ré-enregistré reprendrait à l'ancienne position et ne refaisait pas de snapshot.
  Sans la suppression du slot, Postgres garde le WAL indéfiniment et le disque se remplit.
- Vérifié : après le reset et le ré-enregistrement, un nouveau snapshot est produit et le slot est recréé.
  **Conséquence** : Bronze CDC contient alors le snapshot en double (événements `r`). Silver ne garde que le dernier état par clé.

### 3. Pannes live → interventions (décision du trinôme)
- Le service `intervention-writer` lit `pannes_live.jsonl` (à la manière de `tail -f`) et fait :
  - un `INSERT` en statut `en_cours` ;
  - un `UPDATE` en statut `terminee` à la fin de la réparation.
- On voit donc en direct dans Kafka un événement `c` puis un événement `u`. Le simulateur reste découplé de Postgres et ne connaît
  aucun identifiant.

### 4. Bronze : une application streaming, une table par source
- **Une seule application** Spark (`spark_jobs/streaming_app.py`, conteneur `spark-streaming`) avec deux requêtes :

  | Requête | Topics lus | Taille maximale d'un micro-batch |
  |---|---|---|
  | `bronze_capteurs` | 2 topics capteurs | 300 000 messages |
  | `bronze_cdc` | 4 topics CDC | 50 000 messages |

  Chaque requête répartit ses lignes par topic avec `foreachBatch`, ce qui donne 6 tables Delta.
- **Exactly-once** : le checkpoint (`s3a://checkpoints/bronze_*/v1`) et l'écriture Delta avec `txnAppId` / `txnVersion = batchId`
  rendent un micro-batch rejoué idempotent.
- `failOnDataLoss` vaut `true` pour les capteurs (un trou serait une vraie perte) et `false` pour le CDC (la compaction supprime
  normalement d'anciens offsets).
- **Bronze n'est jamais rejoué** (version fixe 1). Le rejeu Kappa (Phase 3) concerne Silver et Gold, qui **relisent Kafka directement**
  depuis l'offset 0. Bronze reste l'archive brute et permet aussi l'audit.
- **Test** (`make verif-bronze`), qui compare les couples (partition, offset) entre Kafka et Bronze :

  | Topic | Kafka | Bronze | Résultat |
  |---|---|---|---|
  | `iot.sensors.history` | 6 457 773 | 6 457 773 | 0 doublon, 0 manquant |
  | Topics CDC | identique | identique | 0 doublon, 0 manquant |
  | `iot.sensors.raw` | — | — | seulement le retard du micro-batch en cours |
- Rattrapage complet de l'historique en moins de 5 minutes, avec 2 cœurs et 1 Go par executor.

### 5. RAM mesurée (ingestion et streaming en marche)
| Service | Consommé | Limite |
|---|---|---|
| spark-worker | 1,6 Go | 3 Go |
| spark-streaming | 815 Mo | 1 Go (heap driver ramené de 640 à 512 Mo) |
| kafka | 512 Mo | 1 Go |
| kafka-connect | 445 Mo | 600 Mo |
| minio | 323 Mo | 512 Mo |
| intervention-writer | 28 Mo | 96 Mo |
| simulateur | 22 Mo | 128 Mo |

### Problèmes rencontrés
| Problème | Solution |
|---|---|
| `enregistrer_connecteur.py` : HTTP 404 sur `/status` juste après la création | Nouvelle tentative tolérée |
| Driver streaming à 880 Mo sur 1 Go | `spark.driver.memory` ramené de 640 à 512 Mo |
| Commande de modification du Makefile bloquée par un contrôle de sécurité (`--rm` dans le texte) | Modification faite avec l'éditeur |

## Phase 2 : Silver, Great Expectations, quarantaine, pseudonymisation

### 1. Silver lit Kafka, dans la même application streaming
- Deux requêtes s'ajoutent aux deux requêtes Bronze dans `streaming_app.py` :

  | Requête | Topics lus | Tables produites | Taille maximale d'un micro-batch |
  |---|---|---|---|
  | `silver_capteurs` | 2 topics capteurs | `silver/capteurs` | 300 000 messages |
  | `silver_cdc` | 4 topics CDC | 4 tables de dimensions | 50 000 messages |
- Checkpoints `s3a://checkpoints/silver_*/v<LOGIC_VERSION>` : changer la version fait repartir de l'offset 0 (rejeu, Phase 3).
- **Pas de watermark** en Silver : aucune ligne n'est écartée pour retard. Chaque ligne porte `logic_version`.

### 2. Great Expectations dans `foreachBatch`
- Les règles sont dans `quality/suites.py`. Le moteur `spark_jobs/silver/validation.py` les exécute :
  - contexte GE **éphémère** (rien sur disque) ;
  - source **Spark** (les métriques sont calculées par le cluster) ;
  - `result_format=COMPLETE` avec `unexpected_index_column_names=[event_id]`.

  GE renvoie les clés des lignes fautives règle par règle. On les regroupe en `raison_rejet` (plusieurs raisons séparées par `;`),
  puis on fait une jointure pour séparer les lignes valides des lignes rejetées.
- Règles des capteurs :
  - `event_ts` non nul ;
  - chaque capteur non nul ;
  - chaque capteur dans sa plage physique (température 0–200 °C, vibration 0–50 mm/s, pression 0–300 bar, vitesse 0–5000 tr/min) ;
  - `machine_id` présent dans le référentiel.

  Le **référentiel** est relu à chaque lot dans le topic CDC compacté `maintenance.public.machines` (une centaine de messages). Il
  vient donc lui aussi du journal.
- Règles des interventions :
  - `machine_id` et `date_debut` non nuls ;
  - statut et type dans leur liste de valeurs ;
  - coût total ≥ 0 ;
  - durée ≥ 0.
- Choix de version : `great_expectations==1.25.0`, avec numpy 1.26.4 et pandas 2.2.3 (les mêmes que le générateur), figés dans
  `docker/spark/requirements.txt`. Ce fichier sera réutilisé par l'image Airflow, qui lance les mêmes jobs (option A).
  La télémétrie GE est coupée (`GX_ANALYTICS_ENABLED=false`).
- **Limite** : GE ajoute environ 10 à 15 s par lot de 300 000 lignes (≈ 70 métriques calculées). Le rattrapage de l'historique
  passe d'environ 5 à environ 12 minutes ; c'est acceptable, car il n'est fait qu'une fois par version de logique.

### 3. Déduplication sans état
- Si le même message Kafka est relu (même `topic`/`partition`/`offset`), il est supprimé : c'est un rejeu technique.
- Clé métier `event_id` :
  - dans le lot, on garde le premier message (ordre Kafka) ; les suivants partent en quarantaine (`doublon`) ;
  - entre lots, on cherche l'`event_id` dans Silver, en ne lisant que les **partitions des mois présents dans le lot** et la même
    `logic_version`. On exclut les lignes de mêmes coordonnées Kafka, pour qu'un lot rejoué après un crash ne se prenne pas pour
    un doublon.
- Nous n'utilisons pas `dropDuplicates` en streaming : sans watermark, son état garderait les 6,5 millions de clés en mémoire, et
  avec un watermark il écarterait les données en retard. Or la décision du projet est de ne poser de watermark qu'en Gold.

### 4. CDC → dimensions Silver
- Pour chaque table : dernier changement par clé dans le lot (ordre des offsets), puis **MERGE Delta**.
  - Si l'opération est `d` ou un tombstone, la ligne est supprimée.
  - Sinon, elle est mise à jour ou insérée.
- Le MERGE est idempotent (rejouer un lot donne le même état). Silver contient le **dernier état**, comme le topic compacté.
  Le tombstone servira au droit à l'oubli (Phase 7).
- Typage Debezium :
  - un `DATE` arrive en nombre de jours depuis 1970 ;
  - un `TIMESTAMPTZ` arrive en texte ISO ;
  - un `NUMERIC` arrive en double (`decimal.handling.mode=double`).

### 5. Pseudonymisation (RGPD)
- `matricule` devient `matricule_hash = HMAC-SHA256(PII_SALT, matricule)`. `email`, `nom` et `prenom` sont supprimés dès Silver.
- **Pourquoi un HMAC** : il n'y a que 90 000 matricules possibles (`TEC-10000` à `TEC-99999`), donc un SHA-256 sans secret se casserait
  par force brute en une seconde.
- Le sel est lu depuis l'environnement et **le démarrage échoue** s'il est absent ou s'il vaut la valeur d'exemple.
- Le hash est calculé dans une UDF Python. Avec `F.lit(sel)` en SQL, le sel apparaîtrait en clair dans le plan, visible dans
  l'interface Spark.
- **Limite** : c'est une pseudonymisation, pas une anonymisation. Avec le sel et Bronze, la ré-identification est possible. C'est
  pourquoi Bronze est réservé à `spark_rw` et le sel reste dans `.env`.

### 6. Mémoire du driver streaming : 1 Go → 1,5 Go
- Avec 4 requêtes et GE, le conteneur a atteint sa limite de 1 Go (504 événements `memory.max` dans le cgroup) :

  | Poste | Mémoire |
  |---|---|
  | JVM (dont heap 512 Mo) | 970 Mo |
  | Python | 100 Mo |
- Mesures prises :
  - plafonds hors heap (`MaxMetaspaceSize=192m`, `ReservedCodeCacheSize=64m`, `MaxDirectMemorySize=128m`, `-Xss512k`) ;
  - `MALLOC_ARENA_MAX=2` ;
  - `mem_limit` à **1,5 Go**.
- Pour rester à 11 Go en `full`, les marges mesurées sont reprises sur d'autres services :

  | Service | Avant | Après | Mesuré |
  |---|---|---|---|
  | kafka | 1 Go | 0,8 Go | 550 Mo |
  | iot-simulator | 128 Mo | 64 Mo | — |
  | intervention-writer | 96 Mo | 64 Mo | — |
  | prometheus (prévu) | 0,3 Go | 0,25 Go | — |
  | airflow (prévu) | 1,8 Go | 1,6 Go | — |

  Nouveau total : ≈ 10,98 Go (`docs/architecture.md`).

### Problèmes rencontrés
| Problème | Solution |
|---|---|
| GE 1.x : `DataContextRequiredError` en créant la suite avant le contexte | Contexte créé d'abord ; suite construite avec `expectations=[...]` |
| Kafka redémarré : connecteur Debezium `UNASSIGNED` pendant 5 minutes (rééquilibrage coopératif, délai par défaut de 300 s) | `CONNECT_SCHEDULED_REBALANCE_MAX_DELAY_MS=10000` (un seul worker) |
| Très peu de rejets `machine_inconnue` dans les premiers lots | Ce n'était pas un bug : les 3 223 lignes M-999 ont la même clé Kafka, donc elles sont toutes dans la partition 2 (offsets 1 290 640 à 1 293 862), traitées dans un seul lot |

## Phase 3 : Gold (cube, KPI) et rejeu Kappa

### 1. Modèle en étoile et KPI (Spark SQL)
- `gold/cube.py` contient une requête SQL par table :

  | Rôle | Tables |
  |---|---|
  | Dimensions | `dim_machine` (avec l'âge), `dim_technicien` (`technicien_id`, `matricule_hash`, site : aucune donnée personnelle), `dim_piece`, `dim_temps` |
  | Faits | `fait_interventions` (durée, coûts, `est_panne`) |
  | KPI | `kpi_machine`, `kpi_rollup` |
  | Cube | `cube_pannes` |
- **Définitions** :
  - une panne = une intervention **corrective** ;
  - période observée = de la première intervention jusqu'à maintenant ;
  - MTTR = arrêt / pannes ;
  - MTBF = (observé − arrêt) / pannes ;
  - disponibilité = (observé − arrêt) / observé ;
  - taux = pannes par mois de 30 jours.

  Une intervention en cours est comptée jusqu'à maintenant.
- **`ROLLUP(site, ligne, machine_id)`** : les KPI agrégés sont recalculés à partir des sommes (arrêt et pannes), jamais en moyennant
  des moyennes. Le niveau est donné par `grouping_id()`.
- **`CUBE(site, type_machine, type_panne, mois)`** : 16 regroupements, avec le nombre de pannes, le MTTR, les heures d'arrêt et les
  coûts.
- **Déclenchement** : ces tables sont petites (≈ 2 900 interventions), donc elles sont **recalculées entièrement** à la fin de chaque
  micro-batch `silver_cdc` qui contient un changement, en quelques secondes. Le job batch `gold/cube_job.py` (Airflow, Phase 5)
  appelle la **même fonction**. C'est une seule logique avec deux déclencheurs, ce qui reste conforme à Kappa.
- **Limite** : la réécriture complète (`overwrite`) ne passerait pas à l'échelle avec des millions d'interventions. Il faudrait
  alors un MERGE incrémental par partition de mois.

### 2. Agrégats horaires des capteurs et watermark
- `gold/mesures.py` calcule, par machine et par heure, le nombre de relevés, puis pour chaque capteur le nombre de valeurs, la somme,
  la somme des carrés, le min et le max. La moyenne et l'écart-type (échantillon) en sont dérivés.
- Deux requêtes partagent la même fonction `agreger()` :

  | Requête | Watermark | Mode d'écriture | Raison |
  |---|---|---|---|
  | `gold_mesures_live` | 10 min sur `event_ts`, fenêtre d'1 h | append | une heure n'est écrite qu'une fois close ; c'est le **seul watermark du pipeline** |
  | `gold_mesures_historique` | aucun | MERGE des sommes partielles | voir ci-dessous |

  L'historique arrive machine par machine, donc hors d'ordre à l'échelle du parc. Le premier lot contient déjà fin novembre 2026
  pour certaines machines. Un watermark ferait tomber tout le reste « en retard ». Avec les sommes additives, le résultat est
  exact quel que soit l'ordre d'arrivée (vérifié par `make verif-gold` : relevés Gold = Silver, moyenne et écart-type égaux au
  recalcul).

  C'est l'option « requête séparée pour l'historique » prévue en Phase 0.
- **Écritures concurrentes** sur la même table Delta, partitionnée par `source` : le MERGE ne lit que la partition de l'historique,
  et le sink live ne fait que des ajouts aveugles. Avec l'isolation `WriteSerializable` de Delta, ils ne sont pas en conflit.
- **Limite** : un relevé live qui arrive plus de 10 minutes après la fin de son heure est perdu pour Gold (il reste en Silver).
  Pour le recompter, il faut rejouer.

### 3. Rejeu Kappa (`make replay`)
- `scripts/replay.sh` :
  1. écrit `LOGIC_VERSION + 1` (ou `V=n`) dans `spark_jobs/LOGIC_VERSION` ;
  2. redémarre `spark-streaming`.

  Les checkpoints `checkpoints/<requête>/v<N>` étant vides pour une nouvelle version, Silver et Gold relisent Kafka depuis
  l'offset 0. Bronze n'est pas concerné.
- **Règle changée pour la démonstration** (`quality/suites.py`) :
  - v1 : un relevé avec un capteur `null` part en quarantaine ;
  - v2 : il est conservé s'il n'a qu'**un** capteur muet (colonne `nb_capteurs_manquants`).

  C'est un vrai choix métier : ne pas perdre trois mesures valides pour un capteur en panne. Effet attendu : + 3 230 relevés en
  Silver et en Gold, et plus aucun rejet `valeur_manquante`.
- **Stockage des versions** : les tables gardent les lignes de chaque version (colonne `logic_version`). Les lecteurs filtrent sur la
  version courante. `make replay-rapport` compare les versions, et `make replay V=1` revient en arrière (le checkpoint v1 reprend
  là où il s'était arrêté).
- La nouvelle colonne `nb_capteurs_manquants` a été ajoutée avec `mergeSchema` : c'est l'évolution de schéma Delta, sans réécrire
  la table.
- **Limites** :
  - pendant le rejeu (≈ 15 min), les tables de la nouvelle version sont partielles ;
  - garder toutes les versions coûte du disque. En production, on supprimerait les anciennes versions après validation
    (`DELETE` + `VACUUM`).

### 4. Robustesse de l'application streaming (6 requêtes dans un driver)
- **Incident** : `OutOfMemoryError: Metaspace` dans le driver. Le plafond `MaxMetaspaceSize=192m` posé en Phase 2 était trop bas pour
  6 requêtes, qui génèrent beaucoup de classes à la volée (codegen). Le planificateur s'est arrêté et les executors ont été perdus,
  mais l'interface sur le port 4040 répondait encore. Le healthcheck était donc vert, alors que rien n'était traité.
- **Corrections** :
  - métaspace plafonnée à 384 Mo ;
  - healthcheck `common/sante_streaming.py` : l'interface répond **et** au moins un executor est actif ;
  - **chien de garde** dans `streaming_app.py` : si aucun executor n'est attaché pendant 3 minutes, le driver quitte, Docker le
    relance (`restart: unless-stopped`) et les requêtes reprennent depuis leurs checkpoints.
- **Idempotence du MERGE additif** (historique horaire) : additionner des sommes n'est pas idempotent. Un lot rejoué après un crash
  (MERGE validé, checkpoint pas encore écrit) compterait deux fois.
  - Correction : options de session Delta `spark.databricks.delta.write.txnAppId` / `txnVersion = batchId`. Delta ignore alors une
    écriture déjà enregistrée.
  - Vérifié par un test : deux MERGE identiques donnent la somme 6 et non 9.
  - Chaque requête streaming a sa propre session clonée, donc le réglage ne touche pas les autres requêtes.
- **Mesure** : driver ≈ 1,17 Go sur 1,5 Go avec 6 requêtes, pendant le rattrapage.

### Problèmes rencontrés (Phase 3)
| Problème | Solution |
|---|---|
| Driver bloqué après un `OutOfMemoryError: Metaspace`, healthcheck toujours vert | Métaspace à 384 Mo, healthcheck sur les executors, chien de garde dans l'application |
| **Premier rejeu v2 : aucune ligne écrite en Silver**, sans erreur. `txnAppId` valait `silver_capteurs:<chemin>`, sans la version. En v2, les `batchId` repartent de 0, et Delta, qui avait déjà enregistré ce `txnAppId` jusqu'à la version ≈ 60, a ignoré toutes les écritures comme des « doublons » | `txnAppId` inclut maintenant `v<LOGIC_VERSION>`. Les checkpoints v2 de ce rejeu raté ont été supprimés, puis le rejeu a été relancé. Leçon : une clé d'idempotence doit être unique par (requête, version de logique), car un nouveau checkpoint fait repartir les `batchId` de 0. `make verif-silver` (version courante) aurait détecté le problème |
| Même piège côté Gold : après la suppression manuelle du checkpoint `gold_mesures_historique/v2`, les premiers MERGE (lots 0 à N, déjà « vus » lors du rejeu raté) ont été ignorés. Il manquait ≈ 330 000 relevés, détectés par `make verif-gold` | **Correction définitive** : `config.id_idempotence()` crée un identifiant aléatoire stocké **dans le dossier du checkpoint** (`_txn_app_id`). Nouveau checkpoint = nouvel identifiant ; redémarrage = même identifiant. Utilisé par Silver capteurs, la quarantaine CDC et le MERGE Gold. Les lignes Gold v2 incomplètes ont été supprimées et recalculées |
| Driver streaming sans réponse (l'executor signale « Issue communicating with driver in heartbeater », puis `RpcTimeoutException` et un broadcast expiré après 300 s) : le tas de 512 Mo est saturé par l'historique de milliers de jobs gardé pour l'interface | `spark.ui.retainedJobs/Stages=200`, `retainedTasks=20000`, `spark.sql.ui.retainedExecutions=100`, rétention des requêtes streaming limitée ; tas du driver à 640 Mo (conteneur ≈ 1,3 Go sur 1,5 Go) |
| Rattrapage de Gold : les 2 cœurs sont pris par le MERGE de l'historique (≈ 17 s par lot), ce qui ralentit les petits lots live | Accepté pendant le rattrapage, qui n'a lieu qu'une fois par version. `maxFilesPerTrigger=200` limite la taille des lots |

## Phase 4 : features, MLlib (2 modèles + baseline), MLflow

### 1. Question et étiquette
- Une ligne = **une machine pendant une heure** (table `gold/features_ml`, calculée depuis `gold/mesures_horaires`).
- Étiquette `label = 1` si une **panne corrective commence dans les 24 h qui suivent la fin de l'heure** (]t0, t0 + 24 h], avec
  t0 = heure + 1 h). Résultat : 1 077 323 lignes, **3,05 % de positifs**.
- Les heures où la machine est **en panne ou en réparation** (`en_arret = 1`, l'heure chevauche une intervention corrective) sont
  exclues de l'entraînement et du scoring : prédire « panne » pendant une panne n'apprend rien (2 490 heures concernées).
- Les 7 premiers jours de chaque machine sont aussi exclus (`nb_heures_passees ≥ 168`), car les fenêtres longues y sont incomplètes.

### 2. Features sans fuite de données
- Toutes les fenêtres sont du type `Window.partitionBy(machine).orderBy(heure).rowsBetween(-(n-1), 0)` : **l'heure courante et
  le passé seulement**. Les lags utilisent `lag()`, jamais `lead()`.
- Par capteur (température, vibration, pression, vitesse) : moyenne et écart-type de l'heure, moyennes mobiles 6 h et 24 h,
  écart-type 24 h, lags 1 h et 3 h, tendance 6 h (heure − moyenne 6 h), **z-score sur 7 jours** (écart à la normale de la machine).
  Plus : âge de la machine, heures depuis la dernière panne (calculées avec la **fin** des pannes passées), type de machine.
- **Test anti-fuite** (`verif_ml.py`) : on recalcule les features en coupant les données au 15/03/2026 12:00 et on compare avec les
  features calculées sur tout l'historique, pour cette heure. 0 différence sur 39 features × 100 machines : aucune feature ne
  « voit » le futur.

### 3. Découpage temporel et déséquilibre
| Période | Dates | Lignes | Positifs |
|---|---|---|---|
| Train | → 31/05/2026 | 200 165 (après sous-échantillonnage) | 19 308 |
| Validation | 02/06 → 31/08/2026 | 217 340 | 6 501 |
| Test | 02/09 → 30/11/2026 | 214 803 | 6 769 |

- **Pas de découpage aléatoire** : deux heures voisines d'une même machine se ressemblent beaucoup ; un tirage aléatoire mettrait
  l'une en train et l'autre en test, et le score serait trop optimiste. On entraîne sur le passé et on évalue sur le futur, comme en
  production.
- Un jour d'**embargo** entre les périodes : l'étiquette regarde 24 h en avant, donc la dernière heure du train « connaît » le
  premier jour de la validation.
- Déséquilibre (3 % de positifs) : sous-échantillonnage des négatifs du train (30 %) **et** poids de classe (`weightCol`).
  La validation et le test gardent la vraie proportion.
- Le **seuil de décision** est celui qui maximise le F1 sur la validation. Le test ne sert qu'une fois, à la fin.

### 4. Résultats (période de test)
| Modèle | Seuil | AUC ROC | AUC PR | F1 | Précision | Rappel |
|---|---|---|---|---|---|---|
| Baseline : `vibration_mm_s_z_168h ≥ 2,71` | 2,71 | 0,838 | 0,473 | 0,607 | 0,660 | 0,562 |
| Régression logistique | 0,844 | 0,926 | 0,785 | 0,764 | 0,817 | 0,717 |
| **GBT (champion)** | 0,958 | 0,929 | 0,778 | **0,777** | 0,807 | 0,748 |

- La baseline est choisie automatiquement : meilleure AUC de validation parmi « z-score 7 j de chaque capteur, dans un sens ou dans
  l'autre ». Les deux modèles MLlib la battent nettement (F1 + 0,16 / + 0,17).
- LR et GBT sont proches. Le GBT est choisi parce qu'il a le meilleur F1 **en validation** (0,772), pas en test.
- Variables les plus utiles au GBT : z-score vibration (0,25), z-score pression (0,13), heures depuis la dernière panne (0,12),
  z-score température (0,09). C'est cohérent avec le générateur, où une panne est précédée d'une dérive des capteurs.
- Le seuil élevé du GBT (0,958) vient des poids de classe : les probabilités sont gonflées vers 1 ; seul le classement compte.
- **Accuracy** (journalisée seulement pour comparaison) : un modèle qui répond toujours « pas de panne » obtient ≈ 97 %. C'est pour
  ça qu'on juge sur l'AUC, le F1, le rappel et la précision.

### 5. Données synthétiques : effet sur les scores
- Les données viennent de notre générateur (`data_generator/modele.py`, seed 42) : les pannes y sont précédées d'une dégradation
  progressive des capteurs, ou, pour 15 % d'entre elles (`PROBA_PANNE_SOUDAINE`), d'une dégradation de 1 à 6 h seulement, presque
  invisible. Le bruit des capteurs suit des lois simples (gaussiennes) avec un cycle jour/nuit.
- Conséquence : les scores sont **plus élevés que sur de vraies machines**. Les dégradations réelles sont plus variées, les capteurs
  dérivent, les pannes ont des causes non mesurées, l'étiquetage des pannes par les techniciens est imparfait.
- Le cahier de route prévoyait d'ajouter des cas difficiles si l'AUC dépassait 0,97. Elle est de **0,93** : les 15 % de pannes
  quasi soudaines (difficiles à prévoir 24 h à l'avance), le bruit de mesure et le cycle jour/nuit suffisent à garder un problème
  non trivial. Le générateur n'a
  donc pas été modifié (et les données déjà rejouées dans Kafka restent valables).
- À dire au jury : « 0,93 d'AUC sur des données synthétiques ne prouve pas qu'on ferait aussi bien en usine ; ça prouve que la chaîne
  complète (features sans fuite, découpage temporel, choix du seuil, registre, scoring) fonctionne. »

### 6. MLflow et Model Registry
- Serveur `mlflow` (image `python:3.10.20-slim-bookworm` + mlflow 2.22.5, profils `orchestration` et `full`, 300 Mo) :
  métadonnées dans **notre Postgres** (base `mlflow`), artefacts dans **MinIO** (`s3://mlflow/artifacts`).
- Le serveur fait **proxy des artefacts** (`--serve-artifacts`) : les clients (Spark, Airflow) parlent seulement HTTP au serveur.
  Seul le serveur a des identifiants MinIO, avec un compte dédié `mlflow_rw` limité au bucket `mlflow` (moindre privilège).
- Chaque run journalise : paramètres, `seuil`, métriques `validation_*` et `test_*` (AUC, AUC PR, F1, précision, rappel, accuracy),
  `matrice_confusion.json`, et pour le GBT `importance_variables.json/.csv`. Le modèle Spark est enregistré sous
  `predimaint_panne_24h` ; le meilleur porte l'alias **`champion`** et les tags `seuil`, `algorithme`, `logic_version`.
- Le scoring (`ml/scoring.py`) charge `models:/predimaint_panne_24h@champion` : changer de champion ne demande aucun changement de
  code. Il écrit `gold/predictions` (machine, heure, site, probabilité, alerte oui/non, seuil, version du modèle) par MERGE sur
  (machine, heure, version du modèle), donc relançable sans doublon.

### Problèmes rencontrés (Phase 4)
| Problème | Solution |
|---|---|
| `mlflow.spark.log_model` : « Wrong FS: s3a://… expected file:/// » | `fs.defaultFS = s3a://mlflow` dans la configuration Hadoop du job d'entraînement (`preparer_mlflow_spark`) |
| `mlflow.spark.load_model` : « Cannot get relative path for URI file:///tmp/… » (copie d'un dossier local vers S3A par Hadoop 3.3.4) | Chargement en 3 étapes dans `scoring.py` : téléchargement de l'artefact du registre, copie fichier par fichier vers `s3a://mlflow/tmp/`, `PipelineModel.load()` |
| **OOM-kill** : l'executor du **streaming** tué (code 137) quand le job d'entraînement tournait ; le worker montait à 2,97 / 3 Go. Un executor avec 1 Go de tas occupait en réalité ≈ 1,5 Go (métaspace, buffers directs Netty, arènes malloc) | Plafonds hors tas dans `spark-defaults.conf` (métaspace 320 Mo, code cache 96 Mo, mémoire directe 192 Mo, `preferDirectBufs=false`), `MALLOC_ARENA_MAX=2`, executors **batch à 768 Mo** (le streaming garde 1 Go). Pic du worker après correction : 2,86 / 3 Go, sans OOM |
| Le driver batch de l'entraînement a atteint 1,48 Go (spark-client limité à 1 Go, tué) | spark-client à 1,5 Go (profil `tools`, hors budget `full`). **À surveiller en Phase 5** : ce driver tournera dans le conteneur Airflow (1,6 Go) |
| GitPython affiche une erreur au démarrage de MLflow (pas de git dans l'image) | `GIT_PYTHON_REFRESH=quiet` |

## Phase 5 : orchestration Airflow

### 1. Option A : spark-submit depuis l'image Airflow
- Image `maintenance/airflow:2.10.5-spark3.5.10` (base `apache/airflow:2.10.5-python3.10`, construite depuis `docker/airflow/`) :
  - Java 17 (`openjdk-17-jre-headless`, la même version que l'image Spark) ;
  - pyspark 3.5.10 et les **mêmes jars** (Delta 3.3.3, hadoop-aws 3.3.4, SDK AWS, Kafka) ;
  - le même `spark-defaults.conf` ;
  - toutes les versions viennent de `docker/versions.env`.
- Les dépendances des jobs (pyspark, Great Expectations, MLflow, numpy, pandas) sont installées dans un **venv séparé**
  (`/opt/venv-spark`), à partir du même `docker/spark/requirements.txt` que l'image Spark :
  - pas de conflit possible avec les dépendances d'Airflow, qui a ses propres contraintes de versions ;
  - le driver et les executors ont exactement les mêmes bibliothèques.
- Le driver d'un job batch tourne **dans le conteneur Airflow**. Le mode cluster du gestionnaire standalone ne prend pas en charge les
  applications Python.

### 2. Un seul conteneur Airflow (scheduler + webserver)
- LocalExecutor : le scheduler exécute lui-même les tâches. Pas de Celery ni de Redis.
- `demarrer.sh` :
  - migration de la base ;
  - compte admin, créé une seule fois avec le mot de passe de `.env` ;
  - scheduler et webserver lancés côte à côte ; si l'un s'arrête, le conteneur s'arrête et Docker le relance.
- Clé Fernet **dérivée** d'un secret de `.env` (SHA-256 encodé en base64) : `make env` génère des secrets hexadécimaux, alors
  qu'une clé Fernet doit faire 32 octets encodés en base64.
- Réglages mémoire :
  - `PARALLELISM=1`, donc un seul processus worker ;
  - `--skip-serve-logs`, inutile quand les tâches tournent dans le même conteneur que le webserver ;
  - pas de rotation des workers gunicorn ;
  - 1 worker webserver.

### 3. Le DAG `predimaint_pipeline`
- `controles_qualite → gold_cube → features → entrainement → evaluation → enregistrement → scoring`.
- Exécution tous les jours à 03:00 UTC (`CronTriggerTimetable`), avec `catchup=False`, `max_active_runs=1` et `max_active_tasks=1`.
- Reprises : 2 par tâche, à 3 minutes d'intervalle. Le contrôle qualité n'en a qu'une, car une donnée fausse ne se corrige pas en
  réessayant.
- **Contrôles qualité batch** (Great Expectations, `qualite/controles_lot.py`) :
  - ils valident des **tables**, et non plus des lignes : unicité d'`event_id` sur 7 jours, colonnes obligatoires, moyennes
    horaires dans les plages physiques ;
  - taux de quarantaine ≤ 1 % ;
  - dernière écriture en Silver de moins de 6 h, ce qui prouve que le streaming tourne ;
  - si un contrôle échoue, ni le cube ni le modèle ne sont recalculés.
- **Évaluation et enregistrement séparés** de l'entraînement (`ml/registre.py`) :
  - chaque run MLflow porte le tag `lot = run_id` du DAG ;
  - la tâche `evaluation` choisit le meilleur modèle du lot (F1 de validation) et applique 3 règles :
    1. AUC de test ≥ 0,80 ;
    2. F1 de test supérieur à celui de la baseline ;
    3. F1 de validation au moins égal à celui du champion actuel, à 0,01 près ;
  - la décision passe à `enregistrement` par **XCom** (dernière ligne affichée, en JSON) ;
  - si elle est négative, la version est enregistrée **sans** l'alias `champion`, avec le tag `statut=non_promu` : la production ne
    change pas.
- Le **streaming reste hors d'Airflow** : c'est un service permanent, géré par Docker (healthcheck, chien de garde). Airflow
  orchestre des tâches qui se terminent.

### Problèmes rencontrés (Phase 5)
| Problème | Solution |
|---|---|
| Réactiver le DAG fait créer par le scheduler l'exécution de la dernière échéance (03:00), **en plus** de l'exécution déclenchée à la main : le DAG tournait deux fois | `scripts/airflow_run.sh` (`make airflow-run`) : on réactive, on attend quelques secondes, et on ne déclenche à la main que si aucune exécution n'a démarré |
| `docker compose up --build airflow` a aussi reconstruit l'image Spark et **recréé spark-master** : l'application streaming a perdu son master | Son chien de garde l'a relancée en 3 minutes, sans perte (checkpoints). `make airflow` construit maintenant seulement l'image Airflow, puis lance `up` sans `--build` |
| Driver d'entraînement **OOM-kill** (code -9) dans le conteneur Airflow limité à 1,6 Go | Mesures : Airflow ≈ 650 Mo + driver ≈ 1,2 Go. Limite à 2,1 Go, compensée ailleurs (cf. `docs/architecture.md` §3) ; total `full` inchangé (10,98 Go) |
| `docker compose run spark-client` (tests ponctuels) a **recréé spark-master** alors qu'il tournait : Compose vérifie les dépendances du service lancé et peut décider de les recréer. L'application streaming a perdu ses executors | Le chien de garde l'a relancée 3 min plus tard (vérifié). Correction : `--no-deps` sur tous les `run` de spark-client (Makefile) ; ces jobs supposent que le cluster tourne déjà |
| Docker Desktop arrêté **pendant** l'entraînement (exécution `manual__validation_phase5`) | Au redémarrage, le scheduler a détecté la tâche orpheline et l'a relancée seule (tentative 2) ; l'exécution s'est terminée en succès : c'est la reprise sur incident attendue d'Airflow |
| Mes premières boucles de surveillance appelaient la CLI `airflow` **dans** le conteneur (≈ 150 Mo par appel) : elles ajoutaient elles-mêmes de la pression mémoire | Surveillance par les compteurs du cgroup (`memory.stat`, `memory.peak`, `memory.events`) et par les fichiers de logs |

### Vérifications (Phase 5)
- `.wslconfig` appliqué : Docker voit **11,68 GiB** (avant : 7,57 GiB, le fichier n'existait pas).
- Deux exécutions complètes du DAG en **succès** :
  - `scheduled__2026-12-17T03:00:00+00:00` : entraînement réussi à la 3e tentative (les 2 premières, à 1,6 Go : OOM) ; GBT promu en v2 ;
  - `manual__validation_phase5` : interrompue par l'arrêt de Docker, reprise automatiquement, puis succès ; GBT promu en v3
    (F1 de test 0,779, AUC 0,930), scoring de 574 heures-machine.
- Mémoire du conteneur Airflow : ≈ 570 Mo au repos, pic de mémoire anonyme ≈ 1,76 Go pendant l'entraînement (limite 2,1 Go), 0 OOM.
- `make verif-ml` toujours OK (alias `champion` = v3) ; `verif-bronze`, `verif-silver` et `verif-gold` OK après le redémarrage.
- Limite : `make ml-train` (entraînement puis `registre.py tout`) n'a pas été rejoué en entier ; `registre.py evaluer` a été testé
  depuis l'image Spark.

## Phase 6 : Superset, Prometheus et Grafana

### 1. Superset lit Gold avec DuckDB (et non un serveur Spark)
- Il fallait un moteur SQL capable de lire des **tables Delta sur MinIO**. Trois options :

  | Option | Avantage | Inconvénient |
  |---|---|---|
  | Spark Thrift Server | même moteur que le reste | ≈ 1 Go de plus + 2 cœurs : hors budget |
  | Trino | moteur de requêtes reconnu | ≈ 1 à 2 Go, un service de plus |
  | **DuckDB** (`duckdb-engine` + extension `delta`) | **embarqué dans Superset**, 0 service et ≈ 0 RAM en plus | mono-processus, adapté à des tables Gold de petite taille |

- Choix : **DuckDB 1.1.3**. Les tables Gold sont petites (KPI, cube, prédictions) : quelques milliers de lignes au plus.
- Sécurité :
  - DuckDB se connecte à MinIO avec le compte **`bi_ro`** (lecture seule, bucket `gold` uniquement) ;
  - ses identifiants viennent de `.env` et sont injectés à **chaque connexion** par un écouteur SQLAlchemy (`superset_config.py`) ;
  - ils ne sont jamais stockés dans Superset ni dans l'export versionné (vérifié : aucun secret dans le ZIP).
- Les extensions DuckDB (`httpfs`, `delta`) sont téléchargées **à la construction** de l'image : aucun accès Internet n'est
  nécessaire au démarrage.
- Jeux de données **virtuels** (SQL) filtrés sur la **dernière `logic_version`** : après un rejeu Kappa (v3), le tableau de bord
  affiche la nouvelle version sans aucune modification.
- `predictions_recentes` : la dernière prédiction de chaque machine, pour la version de modèle la plus récente (`QUALIFY`).

### 2. Tableau de bord versionné et importé automatiquement
- `superset/creer_dashboard.py` construit, par l'API REST et de façon idempotente :
  - la connexion à Gold ;
  - 4 jeux de données ;
  - 11 graphiques : KPI globaux, pannes par site, ligne, type et mois, machines à risque, machines les plus en panne ;
  - le tableau de bord.
- `make superset-export` exporte le résultat dans `superset/dashboard_predimaint.zip`, qui est **versionné**. Au démarrage,
  `docker/superset/demarrer.sh` enchaîne : migration, compte admin, `superset init`, puis **import du ZIP**.
- **Testé** : base de métadonnées `superset` vidée puis Superset redémarré. Le tableau de bord, les graphiques et la connexion sont
  réimportés, et les requêtes renvoient les données de Gold.
- Économie de RAM : 2 workers gunicorn ; cache en mémoire (pas de Redis) ; pas de Celery. Mesuré : ≈ 350 Mo au repos.

### 3. Supervision : Prometheus + Grafana
- **Débit Kafka** : `kafka-exporter` publie les offsets de chaque partition. Le débit est
  `rate(kafka_topic_partition_current_offset[2m])` (≈ 18 messages/s en live).
- **Lag des consommateurs** : Spark Structured Streaming ne valide **pas** ses offsets dans un groupe de consommateurs Kafka (ils
  sont dans les checkpoints). `kafka_consumergroup_lag` ne voit donc pas Spark. À la place :
  - un **`StreamingQueryListener`** dans l'application streaming lit, à la fin de chaque micro-batch, le
    `maxOffsetsBehindLatest` mesuré par Spark pour chaque source Kafka ;
  - il publie aussi le débit, la durée des lots, l'heure du dernier lot et le nombre d'executors.
- **Capteurs en temps réel** : le simulateur publie la dernière valeur de chaque capteur (100 machines × 4 capteurs = 400 séries),
  l'état des machines (marche, dégradation, arrêt), les relevés envoyés et les pannes. Les anomalies injectées sont exclues des
  courbes (elles partent en quarantaine).
- Pages `/metrics` servies par un petit module en **bibliothèque standard** (`common/metriques.py`, copié dans `data_generator/`) :
  il évite d'ajouter `prometheus_client` aux images Spark et Airflow, et donc de les reconstruire.
- Grafana **provisionné** :
  - source Prometheus et tableau de bord `monitoring/grafana/dashboards/predimaint.json`, en lecture seule, en 3 lignes : Kafka,
    Spark streaming, capteurs (avec une variable « machine ») ;
  - le JSON est généré par `monitoring/generer_dashboard_grafana.py`, plus facile à relire et à modifier que 1 000 lignes de JSON.
- Prometheus garde 2 jours de données : c'est de la supervision, l'historique est dans le lakehouse.

### 4. Mémoire : profil `full` complet (17/12/2026)
- Au repos : **≈ 5,85 Go** pour 15 conteneurs (limites : 10,98 Go).
- Pendant le DAG : jusqu'à ≈ 1,3 Go de plus (driver d'entraînement dans Airflow) et ≈ 1 Go d'executor batch, soit **≈ 8,2 Go**
  au pire.
- Mesuré : Superset 343 Mo, Grafana 74 Mo, Prometheus 31 Mo, kafka-exporter 9 Mo. Les limites de la Phase 5 (0,9 / 0,2 / 0,25 /
  0,05 Go) suffisent.

### Problèmes rencontrés (Phase 6)
| Problème | Solution |
|---|---|
| Aucun lag visible avec `kafka_consumergroup_lag` : Spark ne valide pas ses offsets dans Kafka | Listener Spark qui publie `maxOffsetsBehindLatest` (décrit plus haut) |
| `docker compose up` sur un sous-ensemble de services peut recréer des conteneurs déjà lancés (postgres, spark-master) | Nouveaux services démarrés avec `up -d --no-deps` ; le streaming est seulement redémarré (`docker restart`) pour charger le listener |
| Git Bash réécrit les chemins `/app/...` passés à `docker exec` | `MSYS_NO_PATHCONV=1` (aussi dans les cibles du Makefile) |

## Phase 7 : gouvernance, RGPD et sécurité

### 1. Droit à l'oubli de bout en bout (`make droit-oubli T=<id>`)

Une architecture Kappa garde tout : le journal Kafka, l'archive Bronze et l'historique des versions Delta (time travel).
Effacer une personne demande donc d'agir à **chaque** endroit où elle a pu être copiée :

| Endroit | Mécanisme | Qui le fait |
|---|---|---|
| Postgres (source) | `DELETE` + registre `droits_oubli` | `scripts/droit_oubli.sh` |
| Kafka (topic CDC compacté) | événement `d` + **tombstone** de Debezium, puis **compaction** | Debezium + Kafka |
| Silver, Gold (version courante) | MERGE `whenMatchedDelete` sur le tombstone, cube recalculé | application streaming |
| Bronze, anciennes `logic_version` | `DELETE` explicite | `governance/droit_oubli.py` |
| Anciennes versions Delta | `VACUUM RETAIN 0 HOURS` | `governance/droit_oubli.py` |

- **Registre `droits_oubli`** : sans lui, le chargeur idempotent (`charger_maintenance.py`, relancé à chaque `up`) aurait
  **recréé** le technicien effacé, et le service de pannes live aurait pu lui affecter une nouvelle intervention. Le registre ne
  contient que l'identifiant et la date ; il n'est pas dans la publication Debezium.
- **Fenêtre de maintenance** : `VACUUM RETAIN 0 HOURS` est interdit par défaut par Delta (`retentionDurationCheck`), car il
  supprime les fichiers que lit peut-être un lecteur en cours. On le désactive pour la seule session du job, **application
  streaming arrêtée**, et seulement sur les 3 tables qui contenaient la personne. Le streaming repart ensuite de ses checkpoints.
- **Vérification** : les identifiants personnels (email, matricule) et la forme pseudonymisée (HMAC du matricule) sont lus
  **avant** la suppression, gardés en mémoire (jamais affichés ni écrits), puis recherchés dans toutes les colonnes de Bronze, Silver
  et Gold. Le time travel vers la version 0 doit échouer (fichiers supprimés). Un **contrôle positif** sur un technicien non effacé
  (no 8) trouve bien 2 lignes Bronze, 1 Silver et 1 Gold : le test est capable de détecter une fuite.
- **Kafka** : avec `segment.ms` = 1 min, le segment qui contient les anciens enregistrements doit d'abord être fermé. Le script envoie
  un tombstone explicite (qui fait « rouler » le segment), puis attend que la compaction ne laisse plus que des tombstones pour la clé.

Résultat (technicien 7, 17/12/2026) : 114 interventions détachées (`technicien_id` NULL), 4 lignes Bronze supprimées,
propagation CDC → Silver/Gold en ≈ 2 min 30, 0 valeur personnelle restante, time travel impossible, 2 tombstones seulement dans
le topic après compaction. Le chargeur relancé indique « 23 techniciens (1 effacé) ».

Limites : `technicien_id` reste dans l'historique brut des interventions (clé technique qui ne pointe plus vers personne) ;
`VACUUM RETAIN 0` supprime aussi le time travel des autres lignes des 3 tables ; les tombstones restent `delete.retention.ms`.

### 2. Rôles Superset et droits MinIO

- `superset/roles.py`, exécuté à chaque démarrage : rôle **Analyste** = permissions du rôle Gamma **sans** les actions d'écriture,
  plus l'accès explicite aux 4 jeux de données Gold ; pas de SQL Lab (pas de requête libre sur Gold).
  `make verif-roles` : lecture du tableau de bord et des données (200), création de graphique, modification du tableau de bord et
  SQL Lab refusés (403).
- `make verif-acces` : 18 cas (3 comptes × 6 buckets, lecture et écriture réelles avec un fichier sonde) ; tout est conforme.

### 3. OpenMetadata (profil `governance`)

- Version **1.6.8** (serveur) avec **notre Postgres** (base `openmetadata`) et OpenSearch 2.18 (tas 512 Mo) ;
  `PIPELINE_SERVICE_CLIENT_ENABLED=false` : pas d'Airflow pour OpenMetadata, l'ingestion est lancée à la demande.
- **Connecteur Delta Lake natif retenu** (pas besoin du plan B) : configuration « storage » S3 sur MinIO, qui lit le
  `_delta_log` avec delta-rs, sans Spark ni métastore Hive. Un schéma par bucket (bronze, silver, gold, quarantine), 23 tables
  avec leurs colonnes typées et leurs partitions.
- **Image d'ingestion allégée** (`docker/openmetadata/Dockerfile`, 1,2 Go) au lieu de l'image officielle `openmetadata/ingestion`
  qui embarque Airflow : python 3.10 + `openmetadata-ingestion[deltalake-storage,postgres]`.
- **Correctif important** : le client Delta « storage » lit **toute la table** (`to_pandas()`) juste pour obtenir ses colonnes, ce qui
  est impossible pour `capteurs_history` (6,4 M de lignes) dans 1 Go. Le script lui substitue une lecture du **schéma seul** (table
  Arrow vide) : mêmes colonnes, mêmes types, aucune donnée lue. Pic mesuré de l'ingestion : 266 Mo.
- Base source `maintenance` cataloguée aussi (connecteur PostgreSQL) : c'est là que sont les colonnes personnelles en clair.
- Enrichissement par l'API REST (`governance/demo_openmetadata.py`, idempotent) : tags `PII.Sensitive` (matricule, nom, prénom,
  email, et la valeur brute Bronze) et `PII.NonSensitive` (hash) ; glossaire PrediMaint (MTBF, MTTR, Disponibilité, Taux de pannes,
  Panne24h, Pseudonymisation) relié aux colonnes des KPI ; descriptions ; 3 équipes propriétaires (répartition du trinôme) ;
  **15 arêtes de lignage** source → Bronze → Silver → Gold → ML, avec lignage de colonne pour la pseudonymisation.
- Le mot de passe par défaut de l'admin OpenMetadata est remplacé au premier lancement par `OPENMETADATA_ADMIN_PASSWORD` (`.env`).
- Les topics Kafka ne sont pas catalogués (pas de connecteur Kafka installé) : le lignage relie directement Postgres à Bronze, en
  indiquant « Debezium (CDC) → Kafka » dans la description de l'arête.

### Problèmes rencontrés (Phase 7)

- **Tombstone effacé de Bronze** : la première version du job supprimait toutes les lignes Bronze de la clé, y compris le tombstone
  (qui ne contient que la clé). `verif-bronze` a signalé 1 message Kafka manquant. Correctif : le job ne supprime plus que les lignes
  qui ont une valeur ; le tombstone manquant a été réingéré une fois depuis Kafka avec la transformation Bronze elle-même.
- **Connecteur PostgreSQL d'OpenMetadata** : `keyring` échouait car les versions récentes de `jaraco.functools`/`jaraco.context`
  publient des noms normalisés que le `pkg_resources` de setuptools 70 (imposé par OpenMetadata) ne reconnaît pas. Correctif :
  versions antérieures épinglées dans l'image ; `pandas` ajouté (absent de l'extra `deltalake-storage`).
- **OpenSearch à 1 Go saturé** (1 019 Mo mesurés) : limite portée à 1,25 Go (budget governance 4,65 Go < 6 Go).
- `superset shell` est une console interactive : le dernier bloc `if/else` du script n'était pas exécuté sans ligne vide finale.
- `docker compose up` recrée parfois postgres (hash de configuration instable, déjà vu en Phase 5) : `make governance` utilise
  `--no-recreate` pour postgres et minio.

### Vérifications (Phase 7)

- `make droit-oubli T=7` : OK (voir ci-dessus) ; `verif-bronze`, `verif-silver`, `verif-gold` OK après l'effacement.
- `make verif-roles` : 6/6 ; `make verif-acces` : 18/18.
- `make verif-governance` : 23 tables Delta (6 / 5 / 11 / 1), 5 tables Postgres, colonnes lues, tags PII, glossaire relié aux KPI,
  propriétaires, lignage source → Bronze → Silver → Gold : OK. Démo relancée deux fois (idempotente).
- Mémoire du profil governance : ≈ 2,6 Go mesurés (limites 4,65 Go).
- Non vérifié par l'assistant : le rendu de l'interface web d'OpenMetadata dans un navigateur (tout est contrôlé par l'API).

## Phase 9 : finalisation des livrables

### Vérification visuelle des interfaces

Jusqu'à la Phase 8, Superset, OpenMetadata et le tableau de bord Grafana n'avaient été contrôlés que par leurs API. La Phase 9 les
ouvre dans un vrai navigateur (Chromium sans affichage, piloté par Playwright : `outils/livrables/captures.mjs`). Le script se
connecte comme un utilisateur et attend que les graphiques soient chargés. Il échoue si une page affiche une erreur, « No data »
ou une page de connexion. Les 15 captures sont dans `docs/captures/` (`make captures`, `make captures-governance`).

Problèmes trouvés **uniquement** grâce à cette vérification visuelle :

- **Superset : mise en page cassée**. À chaque démarrage, Superset réimporte le tableau de bord versionné (ZIP). L'import relie
  chaque case de la grille à son graphique par l'**uuid** du graphique. Or les métadonnées écrites par `creer_dashboard.py` ne
  contenaient que l'identifiant numérique. Résultat : une ligne en trop avec les 11 graphiques en double, et des cases sans titre.
  L'API, elle, répondait correctement. Correctif : `uuid` et `sliceName` ajoutés aux métadonnées de chaque case, tableau de bord
  reconstruit, ZIP réexporté (sans secret) ; le graphique « Pannes par ligne » est renommé « Pannes par site et type de machine »,
  le nom qui correspond à ce qu'il affiche.
- **MLflow : 7 exécutions « RUNNING » orphelines**, laissées par les arrêts brutaux de la Phase 5 (OOM, arrêt de Docker pendant
  l'entraînement). Elles sont passées à l'état `KILLED` par l'API, avec un tag `note` qui explique pourquoi. Les métriques ne
  sont pas modifiées.
- **Grafana** : la connexion par en-tête HTTP renvoyait la page de connexion ; le script passe par le formulaire.
- **MLflow** : une fenêtre de présentation du nouveau registre masquait la liste des versions. Son illustration contient
  elle-même le texte « @ Champion » ; le script ferme la fenêtre et contrôle ensuite l'alias sur la vraie page.
- **OpenMetadata** : le panneau latéral du lignage masquait une partie du graphe. Le script le ferme et produit une version
  recadrée sur les nœuds.

Remarque sur le tableau de bord : « Machines en alerte » vaut 0 sur la capture. Ce n'est pas un graphique vide : la plus forte
probabilité (0,63) reste sous le seuil du champion (0,955, F1 maximal sur la validation). Le classement « machines à risque »
reste exploitable. C'est expliqué dans le rapport (§ 7.1).

### Rapport, schéma et diapositives

- **Schéma** : exporté depuis la source Mermaid de `docs/architecture.md` avec mermaid-cli (fond blanc, échelle 3, 4 752 px de
  large), puis utilisé dans la diapositive 4 et le rapport (§ 2.1).
- **Rapport** : `rapport.md` reste la source unique. `construire_rapport.py` produit le PDF et le Word. Il n'y a pas de LaTeX sur
  les postes, donc le PDF passe par pandoc → HTML → Chromium. Points notables :
  - un premier rendu donnait 20 pages, parce que Chromium **réduisait toute la page** à cause d'un schéma plus large que la page
    (corps ≈ 9 pt en réalité). Après correction (`img { max-width: 100% }`), le corps est bien à 11 pt ;
  - les ligatures de Calibri (« ti », « fl ») sortaient en caractères nuls dans le texte du PDF : la recherche et le copier-coller
    ne marchaient pas sur ces mots. Elles sont désactivées en CSS ;
  - les sauts de page forcés entre sections portaient le rapport à 27 pages. Ils sont retirés de la version imprimée pour respecter
    les 15 à 20 pages du cahier des charges. Résultat : 21 pages, dont la page de titre, la table des matières, 18 pages de contenu
    (§ 1 à 11) et les annexes ;
  - la table des matières du PDF est numérotée en deux passages : on imprime, on retrouve la page de chaque titre avec pypdf, puis
    on réimprime.
- **Word** : document de référence généré par le script (11 pt, A4, pied de page numéroté). La table des matières est un champ
  Word, rempli à l'ouverture quand on accepte la mise à jour. Le nombre de pages Word n'a pas été mesuré, faute de Word ou de
  LibreOffice sur le poste ; il est proche de celui du PDF. *(Remplacé en v1.5, voir ci-dessous.)*
- **v1.5 (20/12/2026) : logo, sommaire et schéma détaillé produits par `make rapport`.** Le logo EMSI et la table des matières
  remplie avaient d'abord été ajoutés à la main ; une reconstruction les aurait effacés. Ils font maintenant partie du script :
  - logo `outils/livrables/logo_emsi.png` sur la page de titre du PDF (modèle HTML) et du Word (post-traitement du DOCX) ;
  - Word : table des matières écrite avec ses entrées (liens et champs `PAGEREF`) ; les numéros sont lus sur un export PDF du DOCX
    fait par Word ou WPS (`docx_en_pdf.ps1`, automatisation COM), en deux passages comme pour le PDF. Sans Word ni WPS, les entrées
    sont écrites sans numéro et Word les calcule à l'ouverture ;
  - le schéma détaillé (texte ≈ 5 pt en portrait) passe en **annexe C, sur une page A4 paysage** à pleine largeur : texte ≈ 1,5 fois
    plus grand. En § 2.1, la page cassait le flux et laissait un tiers de page vide (22 pages) : en fin de rapport, aucun blanc ;
  - pour rester à 21 pages : les longs tableaux peuvent continuer sur la page suivante (en-tête répété, aucune ligne coupée) et
    les captures sont limitées à 100 mm de haut (115 mm avant). Le corps reste à 11 pt ;
  - Word : 25 pages (mise en page Word plus aérée), dernière section en paysage pour l'annexe C.
- **Diapositives** : 14 (Marp → PDF et PPTX). Le PPTX de Marp contient des images de diapositives, pas du texte modifiable : les
  corrections se font dans `soutenance.md`. Marp n'arrive pas à piloter le Chromium de Playwright (délai dépassé), il utilise le
  Chrome ou l'Edge du poste.

### Limites

- Les captures montrent l'état du 17/12/2026 ; il faut les refaire si les données ou les tableaux de bord changent.
- Les numéros de page de `docs/rapport/conformite_cdc.md` sont à mettre à jour après chaque reconstruction du rapport. (fait pour la v1.5).

## Phase 10 : prédiction visible en direct (panne de démonstration)

### Problème

- Le pipeline de prédiction est horaire et nocturne. Une heure live n'entre dans `gold/mesures_horaires` qu'après la fermeture de
  sa fenêtre (1 h) et le watermark (10 min). Les features et le scoring tournent ensuite la nuit (DAG Airflow).
- Une alerte n'est donc jamais visible pendant une démo de 12 min. De plus, le compteur « Machines en alerte » restait à 0 :
  la probabilité la plus haute (≈ 0,63) était sous le seuil du champion (0,956).

### Choix

- **`make demo-panne M=M-042`** (`data_generator/demo_panne.py`) dépose une commande JSON dans le conteneur du simulateur, qui
  la lit à chaque tick. La machine passe en phase `degradation`, avec le même type de panne et la même signature qu'une panne
  naturelle, mais sur `DUREE` secondes (600 par défaut) au lieu de 24 à 72 h. Puis elle tombe en panne : arrêt, intervention
  dans Postgres, CDC.
- **`spark_jobs/ml/scoring_demo.py`** fait un scoring de démonstration toutes les 30 s :
  - heures passées lues dans `gold/mesures_horaires` (200 dernières heures par machine) ;
  - heure en cours estimée sur les 3 dernières minutes de relevés live de Silver ;
  - mêmes features (`features.construire(mesures=…)`), même modèle champion, même seuil ;
  - MERGE dans `gold/predictions` sur la même clé que le scoring nocturne, qui réécrit l'heure ensuite avec l'agrégat complet.
- `scoring.py` est découpé en fonctions réutilisables (`champion`, `predire`, `ecrire`), donc pas de logique dupliquée.
  `features.mesures_par_heure` est extraite de `construire`.
- Superset :
  - graphique « Top 10 des machines par risque » (barres, avec le seuil en ligne) ;
  - cache de 30 s sur les jeux de prédictions ;
  - rafraîchissement automatique toutes les 60 s ;
  - 12 graphiques au total.

### Mise au point (mesures)

| Essai | Réglages | Résultat |
|---|---|---|
| 1 | M-042, 600 s, fenêtre 10 min, cycle 60 s | alerte à + 9,7 min (0,971), juste avant la panne : trop tard |
| 2 | M-025, 480 s, fenêtre 3 min, cycle 30 s | alerte à + 7,4 min (0,958 contre 0,956), 36 s avant la panne : trop juste |
| Sonde hors ligne | dégradation figée à r, 6 machines | roulement ≥ 0,953 dès r = 0,5 ; M-042 0,987 à r = 0,3, M-025 0,948 ; surchauffe plus faible |
| **3 (retenu)** | **M-042, roulement, 600 s, fenêtre 3 min, cycle 30 s** | **alerte à + 4,8 min (0,971), 5 min avant la panne** |
| 4 (contrôle, après redémarrage de Docker) | mêmes réglages | alerte à + 4,7 min (0,964) ; capture Superset prise ≈ 1,5 min après : compteur à 1 |
| 5 (nouveau champion v4, seuil 0,955) | M-061 (M-042 déjà tombée dans l'heure), mêmes réglages | alerte à + 6,5 min (0,961), 3,5 min avant la panne ; capture prise ≈ 1 min après : 2 alertes (M-061 et M-056, dégradation naturelle) |

- Une fenêtre courte (3 min) suit la dégradation récente au lieu de la diluer dans des relevés encore normaux.
- Un premier cycle prend ≈ 40 s (démarrage de Spark), les suivants 16 à 25 s.
- Délai d'alerte retenu pour tous les documents : **5 à 8 min** selon la machine et le champion (essais ci-dessus et mesures
  de la Phase 11), plus au plus 30 s de cache et 60 s de rafraîchissement dans Superset. La commande est donc lancée à 0:30 dans le script de démo, pour l'étape 8:30.
- L'exécution nocturne du 18/12 (lancée au redémarrage de Docker) a promu un champion v4 (seuil 0,955, F1 test 0,775) pendant
  la mise au point : le délai dépend du modèle, d'où la consigne de refaire la mesure la veille.

### Pourquoi le seuil est à 0,955

- Le seuil est le F1 maximal sur la validation.
- L'entraînement garde 30 % des négatifs et pondère les positifs à 9,37. La cote apparente est multipliée par ≈ 9,37 / 0,3 ≈ 31.
  Un score de 0,956 (cote 21,7) vaut donc ≈ 0,41 en probabilité réelle, et un score de 0,63 vaut ≈ 5 %.
- Les scores ne sont pas calibrés, mais l'ordre (AUC) et le seuil sont cohérents entre eux.
- Une calibration isotone ou de Platt sur la validation est une amélioration possible.

### Limites

- Mode de démonstration seulement : la dégradation est accélérée environ 150 fois.
- Les heures live comptent 720 relevés contre 6 pour l'historique. C'est sans effet pour le GBT, dont les coupures traitent les
  deux cas comme des heures complètes, mais il faudrait le normaliser pour un autre modèle.
- La sensibilité dépend de la machine et du type de panne. M-042 + roulement est testée ; M-061 et M-010 servent de secours.
- L'heure de la panne est exclue du scoring (`en_arret`) : on ne réutilise pas une machine dans la même heure d'horloge.
- Les dégradations naturelles du simulateur apparaissent aussi dans le Top 10 (ex. M-088 à 0,87), ce qui est le comportement attendu.

## Phase 11 : Grafana corrigé, mode soutenance (gel de la plateforme)

### Grafana : diagnostic

Toutes les expressions du tableau de bord ont été évaluées dans l'API de Prometheus :
- les 4 cibles sont `up` ;
- chaque requête renvoie des séries (débit par topic, lag des 4 requêtes Kafka, débit et durée des 6 requêtes Spark, capteurs).

Les sources, les noms de métriques et le scrape étaient donc corrects. Trois causes expliquaient l'aspect « presque vide » et le
panneau rouge :

1. **Panneau rouge « Secondes depuis le dernier micro-batch (max) »** (seuil à 2 min) : c'était un faux positif.
   - En Spark 3.5, une requête sans nouvelle donnée ne lance aucun micro-batch : historique déjà rejoué, CDC calme. Elle émet
     seulement un événement `onQueryIdle` toutes les 10 s, que le listener ignorait.
   - Un micro-batch `silver_cdc` recalcule le cube Gold et dure de 2 à 3 min.
   - Le maximum dépassait donc 2 min alors que tout fonctionnait.
2. **Moitié basse vide sur les captures** : Grafana ne dessine que les panneaux visibles (chargement paresseux). La capture
   « pleine page » avec une fenêtre de 1 000 px laissait vides la ligne « Capteurs » et les 4 panneaux de la machine.
3. **Courbes courtes** : la fenêtre par défaut était d'1 h. Après un redémarrage, la plupart de la largeur restait vide.

### Corrections

- Le listener publie `predimaint_streaming_actif_ts`, mis à jour à chaque micro-batch **et** à chaque événement idle. Le nom de
  la requête est retrouvé par son identifiant (`onQueryStarted`).
- Le panneau devient « Secondes depuis la dernière activité du streaming (max) » : vert, puis orange au-delà de 4 min (lot
  long), puis rouge au-delà de 10 min (requête bloquée). Mesuré sur 5 min : maximum ≈ 175 s (`silver_cdc` pendant son lot).
- Fenêtre par défaut : 15 min. Le JSON est régénéré par `monitoring/generer_dashboard_grafana.py` et provisionné au démarrage
  (vérifié après un redémarrage de Grafana).
- Capture : `node captures.mjs grafana`.
  - Fenêtre de 2 200 px et défilement, pour que les 22 panneaux soient dessinés.
  - **Garde** : refus si les 3 sources ne sont pas `up` sur les 20 derniers scrapes (5 min).
  - Refus si un panneau affiche « No data ».

### Mode soutenance (gel)

- Mesure avec la plateforme gelée (v4, seuil 0,955), 3 pannes forcées en même temps, un seul scoring de démo :
  M-010 + 5,5 min (0,972), M-061 + 6,5 min (0,964), M-042 + 8,1 min (0,957). M-042 avait eu une panne de démo une heure
  plus tôt : ses features d'historique (temps depuis la dernière panne, z-score) la rendent moins sensible. On choisit donc la
  machine la plus rapide la veille, parmi des machines sans panne récente.
- Problème observé en Phase 10 : le redémarrage de Docker a lancé l'exécution nocturne manquée, qui a promu un champion v4
  (autre seuil, autre délai d'alerte) entre deux mesures.
- `make freeze-demo` (`scripts/gel_demo.sh gel`) :
  - met le DAG `predimaint_pipeline` en pause ;
  - pose l'alias MLflow **`demo`** sur la version du champion ;
  - refuse de geler si une exécution est en cours, car elle pourrait encore promouvoir un modèle.
- `scoring_demo.py` utilise l'alias `demo` s'il existe, sinon `champion`. Même si une promotion avait lieu, la démo garderait
  la version mesurée. Le modèle est chargé par son numéro de version (`models:/<nom>/<n>`), et non plus par `@champion`.
- `make unfreeze-demo` retire l'alias et réactive le DAG. Sans rattrapage, Airflow lance aussitôt la dernière échéance de 03:00
  si elle n'a pas tourné.
- `make demo` affiche l'état : « PLATEFORME GELÉE … version N » ou « NON GELÉE », le champion actuel, et une alerte si la version
  figée n'est plus le champion. Dans ce cas, Superset afficherait les prédictions de la version la plus récente.
