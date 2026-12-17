# Architecture — Maintenance prédictive (Kappa + médaillon)

## 1. Schéma d'ensemble

```mermaid
flowchart LR
  subgraph SRC["Sources"]
    PG[("PostgreSQL<br/>base maintenance<br/>machines, interventions,<br/>pièces, techniciens")]
    IOT["Simulateur IoT<br/>(Python)"]
    HIST["Historique<br/>CSV / Parquet<br/>(millions de lignes)"]
  end

  subgraph ING["Ingestion — journal unique (Kafka KRaft)"]
    DBZ["Kafka Connect<br/>+ Debezium (CDC)"]
    T_CDC[["maintenance.public.*<br/>compactés"]]
    T_RAW[["iot.sensors.raw<br/>rétention infinie"]]
    T_HIST[["iot.sensors.history<br/>rétention infinie"]]
  end

  subgraph SPK["Spark Structured Streaming — UNE application, 6 requêtes"]
    BR["Bronze (version fixe)<br/>archive brute + ingestion_ts + source"]
    GE{"Great Expectations<br/>(foreachBatch)"}
    SI["Silver<br/>nettoyé, dédupliqué,<br/>pseudonymisé"]
    Q["Quarantaine"]
    GO["Gold<br/>cube, KPI, features<br/>(watermark ici)"]
  end

  subgraph LAKE["Lakehouse Delta Lake sur MinIO (S3A)"]
    direction TB
    B1[(bronze)]
    B2[(silver)]
    B3[(gold)]
    B4[(quarantine)]
    B5[(checkpoints/&lt;job&gt;/v&lt;LOGIC_VERSION&gt;)]
  end

  subgraph CONS["Consommation"]
    SQL["Spark SQL<br/>CUBE / ROLLUP"]
    ML["Spark MLlib<br/>2 modèles"]
    MLF["MLflow<br/>Model Registry"]
    SUP["Superset<br/>dashboard métier<br/>(DuckDB, compte bi_ro)"]
  end

  subgraph OPS["Orchestration, monitoring, gouvernance"]
    AF["Airflow<br/>(spark-submit, option A)"]
    PROM["Prometheus + kafka-exporter"]
    GRA["Grafana<br/>temps réel"]
    OM["OpenMetadata<br/>(profil governance)"]
  end

  PG -- "WAL logique" --> DBZ --> T_CDC
  IOT --> T_RAW
  HIST -- "rejeu avant le live" --> T_HIST

  T_CDC --> BR
  T_RAW --> BR
  T_HIST --> BR
  T_CDC -- "relu depuis l'offset 0<br/>à chaque LOGIC_VERSION" --> GE
  T_RAW --> GE
  T_HIST --> GE
  GE -- "valide" --> SI
  GE -- "invalide" --> Q
  SI --> GO

  BR -.-> B1
  SI -.-> B2
  GO -.-> B3
  Q -.-> B4
  SPK -.-> B5

  B3 --> SQL
  B3 --> ML --> MLF
  B3 --> SUP

  AF -. "orchestre" .-> SQL
  AF -. "orchestre" .-> ML
  T_RAW -.-> PROM --> GRA
  SPK -. "lag, débit (listener)" .-> PROM
  LAKE -.-> OM
  PG -.-> OM
```

**Bronze** est l'archive brute (jamais rejouée). **Silver et Gold relisent Kafka directement** : c'est ce qui rend le rejeu
fidèle à Kappa.

**Rejeu Kappa** : on modifie la logique et on incrémente `LOGIC_VERSION`. L'application utilise alors un **nouveau** répertoire de
checkpoint (`s3a://checkpoints/<job>/v<N+1>/`), qui est vide. Elle relit donc Kafka depuis l'offset 0 (`startingOffsets=earliest`)
et reconstruit Silver et Gold.

## 2. Profils Docker Compose

| Profil | Services | Phase |
|---|---|---|
| *(aucun : toujours lancés)* | postgres, kafka, minio, init-kafka, init-minio | 0 |
| `processing` | spark-master, spark-worker | 0 |
| `tools` | spark-client (spark-submit à la demande), generator (historique), om-ingestion (catalogue, à la demande) | 0-1, 7 |
| `ingestion` | iot-simulator ; kafka-connect (Debezium, Chouaib) | 1 |
| `orchestration` | airflow, mlflow | 5 |
| `viz` | superset, prometheus, grafana, kafka-exporter | 6 |
| `governance` | opensearch, openmetadata-migrate, openmetadata-server (**exclu de `full`**) | 7 |
| `full` | tout sauf `governance` et `tools` | — |

## 3. Budget mémoire du profil `full` (≤ 11 Go)

WSL2 est limité à `memory=12GB`, avec `swap=8GB` (cf. `docs/wslconfig.example`). Il reste environ 4 Go pour Windows.
**Appliqué le 17/12/2026** (`C:\Users\<utilisateur>\.wslconfig`, PC de 15,6 Go) : `docker info` affiche **11,68 GiB** et 32 CPU
(avant : 7,57 GiB, le fichier n'existait pas).

| Service | `mem_limit` | Remarque |
|---|---|---|
| postgres | 0,4 Go | `shared_buffers=128MB`, 5 bases ; mesuré : ≈ 70 Mo avec Airflow et MLflow |
| kafka | 0,7 Go | heap JVM 512 Mo ; pic mesuré : ≈ 550 Mo |
| kafka-connect (Debezium) | 0,6 Go | mesuré : 445 Mo (heap 384 Mo) |
| minio | 0,5 Go | |
| spark-master | 0,35 Go | `SPARK_DAEMON_MEMORY=256m` : il ne fait que coordonner |
| spark-worker | **3 Go** | voir le calcul ci-dessous |
| spark-streaming (driver) | 1,5 Go | une seule application pour Bronze, Silver et Gold ; relevé de 1 à 1,5 Go en Phase 2 ; heap 640m (mesuré : ≈ 1,25 Go avec 6 requêtes et Great Expectations) |
| airflow | 2,1 Go | scheduler + webserver ≈ 650 Mo, plus le driver des jobs batch (option A) : ≈ 1,2 Go pour l'entraînement |
| mlflow | 0,3 Go | 1 worker ; mesuré : 256 Mo |
| superset | 0,9 Go | 2 workers gunicorn |
| prometheus | 0,25 Go | |
| grafana | 0,2 Go | |
| kafka-exporter | 0,05 Go | |
| iot-simulator + intervention-writer | 0,064 + 0,064 Go | mesuré : 22 Mo + 28 Mo |
| **Total** | **≈ 11,0 Go** | |

**Compensation du driver streaming (1 → 1,5 Go, Phase 2)** : kafka 1 → 0,8 Go, iot-simulator 128 → 64 Mo,
intervention-writer 96 → 64 Mo, prometheus 0,3 → 0,25 Go, airflow 1,8 → 1,6 Go. Total : 10,98 Go.

**Airflow 1,6 → 2,1 Go (Phase 5)**. Mesuré pendant le DAG :
- Airflow lui-même (scheduler, webserver gunicorn, executor) occupe ≈ 650 Mo, après les réglages : un seul processus worker,
  pas de serveur de logs séparé, pas de rotation des workers gunicorn ;
- le driver de l'entraînement occupe ≈ 1,2 Go (JVM ≈ 750 Mo, Python ≈ 250 Mo) ;
- avec 1,6 Go, le driver a été tué deux fois (OOM-kill, code -9).

Compensation, à partir des mesures : postgres 0,6 → 0,4 Go (≈ 70 Mo mesurés), kafka 0,8 → 0,7 Go (pic ≈ 550 Mo),
superset 1 → 0,9 Go, grafana 0,25 → 0,2 Go, kafka-exporter 0,1 → 0,05 Go. **Total inchangé : 10,98 Go.**
Les limites de superset, grafana et kafka-exporter ont été vérifiées par mesure en Phase 6 (tableau ci-dessous).

**Mesure réelle (17/12/2026, `docker stats`)**, avec les services de `full` qui existent déjà (socle + ingestion + processing) :

| Service | Mesuré | Limite |
|---|---|---|
| spark-worker | 1,96 Go | 3 Go |
| spark-streaming | 1,25 Go | 1,5 Go |
| minio | 444 Mo | 512 Mo |
| kafka | 436 Mo | 800 Mo |
| kafka-connect | 392 Mo | 600 Mo |
| spark-master | 157 Mo | 350 Mo |
| postgres | 43 Mo | 600 Mo |
| iot-simulator + intervention-writer | 27 Mo | 128 Mo |
| **Total** | **≈ 4,7 Go** | 7,4 Go de limites |

**Mesure du profil `full` complet (17/12/2026, Phase 6, au repos)** : 15 conteneurs, **≈ 5,85 Go**.

| Service | Mesuré | Limite |
|---|---|---|
| spark-worker | 1,58 Go | 3 Go |
| spark-streaming | 1,24 Go | 1,5 Go |
| kafka-connect | 532 Mo | 600 Mo |
| kafka | 492 Mo | 700 Mo |
| airflow (au repos) | 474 Mo | 2,1 Go |
| minio | 457 Mo | 512 Mo |
| superset | 363 Mo | 900 Mo |
| mlflow | 241 Mo | 300 Mo |
| spark-master | 210 Mo | 350 Mo |
| postgres | 113 Mo | 400 Mo |
| grafana | 80 Mo | 200 Mo |
| iot-simulator + intervention-writer | 53 Mo | 128 Mo |
| prometheus | 33 Mo | 250 Mo |
| kafka-exporter | 10 Mo | 50 Mo |

Pendant le DAG, il faut ajouter ≈ 1,3 Go (driver d'entraînement dans Airflow, pic mesuré à 1,76 Go) et ≈ 1 Go (executor batch).
Le pire cas est donc d'environ 8,2 Go, sous les 11,68 GiB visibles par Docker.

Profil `governance` (Phase 7), lancé seul avec postgres et minio (`make governance` arrête d'abord `full`) :

| Service | `mem_limit` | Mesuré (17/12/2026) |
|---|---|---|
| openmetadata-server (tas 512 Mo – 1 Go) | 1,5 Go | 856 Mo |
| opensearch (tas 512 Mo) | 1,25 Go (1 Go saturé) | 983 Mo |
| om-ingestion (à la demande, connecteurs Delta Lake et PostgreSQL) | 1 Go | 266 Mo |
| postgres | 0,4 Go | 141 Mo |
| minio | 0,5 Go | 396 Mo |
| **Total** | **4,65 Go** (< 6 Go) | **≈ 2,6 Go** |

Mesure réelle au repos en Phase 0 (`docker stats`) :

| Service | RAM mesurée |
|---|---|
| kafka | 390 Mo |
| minio | 230 Mo |
| spark-worker | 240 Mo |
| spark-master | 190 Mo |
| postgres | 40 Mo |
| **Total** | **≈ 1,1 Go** |

## 4. Calcul des ressources Spark

### Cœurs

| Élément | Valeur |
|---|---|
| Worker (`SPARK_WORKER_CORES`) | 4 cœurs |
| Application streaming (`spark.cores.max`) | 2 cœurs |
| Job batch lancé par Airflow (`spark.cores.max`) | 2 cœurs |
| Total utilisé au pire | 4 = 4 ✔ |

Les jobs batch du DAG sont exécutés **en série** : il n'y a jamais plus d'un batch en même temps que le streaming. Un job batch
n'attend donc jamais de cœurs libres.

### Mémoire

Côté **Spark**, en mode standalone, `SPARK_WORKER_MEMORY` ne compte que le heap des executors :

```
SPARK_WORKER_MEMORY = 2g ≥ 1g (executor streaming) + 768m (executor batch)
```

Depuis la Phase 4, les jobs batch utilisent des executors de **768 Mo** (`spark-defaults.conf`) ; l'application streaming garde
1 Go (fixé dans sa commande). Raison : un executor de 1 Go de tas occupait en réalité ≈ 1,5 Go, et le worker a été tué (OOM) pendant
l'entraînement. Le hors tas est maintenant plafonné (métaspace 320 Mo, code cache 96 Mo, mémoire directe 192 Mo, buffers Netty
sur le tas, `MALLOC_ARENA_MAX=2`). Pic mesuré pendant l'entraînement : **2,86 Go sur 3 Go**.

Côté **conteneur Docker**, il faut compter toute la mémoire réelle :

| Poste | Mémoire |
|---|---|
| Heap des 2 executors | 1 Go (streaming) + 0,75 Go (batch) |
| Hors heap des 2 executors (métaspace, buffers Netty, processus Python) | ≈ 2 × 450 Mo (mesuré en Phase 4, avec les plafonds) |
| JVM du worker (`SPARK_DAEMON_MEMORY=256m`) | ≈ 200 Mo |
| **Total** | **≈ 2,85 Go** (mesuré : 2,86 Go), d'où `mem_limit` à **3 Go** |

Avec 2,5 Go, le noyau tuerait le conteneur (OOM-kill) dès que les deux executors seraient chargés en même temps.

Les drivers ne tournent pas dans le worker :

| Driver | Où il tourne | Mémoire |
|---|---|---|
| Application streaming | conteneur dédié | 1,5 Go (tas 640 Mo) |
| Jobs batch | conteneur Airflow (2,1 Go) | `spark.driver.memory=512m` ; conteneur ≈ 1,2 Go pour l'entraînement |
