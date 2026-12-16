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

  subgraph SPK["Spark Structured Streaming — UNE application, LOGIC_VERSION"]
    BR["Bronze<br/>brut + ingestion_ts + source"]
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
    SUP["Superset<br/>dashboard métier"]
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
  BR --> GE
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
  LAKE -.-> OM
```

**Rejeu Kappa** : on modifie la logique et on incrémente `LOGIC_VERSION`. L'application utilise alors un **nouveau** répertoire de
checkpoint (`s3a://checkpoints/<job>/v<N+1>/`), qui est vide. Elle relit donc Kafka depuis l'offset 0 (`startingOffsets=earliest`)
et reconstruit Silver et Gold.

## 2. Profils Docker Compose

| Profil | Services | Phase |
|---|---|---|
| *(aucun : toujours lancés)* | postgres, kafka, minio, init-kafka, init-minio | 0 |
| `processing` | spark-master, spark-worker | 0 |
| `tools` | spark-client (spark-submit à la demande), generator (historique) | 0-1 |
| `ingestion` | iot-simulator ; kafka-connect (Debezium, Chouaib) | 1 |
| `orchestration` | airflow, mlflow | 5 |
| `viz` | superset, prometheus, grafana, kafka-exporter | 6 |
| `governance` | openmetadata, opensearch (**exclu de `full`**) | 7 |
| `full` | tout sauf `governance` et `tools` | — |

## 3. Budget mémoire du profil `full` (≤ 11 Go)

WSL2 est limité à `memory=12GB`, avec `swap=8GB` (cf. `docs/wslconfig.example`). Il reste environ 4 Go pour Windows.

| Service | `mem_limit` | Remarque |
|---|---|---|
| postgres | 0,6 Go | `shared_buffers=128MB`, 5 bases |
| kafka | 0,8 Go | heap JVM 512 Mo ; mesuré : ≈ 550 Mo |
| kafka-connect (Debezium) | 0,6 Go | mesuré : 445 Mo (heap 384 Mo) |
| minio | 0,5 Go | |
| spark-master | 0,35 Go | `SPARK_DAEMON_MEMORY=256m` : il ne fait que coordonner |
| spark-worker | **3 Go** | voir le calcul ci-dessous |
| spark-streaming (driver) | 1,5 Go | une seule application pour Bronze, Silver et Gold ; relevé de 1 à 1,5 Go en Phase 2 (mesuré : ≈ 1 Go avec 4 requêtes et Great Expectations) |
| airflow | 1,6 Go | porte le driver des jobs batch (option A) ; `AIRFLOW__WEBSERVER__WORKERS=1` |
| mlflow | 0,3 Go | |
| superset | 1 Go | 2 workers gunicorn |
| prometheus | 0,25 Go | |
| grafana | 0,25 Go | |
| kafka-exporter | 0,1 Go | |
| iot-simulator + intervention-writer | 0,064 + 0,064 Go | mesuré : 22 Mo + 28 Mo |
| **Total** | **≈ 11,0 Go** | |

Profil `governance`, lancé seul avec postgres et minio : OpenMetadata (≈ 2,5 Go) + OpenSearch (≈ 1 Go, heap 512 Mo) + postgres + minio,
soit environ 4,6 Go, sous la barre des 6 Go.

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
SPARK_WORKER_MEMORY = 2g = 1g (executor streaming) + 1g (executor batch)
```

Côté **conteneur Docker**, il faut compter toute la mémoire réelle :

| Poste | Mémoire |
|---|---|
| Heap des 2 executors | 2 × 1 Go |
| Hors heap des 2 executors (métaspace, buffers Netty, processus Python) | ≈ 2 × 300 Mo |
| JVM du worker (`SPARK_DAEMON_MEMORY=256m`) | ≈ 200 Mo |
| **Total** | **≈ 2,8 Go**, d'où `mem_limit` à **3 Go** |

Avec 2,5 Go, le noyau tuerait le conteneur (OOM-kill) dès que les deux executors seraient chargés en même temps.

Les drivers ne tournent pas dans le worker :

| Driver | Où il tourne | Mémoire |
|---|---|---|
| Application streaming | conteneur dédié | 1 Go |
| Jobs batch | conteneur Airflow | `spark.driver.memory=512m` |
