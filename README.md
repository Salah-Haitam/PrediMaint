# Maintenance prédictive — Plateforme décisionnelle Big Data (Kappa)

Projet EMSI « Processus Décisionnel Big Data », réalisé en trinôme. C'est une plateforme de bout en bout : ingestion (Kafka KRaft et
CDC Debezium), lakehouse Delta Lake sur MinIO (Bronze, Silver, Gold), qualité (Great Expectations), cube Spark SQL, Spark MLlib,
Airflow et MLflow, Superset, Grafana, et OpenMetadata.

**Question prédictive** : la machine va-t-elle tomber en panne dans les prochaines 24 h ?

> État : **Phase 0** (socle : Postgres, Kafka, MinIO, Spark). Voir `CLAUDE.md` pour le plan complet.

## Prérequis

| Outil | Version |
|---|---|
| Windows 10/11 avec Docker Desktop (WSL2) | — |
| PC | 16 Go de RAM |
| Docker Compose | v2.17 ou plus récent (plusieurs `--env-file`) |
| Git Bash | avec `make` (`choco install make`) et `openssl` (fourni avec Git Bash) |

**Limiter la RAM de WSL2** (une seule fois) :
1. Copier `docs/wslconfig.example` vers `%UserProfile%\.wslconfig`.
2. Lancer `wsl --shutdown`.
3. Redémarrer Docker Desktop.

## Démarrage rapide

```bash
make env      # crée .env avec des mots de passe aléatoires (non versionné)
make up       # démarre Postgres, Kafka, MinIO, Spark ; les conteneurs init créent topics et buckets
make check    # vérifie bases, topics, buckets, droits MinIO, version de Python
make smoke    # Spark écrit puis relit une table Delta sur MinIO
make help     # liste des commandes
```

Sans `make`, `scripts/compose.sh` remplace `docker compose`. Il passe `.env` et `docker/versions.env` :

```bash
./scripts/compose.sh --profile processing up -d --build
./scripts/compose.sh ps
```

## Interfaces web (accessibles uniquement en local)

| Service | URL | Identifiants |
|---|---|---|
| Console MinIO | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` (`.env`) |
| Spark master | http://localhost:8180 | — |
| Spark worker | http://localhost:8181 | — |
| PostgreSQL | `localhost:5432` | `POSTGRES_USER` / `POSTGRES_PASSWORD` |
| Kafka (depuis l'hôte) | `localhost:29092` | — |

## Organisation du dépôt

| Dossier | Contenu |
|---|---|
| `docker/` | `versions.env` (source unique des versions), Dockerfile Spark, init Postgres |
| `scripts/` | `init.sh` (topics, buckets, politiques), `check_phase0.sh`, `compose.sh` |
| `spark_jobs/` | jobs Bronze, Silver, Gold et ML (plus `smoke_test.py`) |
| `docs/` | `architecture.md` (schéma, budget RAM), `notes_rapport.md` |
| `data_generator/`, `ingestion/`, `quality/`, `airflow/`, `monitoring/`, `superset/`, `governance/` | phases suivantes |

## Sécurité

- Les secrets sont uniquement dans `.env`, qui n'est jamais versionné. `.env.example` sert de modèle.
- Il y a un utilisateur PostgreSQL par service, et trois comptes MinIO : root, `spark_rw` et `bi_ro` (lecture seule sur `gold`).
- Tous les ports sont liés à `127.0.0.1`.
