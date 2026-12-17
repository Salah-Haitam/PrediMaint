#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# Démarre OpenMetadata (profil governance) : make governance.
# Règle du projet : JAMAIS en même temps que full (Spark streaming, Superset...) :
# ces services sont d'abord ARRÊTÉS (stop : conteneurs et volumes conservés,
# make up-full les relance et arrête OpenMetadata à son tour).
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
C="docker compose --env-file .env --env-file docker/versions.env"
FULL="iot-simulator intervention-writer superset grafana prometheus kafka-exporter airflow mlflow \
spark-streaming spark-worker spark-master kafka-connect kafka"

echo "== 1. Arrêt du profil full (volumes conservés)"
$C --profile full --profile ingestion --profile viz --profile orchestration --profile processing stop $FULL

echo "== 2. Postgres (base openmetadata) et MinIO (lakehouse à cataloguer)"
$C up -d --no-deps --no-recreate --wait postgres minio   # sans recréer (hash Compose instable)

echo "== 3. OpenSearch (tas 512 Mo) puis migration du schéma OpenMetadata"
$C --profile governance up -d --no-deps --wait opensearch
$C --profile governance run --rm --no-deps -T openmetadata-migrate > /dev/null
echo "migration OK"

echo "== 4. Serveur OpenMetadata"
$C --profile governance up -d --no-deps --wait openmetadata-server
$C --profile governance ps
echo "OpenMetadata : http://localhost:8585 (admin@predimaint.local, mot de passe OPENMETADATA_ADMIN_PASSWORD"
echo "après le premier make demo-governance)"
