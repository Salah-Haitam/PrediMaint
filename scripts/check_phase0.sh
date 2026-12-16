#!/usr/bin/env bash
# =============================================================================
# Vérifications de la Phase 0 (lancé par : make check)
#   1. état des conteneurs
#   2. bases et utilisateurs PostgreSQL
#   3. configuration des topics Kafka (rétention / compaction)
#   4. buckets MinIO et droits : bi_ro ne doit PAS lire bronze
#   5. version de Python dans l'image Spark
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
DC="docker compose --env-file .env --env-file docker/versions.env"
# Charge les identifiants depuis .env pour les tests de droits (jamais affichés)
set -a; source .env; set +a

titre() { printf '\n\033[1;36m=== %s ===\033[0m\n' "$1"; }

titre "1. Conteneurs"
$DC --profile processing ps --format 'table {{.Service}}\t{{.Status}}'

titre "2. PostgreSQL : bases et utilisateurs"
$DC exec -T postgres psql -U "$POSTGRES_USER" -d postgres -c \
  "SELECT datname AS base, pg_get_userbyid(datdba) AS proprietaire FROM pg_database WHERE NOT datistemplate ORDER BY 1;"
$DC exec -T postgres psql -U "$POSTGRES_USER" -d postgres -c \
  "SELECT rolname AS utilisateur, rolreplication AS replication FROM pg_roles WHERE rolname IN ('maintenance_app','debezium','airflow','mlflow','superset','openmetadata') ORDER BY 1;"
$DC exec -T postgres psql -U "$POSTGRES_USER" -d postgres -tAc "SHOW wal_level;" | sed 's/^/wal_level = /'

titre "3. Kafka : configuration des topics"
for t in iot.sensors.raw iot.sensors.history maintenance.public.techniciens connect.offsets; do
  $DC exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-configs.sh \
    --bootstrap-server localhost:9092 --describe --entity-type topics --entity-name "$t" \
    | sed -n '1p;s/^ *\(cleanup.policy\|retention.ms\|segment.ms\|min.cleanable.dirty.ratio\|delete.retention.ms\)=\([^ ]*\).*/    \1=\2/p'
done

titre "4. MinIO : buckets et droits"
$DC run --rm -T --entrypoint sh init-minio -c '
  mc alias set root http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
  mc alias set bi   http://minio:9000 "$MINIO_BI_RO_USER" "$MINIO_BI_RO_PASSWORD" >/dev/null
  mc alias set spark http://minio:9000 "$MINIO_SPARK_RW_USER" "$MINIO_SPARK_RW_PASSWORD" >/dev/null
  echo "Buckets :"; mc ls root
  echo; echo "Politiques par utilisateur :"
  mc admin policy entities root --user "$MINIO_SPARK_RW_USER" --user "$MINIO_BI_RO_USER"
  echo
  if mc ls bi/gold >/dev/null 2>&1; then echo "[OK]     bi_ro peut lister gold"; else echo "[ECHEC]  bi_ro ne peut pas lister gold"; fi
  if mc ls bi/bronze >/dev/null 2>&1; then echo "[ECHEC]  bi_ro peut lister bronze (interdit !)"; else echo "[OK]     bi_ro est refusé sur bronze"; fi
  if mc ls spark/bronze >/dev/null 2>&1; then echo "[OK]     spark_rw peut lister bronze"; else echo "[ECHEC]  spark_rw ne peut pas lister bronze"; fi
'

titre "5. Spark : version de Python"
$DC exec -T spark-master python3 --version

echo
echo "Vérifications terminées."
