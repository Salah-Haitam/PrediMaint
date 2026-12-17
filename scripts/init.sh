#!/bin/sh
# =============================================================================
# Script d'initialisation IDEMPOTENT (on peut le relancer sans risque).
#   sh init.sh kafka  -> crée les topics avec leur rétention explicite
#   sh init.sh minio  -> crée les buckets, les politiques et les utilisateurs
# Lancé par les conteneurs one-shot "init-kafka" et "init-minio"
# (docker-compose.yml), à chaque "make up" et par "make init".
# POSIX sh volontairement : l'image Kafka (Alpine) n'a pas forcément bash.
# =============================================================================
set -eu

# -----------------------------------------------------------------------------
# KAFKA
# -----------------------------------------------------------------------------
BOOTSTRAP="kafka:9092"
KBIN=/opt/kafka/bin

# creer_topic <nom> <partitions> <config1=v1,config2=v2,...>
#   1. crée le topic s'il n'existe pas ;
#   2. (ré)applique TOUJOURS la configuration : si quelqu'un l'a modifiée à la
#      main, relancer l'init remet la valeur documentée.
creer_topic() {
  nom="$1"; partitions="$2"; configs="$3"
  echo ">> Topic ${nom} (${partitions} partition(s)) : ${configs}"
  "$KBIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
      --topic "$nom" --partitions "$partitions" --replication-factor 1 >/dev/null
  "$KBIN/kafka-configs.sh" --bootstrap-server "$BOOTSTRAP" --alter \
      --entity-type topics --entity-name "$nom" --add-config "$configs" >/dev/null
}

init_kafka() {
  # --- Topics capteurs : JOURNAL DE RÉFÉRENCE DU REJEU KAPPA ---------------
  # retention.ms=-1 : rétention infinie. Indispensable pour pouvoir relire
  # depuis l'offset 0 après un changement de logique (make replay).
  # Pas de données personnelles dedans (seulement machine_id) -> compatible RGPD.
  CAPTEURS="cleanup.policy=delete,retention.ms=-1,retention.bytes=-1"
  creer_topic iot.sensors.raw     3 "$CAPTEURS"
  creer_topic iot.sensors.history 3 "$CAPTEURS"

  # --- Topics CDC Debezium : COMPACTÉS -------------------------------------
  # On garde le dernier état par clé primaire (suffisant pour reconstruire
  # les dimensions) ; un tombstone (valeur nulle) efface la clé -> droit à l'oubli.
  # Réglages DÉMO pour voir la compaction en quelques minutes.
  # Production typique : segment.ms=604800000 (7 j), min.cleanable.dirty.ratio=0.5,
  #                      delete.retention.ms=86400000 (24 h).
  CDC="cleanup.policy=compact,segment.ms=60000,min.cleanable.dirty.ratio=0.01,delete.retention.ms=60000"
  for table in machines interventions pieces techniciens; do
    creer_topic "maintenance.public.${table}" 1 "$CDC"
  done

  # --- Topics internes de Kafka Connect (état des connecteurs) -------------
  # Toujours compactés (exigence de Kafka Connect). Noms à reprendre en Phase 1
  # dans CONFIG_STORAGE_TOPIC / OFFSET_STORAGE_TOPIC / STATUS_STORAGE_TOPIC.
  creer_topic connect.configs 1 "cleanup.policy=compact"
  creer_topic connect.offsets 3 "cleanup.policy=compact"
  creer_topic connect.status  3 "cleanup.policy=compact"

  echo ">> Topics présents :"
  "$KBIN/kafka-topics.sh" --bootstrap-server "$BOOTSTRAP" --list
}

# -----------------------------------------------------------------------------
# MINIO
# -----------------------------------------------------------------------------
init_minio() {
  # Alias "local" avec le compte root (utilisé UNIQUEMENT ici, pour l'administration)
  mc alias set local http://minio:9000 "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null

  # --- Buckets du lakehouse -------------------------------------------------
  for bucket in bronze silver gold quarantine checkpoints mlflow; do
    mc mb --ignore-existing "local/${bucket}"
  done

  # --- Politiques d'accès (fichiers JSON versionnés dans scripts/minio/) ----
  mc admin policy create local spark-rw /scripts/minio/policy-spark-rw.json
  mc admin policy create local bi-ro    /scripts/minio/policy-bi-ro.json
  mc admin policy create local mlflow-rw /scripts/minio/policy-mlflow-rw.json

  # --- Utilisateurs applicatifs (la commande met à jour s'ils existent) -----
  mc admin user add local "$MINIO_SPARK_RW_USER" "$MINIO_SPARK_RW_PASSWORD"
  mc admin user add local "$MINIO_BI_RO_USER"    "$MINIO_BI_RO_PASSWORD"
  mc admin user add local "$MINIO_MLFLOW_USER"   "$MINIO_MLFLOW_PASSWORD"

  # Attache la politique ; renvoie une erreur si elle l'est déjà -> on l'ignore
  mc admin policy attach local spark-rw --user "$MINIO_SPARK_RW_USER" 2>/dev/null \
    || echo ">> politique spark-rw déjà attachée à ${MINIO_SPARK_RW_USER}"
  mc admin policy attach local bi-ro --user "$MINIO_BI_RO_USER" 2>/dev/null \
    || echo ">> politique bi-ro déjà attachée à ${MINIO_BI_RO_USER}"
  mc admin policy attach local mlflow-rw --user "$MINIO_MLFLOW_USER" 2>/dev/null \
    || echo ">> politique mlflow-rw déjà attachée à ${MINIO_MLFLOW_USER}"

  echo ">> Buckets présents :"
  mc ls local
}

case "${1:-}" in
  kafka) init_kafka ;;
  minio) init_minio ;;
  *) echo "Usage : $0 {kafka|minio}" >&2; exit 1 ;;
esac
