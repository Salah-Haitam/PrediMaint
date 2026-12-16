#!/usr/bin/env bash
# =============================================================================
# Réinitialisation COMPLÈTE du CDC (make cdc-reset)
#   1. arrête le connecteur Debezium
#   2. supprime ses offsets (sinon, ré-enregistré, il reprendrait au même LSN)
#   3. supprime le connecteur
#   4. supprime le slot de réplication PostgreSQL (sinon Postgres conserve
#      indéfiniment le WAL non consommé -> le disque se remplit)
# Ensuite "make cdc-register" refait un snapshot initial complet.
# =============================================================================
set -uo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
DC="docker compose --env-file .env --env-file docker/versions.env --profile ingestion"
CONNECTEUR=maintenance-cdc
SLOT=predimaint_slot
set -a; source .env; set +a

api() { $DC exec -T kafka-connect curl -s -o /dev/null -w '%{http_code}' -X "$1" "http://localhost:8083/connectors/$CONNECTEUR$2"; }

echo "1. Arrêt du connecteur          : HTTP $(api PUT /stop)"
sleep 3
echo "2. Suppression des offsets      : HTTP $(api DELETE /offsets)"
echo "3. Suppression du connecteur    : HTTP $(api DELETE '')"
sleep 2
echo "4. Suppression du slot $SLOT :"
$DC exec -T postgres psql -U "$POSTGRES_USER" -d maintenance -tAc \
  "SELECT CASE WHEN count(*) = 0 THEN 'slot absent'
               ELSE (SELECT 'slot supprimé' FROM (SELECT pg_drop_replication_slot('$SLOT')) s) END
   FROM pg_replication_slots WHERE slot_name = '$SLOT';"
echo "Slots restants :"
$DC exec -T postgres psql -U "$POSTGRES_USER" -d maintenance -c "SELECT slot_name, active FROM pg_replication_slots;"
