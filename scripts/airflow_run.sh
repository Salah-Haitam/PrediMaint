#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE
# Lance UNE exécution du DAG predimaint_pipeline (make airflow-run).
#
# Piège évité : réactiver un DAG planifié (03:00 UTC, catchup=False) fait créer par le
# scheduler l'exécution de la dernière échéance passée. Si on déclenchait en plus une
# exécution manuelle, le DAG tournerait deux fois. Donc :
#   1. on réactive le DAG ;
#   2. on attend un peu : si le scheduler a lancé une exécution, on s'arrête là ;
#   3. sinon (échéance déjà traitée), on déclenche une exécution manuelle.
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
COMPOSE="docker compose --env-file .env --env-file docker/versions.env"
DAG=predimaint_pipeline

en_cours() {
  $COMPOSE exec -T airflow airflow dags list-runs -d "$DAG" -o plain 2>/dev/null \
    | awk 'NR > 1 && ($3 == "queued" || $3 == "running") {n++} END {print n + 0}'
}

$COMPOSE exec -T airflow airflow dags unpause "$DAG" > /dev/null
echo "DAG $DAG activé (planifié tous les jours à 03:00 UTC)."
for _ in 1 2 3 4; do
  [ "$(en_cours)" -gt 0 ] && break
  sleep 5
done
if [ "$(en_cours)" -gt 0 ]; then
  echo "Une exécution est déjà en cours (créée par le scheduler) : pas de déclenchement manuel."
else
  $COMPOSE exec -T airflow airflow dags trigger "$DAG" > /dev/null
  echo "Exécution manuelle déclenchée."
fi
echo "Suivi : make airflow-status, ou http://localhost:8080 (compte admin, mot de passe AIRFLOW_ADMIN_PASSWORD dans .env)."
