#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant)
# make demo : met la plateforme en état de démonstration, de bout en bout, puis
# affiche un bilan chiffré et les adresses. Idempotent : chaque étape déjà faite
# est sautée (données présentes, historique déjà dans Kafka, champion existant...).
#
#   1. .env et images            5. lag du streaming (Bronze -> Silver -> Gold)
#   2. profil full + ingestion   6. modèle champion (sinon : exécution du DAG Airflow) et état du gel
#   3. services healthy          7. contrôles rapides (droits MinIO, rôles Superset)
#   4. historique dans Kafka     8. bilan et adresses
#
# Premier lancement sur une machine neuve : ≈ 45 min (génération, rejeu de 6,5 M de
# relevés, premier entraînement). Lancements suivants : ≈ 3 min.
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
C="docker compose --env-file .env --env-file docker/versions.env"
etape() { echo; echo "=== [$(date +%H:%M:%S)] $* ==="; }
offsets() {   # nombre total de messages d'un topic
  $C exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$1" 2>/dev/null | awk -F: '{s += $3} END {print s + 0}'
}
prometheus() {   # valeur d'une requête PromQL (vide si indisponible)
  curl -s "http://127.0.0.1:9090/api/v1/query" --data-urlencode "query=$1" \
    | python -c "import json,sys; r=json.load(sys.stdin)['data']['result']; print(r[0]['value'][1] if r else '')" 2>/dev/null || true
}

etape "1. Configuration (.env) et images"
[ -f .env ] || make env
bash scripts/env_update.sh > /dev/null                       # nouvelles clés éventuelles
set -a; . docker/versions.env; set +a
for image in "$SPARK_IMAGE" "$AIRFLOW_IMAGE" "$SUPERSET_IMAGE" "$GENERATOR_IMAGE"; do
  if ! docker image inspect "$image" > /dev/null 2>&1; then
    echo "image $image absente : construction (une seule fois, plusieurs minutes)"
    $C --profile full --profile ingestion --profile tools build
    break
  fi
done
echo "images présentes"

etape "2. Démarrage du profil full et de l'ingestion (OpenMetadata arrêté : jamais ensemble)"
$C --profile governance stop openmetadata-server opensearch > /dev/null 2>&1 || true
$C --profile full --profile ingestion up -d 2>&1 | grep -E "Created|Recreated|Error" || true

etape "3. Attente des healthchecks (5 min max)"
for i in $(seq 1 30); do
  pas_prets=$($C --profile full --profile ingestion ps --format '{{.Service}} {{.Status}}' | grep -v "(healthy)" || true)
  [ -z "$pas_prets" ] && break
  sleep 10
done
$C --profile full --profile ingestion ps --format '  {{.Service}}: {{.Status}}'
[ -z "$pas_prets" ] || { echo "ÉCHEC : services non prêts : $pas_prets"; exit 1; }

etape "4. Historique capteurs dans Kafka (iot.sensors.history)"
n=$(offsets iot.sensors.history)
if [ "$n" -gt 0 ]; then
  echo "déjà chargé : $n messages"
else
  if ! ls data/historique/*.parquet > /dev/null 2>&1 && ! ls -d data/historique/* > /dev/null 2>&1; then
    echo "génération de l'historique (seed 42, ≈ 6,5 M relevés)"
    make generate-history
  fi
  make load-history
  echo "chargé : $(offsets iot.sensors.history) messages"
fi
echo "flux live iot.sensors.raw : $(offsets iot.sensors.raw) messages (le simulateur en ajoute ≈ 18/s)"

etape "5. Application streaming : retard (lag) des 6 requêtes"
for i in $(seq 1 12); do
  lag=$(prometheus 'sum(predimaint_streaming_lag_offsets)')
  echo "  lag total = ${lag:-inconnu} message(s)"
  [ -n "$lag" ] && [ "${lag%.*}" -lt 5000 ] && break
  sleep 20
done
echo "(premier démarrage : l'historique se digère en ≈ 20 min ; le reste de la démo n'attend pas)"

etape "6. Modèle champion (MLflow Model Registry)"
champion=$(curl -s "http://127.0.0.1:5000/api/2.0/mlflow/registered-models/alias?name=predimaint_panne_24h&alias=champion" \
  | python -c "import json,sys; print(json.load(sys.stdin).get('model_version', {}).get('version', ''))" 2>/dev/null || true)
if [ -n "$champion" ]; then
  echo "champion : predimaint_panne_24h version $champion"
else
  echo "aucun champion : lancement du DAG Airflow (≈ 25 min, suivi : make airflow-status)"
  bash scripts/airflow_run.sh
fi
echo
echo "--- Mode soutenance (gel) ---"
bash scripts/gel_demo.sh etat || echo "état du gel illisible (Airflow ou MLflow indisponible)"

etape "7. Contrôles rapides de sécurité"
bash scripts/verif_acces_minio.sh 2>/dev/null | tail -1
python scripts/verif_superset_roles.py | tail -1 || true
echo "cibles Prometheus : $(prometheus 'count(up == 1)') / $(prometheus 'count(up)') actives"

etape "8. Bilan"
cat <<EOF
Plateforme prête. Adresses (identifiants dans .env) :
  Superset (métier)     http://localhost:8088/superset/dashboard/predimaint/   admin | analyste (lecture seule)
  Grafana (technique)   http://localhost:3000        tableau de bord « PrediMaint »
  Airflow               http://localhost:8080        DAG predimaint_pipeline
  MLflow                http://localhost:5000        expérience et modèle predimaint_panne_24h
  Spark streaming       http://localhost:4040        6 requêtes (Bronze, Silver, Gold)
  MinIO                 http://localhost:9001        buckets bronze / silver / gold / quarantine

Suite de la démonstration (docs/demo_script.md) :
  make verif-gold            cube, ROLLUP et KPI cohérents
  make replay                rejeu Kappa (LOGIC_VERSION + 1, relecture depuis l'offset 0)
  make droit-oubli T=<id>    effacement RGPD de bout en bout
  make governance && make demo-governance   catalogue OpenMetadata (arrête full)
EOF
