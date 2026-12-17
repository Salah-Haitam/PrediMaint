#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI
# DROIT À L'OUBLI d'un technicien, de bout en bout (make droit-oubli T=<technicien_id>).
#
#   1. source Postgres : registre droits_oubli + DELETE du technicien
#      (interventions -> technicien_id NULL, ON DELETE SET NULL) ;
#   2. CDC : Debezium émet « d » + tombstone ; le streaming supprime T de Silver et Gold ;
#   3. fenêtre de maintenance : arrêt du streaming, DELETE + VACUUM RETAIN 0 HOURS dans
#      Bronze et dans les anciennes versions de Silver/Gold, vérification, redémarrage ;
#   4. Kafka : tombstone explicite puis vérification de la compaction du topic
#      maintenance.public.techniciens (plus aucun enregistrement de T avec des données).
#
# Les identifiants personnels de T (email, matricule) sont lues AVANT la
# suppression, gardées en mémoire, et seulement comparées : jamais affichées ni écrites.
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
T="${1:?usage : scripts/droit_oubli.sh <technicien_id>}"
[[ "$T" =~ ^[0-9]+$ ]] || { echo "technicien_id doit être un entier"; exit 1; }
COMPOSE="docker compose --env-file .env --env-file docker/versions.env"
TOPIC=maintenance.public.techniciens
etape() { echo; echo "=== $* ==="; }

psql_app() {   # requêtes sur la base maintenance avec le compte applicatif
  $COMPOSE exec -T -e PGPASSWORD="$(grep '^MAINTENANCE_DB_PASSWORD=' .env | cut -d= -f2-)" postgres \
    psql -h localhost -U maintenance_app -d maintenance -v ON_ERROR_STOP=1 -At "$@"
}
spark_oubli() {   # job Spark governance/droit_oubli.py (montage du dossier governance/)
  $COMPOSE --profile processing --profile tools run --rm --no-deps -T \
    -e PII_RECHERCHE="${PII:-}" spark-client \
    bash -c "/opt/spark/bin/spark-submit --conf spark.driver.host=\$(hostname -i) /opt/governance/droit_oubli.py $*" \
    2>&1 | grep -E "^\[oubli\]|Error|Exception" | grep -v "^\s*at "
}
kafka_enregistrements_T() {   # enregistrements du topic dont la clé est T : « valeur » ou « null »
  $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka /opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 --topic "$TOPIC" --from-beginning --timeout-ms 10000 \
    --property print.key=true --property key.separator='|' 2>/dev/null \
    | awk -F'|' -v k="{\"technicien_id\":$T}" '$1 == k {print ($2 == "null" ? "tombstone" : "valeur")}' \
    | sort | uniq -c || true
}

etape "0. Technicien $T avant effacement"
# email et matricule : valeurs UNIQUES (un nom ou un prénom seul peut appartenir à un autre technicien)
PII=$(psql_app -F'|' -c "SELECT email, matricule FROM techniciens WHERE technicien_id = $T")
[ -n "$PII" ] || { echo "technicien $T absent de la base maintenance (déjà effacé ?)"; exit 1; }
export PII
echo "trouvé (valeurs personnelles gardées en mémoire pour la vérification, non affichées)"
echo "interventions rattachées : $(psql_app -c "SELECT count(*) FROM interventions WHERE technicien_id = $T")"
echo "enregistrements Kafka de la clé $T : $(kafka_enregistrements_T | tr '\n' ' ')"

etape "1. Source : registre + suppression dans Postgres"
psql_app <<SQL
BEGIN;
INSERT INTO droits_oubli (technicien_id) VALUES ($T) ON CONFLICT DO NOTHING;
DELETE FROM techniciens WHERE technicien_id = $T;
COMMIT;
SQL
echo "supprimé ; interventions encore rattachées : $(psql_app -c "SELECT count(*) FROM interventions WHERE technicien_id = $T")"

etape "2. Propagation par le CDC et le streaming (Silver, Gold)"
spark_oubli attendre --technicien "$T"

etape "3. Fenêtre de maintenance : effacement physique (Bronze, anciennes versions, VACUUM)"
$COMPOSE stop spark-streaming
spark_oubli effacer --technicien "$T"
spark_oubli verifier --technicien "$T"
$COMPOSE --profile processing up -d --no-deps spark-streaming
echo "streaming relancé (reprise depuis les checkpoints)"

etape "4. Kafka : tombstone explicite et compaction du topic $TOPIC"
echo "attente de 65 s : le segment qui contient la suppression doit dépasser segment.ms (60 s)"
sleep 65
# Un nouvel enregistrement fait « rouler » le segment actif : l'ancien devient compactable.
printf '{"technicien_id":%s}|NULL\n' "$T" | $COMPOSE exec -T -e KAFKA_HEAP_OPTS=-Xmx128m kafka \
  /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic "$TOPIC" \
  --property parse.key=true --property key.separator='|' --property null.marker=NULL
echo "tombstone envoyé ; attente de la compaction (max 3 min)"
for _ in $(seq 1 12); do
  sleep 15
  r=$(kafka_enregistrements_T)
  echo "  clé $T dans le topic : ${r:-aucun enregistrement}" | tr '\n' ' '; echo
  echo "$r" | grep -q valeur || break
done
if echo "$r" | grep -q valeur; then
  echo "ÉCHEC : le topic contient encore des données du technicien $T (compaction pas encore passée)"
  exit 1
fi
echo "OK : plus aucune donnée du technicien $T dans Kafka (seul un tombstone peut subsister, supprimé après delete.retention.ms)"

etape "RÉSULTAT"
echo "Technicien $T effacé : Postgres, Kafka (compaction), Bronze, Silver, Gold (+ VACUUM). Inscrit dans droits_oubli."
