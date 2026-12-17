#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Chouaib IKTACHE
# Matrice des droits MinIO (make verif-acces) : chaque compte est testé en lecture
# (mc ls) et en écriture (mc cp d'un petit fichier, supprimé aussitôt) sur chaque bucket.
#   spark_rw  : lecture + écriture partout (seul compte à voir bronze, PII en clair)
#   bi_ro     : lecture seule sur gold, rien d'autre (Superset)
#   mlflow_rw : lecture + écriture sur mlflow uniquement (artefacts des modèles)
# Le test s'exécute dans le conteneur mc (image de init-minio) : aucun outil à installer.
# =============================================================================
set -euo pipefail
cd "$(dirname "$0")/.."
export MSYS_NO_PATHCONV=1
docker compose --env-file .env --env-file docker/versions.env run --rm --no-deps -T --entrypoint sh init-minio -c '
mc alias set spark  http://minio:9000 "$MINIO_SPARK_RW_USER" "$MINIO_SPARK_RW_PASSWORD" >/dev/null
mc alias set bi     http://minio:9000 "$MINIO_BI_RO_USER"    "$MINIO_BI_RO_PASSWORD"    >/dev/null
mc alias set mlflow http://minio:9000 "$MINIO_MLFLOW_USER"   "$MINIO_MLFLOW_PASSWORD"   >/dev/null
echo "test" > /tmp/sonde.txt
erreurs=0
# attendu : chaîne de 2 lettres (L = lecture, E = écriture ; "-" = refusé) par bucket
verifier() {   # compte bucket attendu
  l=-; e=-
  mc ls "$1/$2" >/dev/null 2>&1 && l=L
  if mc cp -q /tmp/sonde.txt "$1/$2/_sonde_acces.txt" >/dev/null 2>&1; then
    e=E; mc rm -q "$1/$2/_sonde_acces.txt" >/dev/null 2>&1 || true
  fi
  if [ "$l$e" = "$3" ]; then r=OK; else r=ECHEC; erreurs=$((erreurs + 1)); fi
  printf "  %-6s %-7s %-12s obtenu %s  attendu %s\n" "$r" "$1" "$2" "$l$e" "$3"
}
for b in bronze silver gold quarantine checkpoints mlflow; do verifier spark "$b" LE; done
for b in bronze silver quarantine checkpoints mlflow; do verifier bi "$b" --; done
verifier bi gold L-
for b in bronze silver gold quarantine checkpoints; do verifier mlflow "$b" --; done
verifier mlflow mlflow LE
[ "$erreurs" -eq 0 ] && echo "RÉSULTAT : OK, matrice des droits conforme" || { echo "RÉSULTAT : $erreurs écart(s)"; exit 1; }
'
