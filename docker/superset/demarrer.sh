#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE (avec assistant) — tâche prévue pour Rim ZAKI
# Démarrage de Superset (idempotent, relancé à chaque démarrage du conteneur) :
#   1. migration de la base de métadonnées "superset" ;
#   2. compte admin (créé une seule fois, mot de passe lu dans .env) ;
#   3. rôles et permissions par défaut (superset init) ;
#   4. import du tableau de bord versionné (superset/dashboard_predimaint.zip) :
#      connexion DuckDB vers Gold, jeux de données, graphiques, tableau de bord ;
#   5. serveur web gunicorn avec 2 workers (économie de RAM, CONTEXTE_PROJET.md §8).
# =============================================================================
set -euo pipefail

superset db upgrade
if ! superset fab list-users 2>/dev/null | grep -q "username:admin"; then
  superset fab create-admin --username admin --firstname Admin --lastname PrediMaint \
    --email admin@predimaint.local --password "$SUPERSET_ADMIN_PASSWORD"
fi
superset init

EXPORT=/app/predimaint/dashboard_predimaint.zip
if [ -f "$EXPORT" ]; then
  superset import-dashboards -p "$EXPORT" -u admin
fi
if [ -f /app/predimaint/roles.py ]; then
  superset shell < /app/predimaint/roles.py || echo "[superset] rôles : échec (voir ci-dessus)" >&2
fi

exec gunicorn --workers 2 --worker-class gthread --threads 4 --timeout 120 \
  --bind 0.0.0.0:8088 --limit-request-line 0 --limit-request-field_size 0 \
  "superset.app:create_app()"
