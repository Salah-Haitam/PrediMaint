#!/usr/bin/env bash
# =============================================================================
# Responsable : Haitam SALAH-EDDINE
# Démarrage d'Airflow dans UN seul conteneur (économie de RAM, CONTEXTE_PROJET.md §8) :
#   1. migration de la base "airflow" (idempotent) ;
#   2. compte administrateur (créé une seule fois, mot de passe lu dans .env) ;
#   3. scheduler (LocalExecutor : il exécute aussi les tâches) + webserver.
# Si l'un des deux processus s'arrête, le conteneur s'arrête et Docker le relance.
# =============================================================================
set -euo pipefail

# Clé Fernet (chiffrement des connexions Airflow) dérivée du secret de .env :
# une clé Fernet doit faire 32 octets encodés en base64, ce qu'un secret hexadécimal n'est pas.
AIRFLOW__CORE__FERNET_KEY=$(python -c "import base64, hashlib, os; print(base64.urlsafe_b64encode(hashlib.sha256(os.environ['AIRFLOW_FERNET_SECRET'].encode()).digest()).decode())")
export AIRFLOW__CORE__FERNET_KEY

airflow db migrate

if ! airflow users list 2>/dev/null | grep -qw admin; then
  airflow users create --role Admin --username admin --password "$AIRFLOW_ADMIN_PASSWORD" \
    --firstname Admin --lastname PrediMaint --email admin@predimaint.local
fi

# --skip-serve-logs : pas de serveur de logs séparé (≈ 150 Mo) ; le webserver lit les
# fichiers de logs directement, puisque les tâches tournent dans ce même conteneur.
airflow scheduler --skip-serve-logs &
pid_scheduler=$!
airflow webserver &
pid_webserver=$!

# Arrêt propre (docker stop) : on transmet le signal aux deux processus
trap 'kill -TERM "$pid_scheduler" "$pid_webserver" 2>/dev/null; wait' TERM INT
wait -n "$pid_scheduler" "$pid_webserver"
echo "[airflow] un processus s'est arrêté : arrêt du conteneur (relancé par Docker)" >&2
kill -TERM "$pid_scheduler" "$pid_webserver" 2>/dev/null || true
exit 1
